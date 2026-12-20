#!/bin/bash
# Suspends, reboots and powers off a VM over MQTT while a "block" inhibitor is held,
# with polkit running and masked.
#
#   test.sh RELEASE   (after "vm.sh fetch RELEASE"; needs Docker)
set -euo pipefail

rel=${1:?release}
cd "$(dirname "$0")/../.."
vm() { test/vm/vm.sh "$1" "$rel" "${@:2}"; }
# The cleanup must not stop a VM that another run has started.
[[ $(vm state) == off ]] || { echo "a VM for $rel is already running" >&2; exit 1; }
tmp=$(mktemp -d)
port=$((23000 + ${rel%%.*}))
prefix=vm-$rel
broker=''
started=''
cleanup() {
	[[ -z $broker ]] || docker rm -fv "$broker" >/dev/null
	jobs -p | xargs -r kill 2>/dev/null || true
	[[ -z $started ]] || vm stop || true
	rm -rf "$tmp"
}
trap cleanup EXIT

say() { printf '%s [%s] %s\n' "$(date +%T)" "$rel" "$*"; }
fail() {
	say "FAIL: $*"
	tail -n 40 "$tmp/journal" "$tmp/mqtt" 2>/dev/null || true
	exit 1
}
# until_ok SECONDS WHAT CMD...
until_ok() {
	local end=$((SECONDS + $1)) what=$2
	shift 2
	until "$@"; do
		((SECONDS < end)) || fail "timed out: $what"
		sleep 0.5
	done
}
publish() { mosquitto_pub -h 127.0.0.1 -p "$port" -q 1 -t "$prefix/$1" -m x; }
state_is() { [[ $(vm state 2>/dev/null) == "$1" ]]; }
heard() { grep -qx "$prefix/$1" "$tmp/mqtt"; }
boot_id() { vm ssh cat /proc/sys/kernel/random/boot_id 2>/dev/null; }
rebooted() {
	local id
	id=$(boot_id) && [[ -n $id && $id != "$1" ]]
}
logged() { grep -q "$1" "$tmp/journal"; }
# save_log BOOT, where -1 is the one before the last poweroff or reboot
save_log() {
	# Keeps only what follows the start of the last action.
	vm ssh journalctl -b "$1" -o cat --no-pager -u systemd-mqtt |
		awk '/msg=(suspending|rebooting|"powering off)/ { log_ = "" } { log_ = log_ $0 "\n" } END { printf "%s", log_ }' >"$tmp/journal"
}
block() {
	vm ssh 'systemctl stop blocker 2>/dev/null; systemd-run -q --unit=blocker --collect \
		systemd-inhibit --what=shutdown:sleep --who=test --why=test --mode=block sleep infinity
		sleep 1; systemd-inhibit --list --no-pager | grep -q "^test .*block"'
}
polkit() {
	if [[ $1 == running ]]; then
		vm ssh 'systemctl unmask -q polkit; systemctl start polkit'
	else
		vm ssh 'systemctl mask -q --now polkit'
	fi
}
# Since systemd 257 logind needs polkit to override an inhibitor, even for root.
check_path() {
	local want=logind got=logind
	if [[ $1 == masked ]] && ((version >= 257)); then want=systemd; fi
	if logged 'asking systemd directly'; then got=systemd; fi
	[[ $got == "$want" ]] || fail "went through $got, expected $want"
	path=$got
}

CGO_ENABLED=0 go build -trimpath -o "$tmp/systemd-mqtt" .
printf 'listener 1883\nallow_anonymous true\n' >"$tmp/mosquitto.conf"
chmod 755 "$tmp"
broker=$(docker run -d -p "127.0.0.1:$port:1883" -v "$tmp/mosquitto.conf:/mosquitto/config/mosquitto.conf:ro" eclipse-mosquitto:2)
until_ok 10 broker publish test
mosquitto_sub -h 127.0.0.1 -p "$port" -t "$prefix/#" -F '%t %p' >>"$tmp/mqtt" &

started=1
vm start
version=$(vm ssh "systemctl --version | awk 'NR == 1 { print \$2 }'")
say "systemd $version"
vm put "$tmp/systemd-mqtt" /usr/local/bin/systemd-mqtt
vm put systemd-mqtt.service /etc/systemd/system/systemd-mqtt.service
vm ssh "mkdir -p /etc/systemd/system/systemd-mqtt.service.d
	printf '[Service]\nExecStart=\nExecStart=/usr/local/bin/systemd-mqtt --mqtt-host 10.0.2.2 --mqtt-port $port --mqtt-disable-tls --mqtt-topic-prefix $prefix --poweroff-delay-seconds 1 --monitor-system-unit cron.service --control-system-unit cron.service\n' \
		>/etc/systemd/system/systemd-mqtt.service.d/test.conf
	systemctl daemon-reload && systemctl enable -q --now systemd-mqtt"
until_ok 15 online heard 'status online'
until_ok 15 'state of cron.service' heard 'unit/system/cron.service/active-state active'
publish unit/system/cron.service/stop
until_ok 5 'cron.service stopped' heard 'unit/system/cron.service/active-state inactive'
say "units work; $(vm ssh 'systemd-analyze security --no-pager systemd-mqtt | tail -1')"

for state in running masked; do
	polkit $state
	block
	: >"$tmp/mqtt"
	publish suspend
	until_ok 45 "suspend with polkit $state" state_is suspended
	# The broker would need 45 s to notice the lost connection by itself.
	until_ok 4 'offline status' heard 'status offline'
	sleep 4
	heard 'status online' && fail 'online again before the resume'
	: >"$tmp/mqtt"
	vm wake
	until_ok 20 'resume' heard 'status online'
	sleep 1
	save_log 0
	check_path $state
	# The lock is taken again after a resume.
	until_ok 5 'delay lock' vm ssh 'systemd-inhibit --list --no-pager | grep -q "^systemd-mqtt .*shutdown:sleep"'
	say "PASS: suspend with polkit $state, through $path"
done

[[ $(vm ssh systemctl show -P NRestarts systemd-mqtt) == 0 ]] || fail 'the daemon was restarted'

for state in running masked; do
	polkit $state
	block
	old=$(boot_id)
	: >"$tmp/mqtt"
	publish reboot
	until_ok 120 "reboot with polkit $state" rebooted "$old"
	heard 'preparing-for-shutdown true' || fail 'shutdown was not reported'
	heard 'status offline' || fail 'no offline status'
	save_log -1
	logged rebooting || fail 'no log of the reboot'
	check_path $state
	until_ok 60 'online after the reboot' heard 'status online'
	say "PASS: reboot with polkit $state, through $path"
done

for state in running masked; do
	polkit $state
	block
	: >"$tmp/mqtt"
	start=$SECONDS
	publish poweroff
	until_ok 90 "poweroff with polkit $state" state_is off
	heard 'preparing-for-shutdown true' || fail 'shutdown was not reported'
	heard 'status offline' || fail 'no offline status'
	took=$((SECONDS - start))
	vm boot
	save_log -1
	logged 'powering off' || fail 'no log of the poweroff'
	check_path $state
	say "PASS: poweroff with polkit $state, through $path, off after $took s"
done
