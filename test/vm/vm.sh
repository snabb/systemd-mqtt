#!/bin/bash
# Throwaway Ubuntu VMs for tests that really power off or suspend.
#
#   vm.sh fetch RELEASE          download and verify the cloud image
#   vm.sh start RELEASE          boot a fresh VM and wait for SSH
#   vm.sh boot RELEASE           boot the existing VM again after a poweroff
#   vm.sh ssh RELEASE [CMD...]   run a command as root
#   vm.sh put RELEASE SRC DST    copy a file
#   vm.sh state RELEASE          "running", "suspended" or "off"
#   vm.sh wake RELEASE           wake from suspend
#   vm.sh stop RELEASE           kill the VM and delete its disk
set -euo pipefail

cmd=${1:?command} rel=${2:?release}
shift 2
cache=${VM_CACHE:-$HOME/.cache/systemd-mqtt-vm}
img=ubuntu-$rel-server-cloudimg-amd64.img
url=https://cloud-images.ubuntu.com/releases/$rel/release
run=$cache/run-$rel
port=$((22000 + ${rel%%.*}))
ssh_opts=(-i "$run/key" -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null
	-o LogLevel=ERROR -o ConnectTimeout=3 -o IdentitiesOnly=yes -o IdentityAgent=none
	-o ServerAliveInterval=2 -o ServerAliveCountMax=3)

vm_ssh() { ssh "${ssh_opts[@]}" -p "$port" root@127.0.0.1 "$@"; }
alive() { [[ -f $run/pid ]] && kill -0 "$(<"$run/pid")" 2>/dev/null; }
qmp() {
	python3 -I - "$run/qmp" "$1" <<'PY'
import json, socket, sys
s = socket.socket(socket.AF_UNIX)
s.settimeout(5)
s.connect(sys.argv[1])
f = s.makefile("rw")
f.readline()
for c in ("qmp_capabilities", sys.argv[2]):
    f.write(json.dumps({"execute": c}) + "\n")
    f.flush()
    while "event" in (r := json.loads(f.readline())):
        pass
print(r.get("return", {}).get("status", r.get("error", "")) if r else "")
PY
}

boot() {
	# The guest reaches services on the host's loopback at 10.0.2.2.
	qemu-system-x86_64 -enable-kvm -cpu host -smp 2 -m 1024 -display none \
		-drive "file=$run/disk.qcow2,if=virtio" \
		-drive "file=$run/seed.iso,if=virtio,format=raw,readonly=on" \
		-nic "user,model=virtio-net-pci,hostfwd=tcp:127.0.0.1:$port-:22" \
		-qmp "unix:$run/qmp,server,nowait" -serial "file:$run/console.log" \
		-pidfile "$run/pid" -daemonize
	for _ in $(seq 90); do
		if vm_ssh cloud-init status --wait >/dev/null 2>&1; then return 0; fi
		sleep 2
	done
	echo "VM did not come up; see $run/console.log" >&2
	return 1
}

case $cmd in
fetch)
	mkdir -p "$cache"
	curl -fL --no-progress-meter -o "$cache/$img.tmp" "$url/$img"
	sum=$(curl -fsSL "$url/SHA256SUMS" | awk -v f="*$img" '$2 == f { print $1 }')
	echo "${sum:?no checksum}  $cache/$img.tmp" | sha256sum -c -
	mv "$cache/$img.tmp" "$cache/$img"
	;;
start)
	if alive; then echo "already running" >&2; exit 1; fi
	rm -rf "$run"
	mkdir -p "$run/seed"
	ssh-keygen -q -t ed25519 -N '' -f "$run/key"
	echo "instance-id: test-$$" >"$run/seed/meta-data"
	cat >"$run/seed/user-data" <<-YAML
		#cloud-config
		hostname: testvm
		disable_root: false
		ssh_authorized_keys: ["$(<"$run/key.pub")"]
		package_update: false
	YAML
	xorriso -as mkisofs -quiet -V cidata -J -r -o "$run/seed.iso" "$run/seed" 2>/dev/null
	qemu-img create -q -f qcow2 -F qcow2 -b "$cache/$img" "$run/disk.qcow2" 10G
	boot
	;;
boot) boot ;;
ssh) vm_ssh "$@" ;;
put) scp -q "${ssh_opts[@]}" -P "$port" "$1" "root@127.0.0.1:$2" ;;
state) if alive; then qmp query-status; else echo off; fi ;;
wake) qmp system_wakeup ;;
stop)
	if alive; then kill "$(<"$run/pid")"; fi
	rm -rf "$run"
	;;
*) echo "unknown command: $cmd" >&2; exit 2 ;;
esac
