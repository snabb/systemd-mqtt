#!/bin/bash
# Prints the licence notices of everything that is linked into the binary.
# Fails on a module whose licence has not been reviewed and listed here.
set -euo pipefail
export LC_ALL=C GOOS=linux CGO_ENABLED=0
cd "$(dirname "$0")/.."

section() { # TITLE LICENCE FILE...
	printf '%s\n%s\nLicence: %s\n\n' "$(printf '=%.0s' {1..78})" "$1" "$2"
	shift 2
	for f in "$@"; do
		sed 's/\r$//; s/[ \t]*$//' "$f"
		echo
	done
}

echo "systemd-mqtt contains the following third-party software."
echo
section "Go standard library and runtime" BSD-3-Clause "$(go env GOROOT)/LICENSE"
go list -deps -f '{{with .Module}}{{if not .Main}}{{.Path}} {{.Version}} {{.Dir}}{{end}}{{end}}' . | sort -u |
	while read -r path version dir; do
		case $path in
		github.com/coreos/go-systemd/v22) section "$path $version" Apache-2.0 "$dir/NOTICE" "$dir/LICENSE" ;;
		# Dual-licensed with EPL-2.0; used under the Eclipse Distribution License.
		github.com/eclipse/paho.mqtt.golang) section "$path $version" "EDL-1.0 (BSD-3-Clause)" "$dir/edl-v10" ;;
		github.com/godbus/dbus/v5) section "$path $version" BSD-2-Clause "$dir/LICENSE" ;;
		github.com/gorilla/websocket) section "$path $version" BSD-3-Clause "$dir/LICENSE" ;;
		golang.org/x/*) section "$path $version" BSD-3-Clause "$dir/LICENSE" ;;
		*)
			echo "unreviewed module: $path" >&2
			exit 1
			;;
		esac
	done
