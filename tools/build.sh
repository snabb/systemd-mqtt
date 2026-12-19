#!/bin/bash
# Packs a release archive, dist/systemd-mqtt-VERSION-linux-ARCH.tar.gz. Go takes
# the version from the git tag or commit.
#
#   build.sh ARCH
set -euo pipefail
arch=${1:?architecture}
cd "$(dirname "$0")/.."

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
CGO_ENABLED=0 GOOS=linux GOARCH=$arch go build -trimpath -ldflags "-s -w" -o "$tmp/systemd-mqtt" .
version=$(go version -m "$tmp/systemd-mqtt" | awk '$1 == "mod" { print $3 }')

name=systemd-mqtt-$version-linux-$arch
mkdir -p dist "$tmp/$name"
mv "$tmp/systemd-mqtt" "$tmp/$name/"
cp README.md LICENSE-MIT LICENSE-APACHE THIRD-PARTY-NOTICES.txt systemd-mqtt.service "$tmp/$name/"
tar -C "$tmp" --owner=0 --group=0 -czf "dist/$name.tar.gz" "$name"
echo "dist/$name.tar.gz"
