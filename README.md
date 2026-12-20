# systemd-mqtt

A small Linux daemon that lets MQTT clients, typically Home Assistant, power off,
reboot, suspend and lock a machine that runs systemd. It also reports shutdowns and the
state of systemd units, and can start, stop, restart and isolate units.

It is a drop-in replacement for
[systemctl-mqtt](https://github.com/fphammerle/systemctl-mqtt) 3.0.0, with the same options,
topics and Home Assistant entities plus some more. One default differs: a poweroff starts
at once instead of after 4 seconds. The code is independent of that project.

- A poweroff, reboot or suspend command overrides programs that block shutdown or sleep. If
  logind refuses, or does not answer a poweroff or reboot, systemd is asked directly.
- The daemon reconnects to the broker by itself. It reports the machine as offline before a
  suspend, also one that it did not start, and as online again after the resume.
- One static binary without dependencies, for `linux/amd64` and `linux/arm64`.

It has to run as root, because only root may override other programs and ask systemd for a
shutdown directly. The supplied unit file sandboxes it. It is tested with systemd 255 and
259. The Home Assistant entities need Home Assistant 2025.10 or later.

## Installation

Run all commands as root, except the build.

1. Unpack a release, or build from source with Go 1.27 or later:

   ```sh
   CGO_ENABLED=0 go build
   ```

2. In that directory, install the binary and the unit file:

   ```sh
   install -m 755 systemd-mqtt /usr/local/bin/
   install -m 644 systemd-mqtt.service /etc/systemd/system/
   ```

3. Store the password of the broker login, if there is one, where only root can read it.
   Type the password, then press Enter and Ctrl-D:

   ```sh
   install -d -m 700 /etc/systemd-mqtt
   (umask 077 && cat >/etc/systemd-mqtt/password)
   ```

4. Set the options in `/etc/systemd/system/systemd-mqtt.service.d/override.conf`, for
   example with `systemctl edit systemd-mqtt`. The empty `ExecStart=` is required:

   ```ini
   [Service]
   LoadCredential=mqtt-password:/etc/systemd-mqtt/password
   ExecStart=
   ExecStart=/usr/local/bin/systemd-mqtt \
       --mqtt-host broker.example.com \
       --mqtt-username myhost \
       --mqtt-password-file %d/mqtt-password
   ```

   Add `--mqtt-disable-tls` if the broker does not offer TLS. Without a login, leave out
   `LoadCredential=` and the last two options.

5. Start the daemon, now and at every boot:

   ```sh
   systemctl daemon-reload
   systemctl enable --now systemd-mqtt
   ```

6. Check the log. It should say `connected to the broker`:

   ```sh
   journalctl -u systemd-mqtt
   ```

Home Assistant then shows a device named after the host, if its MQTT integration uses the
same broker.

To upgrade, repeat steps 1 and 2, then run `systemctl daemon-reload` and
`systemctl restart systemd-mqtt`.

To uninstall:

```sh
systemctl disable --now systemd-mqtt
rm -rf /etc/systemd/system/systemd-mqtt.service* /etc/systemd-mqtt /usr/local/bin/systemd-mqtt
systemctl daemon-reload
```

Then delete the device in Home Assistant, and clear the status that the broker has stored
(add the port, TLS and login options that your broker needs):

```sh
mosquitto_pub -h broker.example.com -t systemctl/myhost/status -r -n
```

## Options

| Option | Default |
|---|---|
| `--mqtt-host HOST` | required |
| `--mqtt-port PORT` | 8883, or 1883 without TLS |
| `--mqtt-disable-tls` | TLS is on |
| `--mqtt-ca-file PATH` | the system's CA certificates; with a file, only those in it are trusted |
| `--mqtt-username NAME` | none |
| `--mqtt-password VALUE` | none; visible to other users, prefer a file |
| `--mqtt-password-file PATH` | none |
| `--mqtt-topic-prefix PREFIX` | `systemctl/<hostname>` |
| `--homeassistant-discovery-prefix PREFIX` | `homeassistant` |
| `--homeassistant-discovery-object-id ID` | `systemctl-mqtt-<hostname>` |
| `--homeassistant-status-topic TOPIC` | `homeassistant/status` |
| `--poweroff-delay-seconds SECONDS` | `0` |
| `--disable-action ACTION` | none; `poweroff`, `reboot`, `suspend` or `lock-all-sessions`; repeatable |
| `--monitor-system-unit UNIT` | none; repeatable |
| `--control-system-unit UNIT` | none; repeatable |
| `--log-level LEVEL` | `info` |

## Topics

All topics start with the topic prefix.

| Topic | Direction | Payload |
|---|---|---|
| `status` | out, retained | `online`, or `offline` when stopped, suspended or disconnected |
| `preparing-for-shutdown` | out | `true` or `false` |
| `unit/system/<unit>/active-state` | out | for example `active` or `failed` |
| `poweroff`, `reboot`, `suspend`, `lock-all-sessions` | in | ignored |
| `unit/system/<unit>/start`, `stop`, `restart`, `isolate` | in | ignored |

Commands that the broker has stored (retained) are ignored. For example, with the default
topic prefix on a machine named `myhost` (add the port, TLS and login options that your
broker needs):

```sh
mosquitto_pub -h broker.example.com -t systemctl/myhost/lock-all-sessions -n
mosquitto_pub -h broker.example.com -t systemctl/myhost/unit/system/backup.service/start -n
mosquitto_sub -h broker.example.com -t 'systemctl/myhost/#' -v
```

## Notes

- **Anyone who can publish to these topics can switch the machine off.** Use TLS, logins
  and topic permissions on the broker.
- To refuse a command and remove its Home Assistant button, use `--disable-action`. For
  example, `--disable-action suspend` suits a server that nobody can wake up remotely.
- Unit names need their suffix, as in `backup.service`.
- A private CA can be given with `--mqtt-ca-file`, as a PEM file such as
  `/etc/systemd-mqtt/ca.pem`. The sandboxed service cannot read files in `/home`. The broker's
  certificate still has to match the name or address in `--mqtt-host`. Restart the daemon after
  changing the file.
- mDNS broker names such as `homeassistant.local` need a running Avahi daemon. Other names are
  looked up in DNS and `/etc/hosts`.
- If the network goes down before the daemon can report a suspend, or another program starts
  `suspend.target` without logind, the broker reports the machine as offline after about 45
  seconds.
  If the daemon sees no resume within a minute of running time, it reconnects anyway.
- The log names the programs that a poweroff, reboot or suspend overrides.
- Since systemd 257, overriding a blocking program through logind needs polkit. Without it
  the machine still powers off or reboots, but programs that hold a delay lock get no extra time.

## Tests

```sh
go test -race ./...
go test -race -tags integration ./...       # needs dbus-daemon and Docker
test/vm/vm.sh fetch 26.04                   # needs QEMU with KVM, xorriso,
test/vm/test.sh 26.04                       # Docker and mosquitto-clients
```

Only the VM test suspends, reboots and powers off a machine, and only its own VM.

## Licence

MIT or Apache-2.0, at your choice. See `THIRD-PARTY-NOTICES.txt` for the libraries in the
binary.
