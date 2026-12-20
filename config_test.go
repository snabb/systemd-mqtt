package main

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func mustConfig(t *testing.T, args ...string) *config {
	t.Helper()
	c, err := parseConfig(append([]string{"--mqtt-host", "broker"}, args...), "host.example", io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestConfigDefaults(t *testing.T) {
	c := mustConfig(t)
	if c.port != 8883 || !c.tls || c.hasPassword || c.poweroffDelay != 0 || c.logLevel != slog.LevelInfo {
		t.Errorf("unexpected defaults: %+v", c)
	}
	for got, want := range map[string]string{
		c.topicPrefix:       "systemctl/host.example",
		c.discoveryPrefix:   "homeassistant",
		c.discoveryObjectID: "systemctl-mqtt-hostexample",
		c.haStatusTopic:     "homeassistant/status",
		c.address():         "broker:8883",
	} {
		if got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
	if c := mustConfig(t, "--mqtt-disable-tls"); c.port != 1883 || c.tls {
		t.Errorf("without TLS: %+v", c)
	}
	if c := mustConfig(t, "--mqtt-disable-tls", "--mqtt-port=8883"); c.port != 8883 {
		t.Errorf("explicit port: %d", c.port)
	}
}

func TestConfigOptions(t *testing.T) {
	c := mustConfig(t, "--poweroff-delay-seconds", "0.25", "--log-level=critical",
		"--mqtt-username", "me", "--mqtt-password", "",
		"--monitor-system-unit", "a.service", "--monitor-system-unit=b.service", "--monitor-system-unit", "a.service",
		"--control-system-unit", "c.service")
	if c.poweroffDelay != 250*time.Millisecond || c.logLevel != levelCritical || !c.hasPassword {
		t.Errorf("unexpected config: %+v", c)
	}
	if !slices.Equal(c.monitorUnits, []string{"a.service", "b.service"}) || !slices.Equal(c.controlUnits, []string{"c.service"}) {
		t.Errorf("units: %v %v", c.monitorUnits, c.controlUnits)
	}
}

func TestConfigErrors(t *testing.T) {
	host := []string{"--mqtt-host", "broker"}
	for name, args := range map[string][]string{
		"no host":             {},
		"stray argument":      append(host, "x"),
		"unknown option":      append(host, "--nope"),
		"port zero":           append(host, "--mqtt-port", "0"),
		"port too big":        append(host, "--mqtt-port", "65536"),
		"password alone":      append(host, "--mqtt-password", "x"),
		"password twice":      append(host, "--mqtt-username", "u", "--mqtt-password", "x", "--mqtt-password-file", "/dev/null"),
		"password file":       append(host, "--mqtt-username", "u", "--mqtt-password-file", "/nonexistent"),
		"empty password file": append(host, "--mqtt-username", "u", "--mqtt-password-file", ""),
		"empty object ID":     append(host, "--homeassistant-discovery-object-id", ""),
		"bad object ID":       append(host, "--homeassistant-discovery-object-id", "a.b"),
		"CA without TLS":      append(host, "--mqtt-disable-tls", "--mqtt-ca-file", "config.go"),
		"empty CA path":       append(host, "--mqtt-ca-file", ""),
		"missing CA file":     append(host, "--mqtt-ca-file", "/nonexistent"),
		"no CA in the file":   append(host, "--mqtt-ca-file", "config.go"),
		"unknown action":      append(host, "--disable-action", "hibernate"),
		"negative delay":      append(host, "--poweroff-delay-seconds", "-1"),
		"infinite delay":      append(host, "--poweroff-delay-seconds", "inf"),
		"NaN delay":           append(host, "--poweroff-delay-seconds", "nan"),
		"wildcard prefix":     append(host, "--mqtt-topic-prefix", "a/#"),
		"wildcard status":     append(host, "--homeassistant-status-topic", "+/status"),
		"wildcard unit":       append(host, "--control-system-unit", "a+b.service"),
		"NUL in unit":         append(host, "--monitor-system-unit", "a\x00"),
		"log level":           append(host, "--log-level", "loud"),
	} {
		if _, err := parseConfig(args, "h", io.Discard); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
}

func TestConfigHelp(t *testing.T) {
	var out bytes.Buffer
	if _, err := parseConfig([]string{"--help"}, "h", &out); !errors.Is(err, errHelp) {
		t.Fatalf("got %v", err)
	}
	if !strings.Contains(out.String(), "--mqtt-host HOST") {
		t.Errorf("usage text: %s", out.String())
	}
}

func TestPasswordFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "password")
	for content, want := range map[string]string{
		"secret": "secret", "secret\n": "secret", "secret\r\n": "secret",
		"secret\n\n": "secret\n", " secret ": " secret ", "secret\r": "secret\r", "": "",
	} {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
		c := mustConfig(t, "--mqtt-username", "u", "--mqtt-password-file", path)
		if c.password != want || !c.hasPassword {
			t.Errorf("%q: got %q, want %q", content, c.password, want)
		}
	}
}

func TestIsMDNSName(t *testing.T) {
	for host, want := range map[string]bool{
		"homeassistant.local": true, "HA.Local.": true, "local": false,
		"broker.example.com": false, "a.local.example.com": false, "10.0.0.1": false,
	} {
		if isMDNSName(host) != want {
			t.Errorf("%q: want %v", host, want)
		}
	}
}

func TestCriticalLevelName(t *testing.T) {
	var out bytes.Buffer
	newLogger(&out, levelCritical).Log(t.Context(), levelCritical, "x")
	if !strings.Contains(out.String(), "level=CRITICAL") {
		t.Error(out.String())
	}
}
