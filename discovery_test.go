package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"testing"
)

var update = flag.Bool("update", false, "rewrite golden files")

func TestDiscovery(t *testing.T) {
	c := mustConfig(t, "--monitor-system-unit", "backup.service",
		"--control-system-unit", "backup.service", "--control-system-unit", "rescue.target")
	var got bytes.Buffer
	if err := json.Indent(&got, []byte(c.discoveryPayload(map[string]bool{"rescue.target": true})), "", "  "); err != nil {
		t.Fatal(err)
	}
	got.WriteByte('\n')
	const golden = "testdata/discovery.json"
	if *update {
		if err := os.WriteFile(golden, got.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Bytes(), want) {
		t.Errorf("discovery differs from %s:\n%s", golden, got.String())
	}
}

func TestDisabledActions(t *testing.T) {
	c := mustConfig(t, "--mqtt-topic-prefix", "p", "--disable-action", "suspend", "--disable-action=reboot", "--disable-action", "suspend")
	commands := c.commandTopics()
	if len(commands) != 2 || commands["p/poweroff"].action == "" || commands["p/lock-all-sessions"].action == "" {
		t.Errorf("commands: %v", commands)
	}
	var got struct{ Components map[string]map[string]string }
	if err := json.Unmarshal([]byte(c.discoveryPayload(nil)), &got); err != nil {
		t.Fatal(err)
	}
	for _, action := range powerActions {
		component := got.Components["logind/"+action]
		disabled := action == actionSuspend || action == actionReboot
		if component["platform"] != "button" || (len(component) == 1) != disabled {
			t.Errorf("%s: %v", action, component)
		}
	}
}

func TestTopics(t *testing.T) {
	c := mustConfig(t, "--mqtt-topic-prefix", "p", "--control-system-unit", "a.service")
	for got, want := range map[string]string{
		c.statusTopic():                          "p/status",
		c.preparingTopic():                       "p/preparing-for-shutdown",
		c.discoveryTopic():                       "homeassistant/device/systemctl-mqtt-hostexample/config",
		c.unitTopic("a.service", "active-state"): "p/unit/system/a.service/active-state",
	} {
		if got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
	commands := c.commandTopics()
	if len(commands) != 8 || commands["p/poweroff"] != (command{action: "poweroff"}) ||
		commands["p/unit/system/a.service/isolate"] != (command{unit: "a.service", action: "isolate"}) {
		t.Errorf("commands: %v", commands)
	}
	if id := c.clientID(); len(id) != 23 || id != c.clientID() || id == mustConfig(t).clientID() {
		t.Errorf("client ID %q", id)
	}
}
