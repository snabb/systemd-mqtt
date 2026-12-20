package main

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
)

const (
	actionPoweroff = "poweroff"
	actionReboot   = "reboot"
	actionSuspend  = "suspend"
	actionLock     = "lock-all-sessions"
)

var (
	powerActions = []string{actionPoweroff, actionReboot, actionSuspend, actionLock}
	unitVerbs    = []string{"start", "stop", "restart", "isolate"}
)

// command is a request received over MQTT. unit is empty for power actions.
type command struct {
	unit   string
	action string
}

func (c *config) statusTopic() string    { return c.topicPrefix + "/status" }
func (c *config) preparingTopic() string { return c.topicPrefix + "/preparing-for-shutdown" }
func (c *config) discoveryTopic() string {
	return c.discoveryPrefix + "/device/" + c.discoveryObjectID + "/config"
}

func (c *config) unitTopic(unit, leaf string) string {
	return c.topicPrefix + "/unit/system/" + unit + "/" + leaf
}

func (c *config) commandTopics() map[string]command {
	topics := map[string]command{}
	for _, action := range powerActions {
		if slices.Contains(c.disabledActions, action) {
			continue
		}
		topics[c.topicPrefix+"/"+action] = command{action: action}
	}
	for _, unit := range c.controlUnits {
		for _, verb := range unitVerbs {
			topics[c.unitTopic(unit, verb)] = command{unit: unit, action: verb}
		}
	}
	return topics
}

// clientID is stable across reconnects, so that the broker replaces a dead
// connection instead of publishing its last will after the new one is online.
// Its 23 characters are the most that every MQTT 3.1.1 broker must accept.
func (c *config) clientID() string {
	sum := sha256.Sum256([]byte(c.topicPrefix))
	return "sm-" + hex.EncodeToString(sum[:10])
}
