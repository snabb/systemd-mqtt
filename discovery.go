package main

import (
	"encoding/json"
	"slices"
	"strings"
)

const projectURL = "https://github.com/snabb/systemd-mqtt"

// entityPrefix is kept from systemctl-mqtt, so that existing Home Assistant
// entities survive the switch.
const entityPrefix = "systemctl-mqtt-"

type discovery struct {
	Device       discoveryDevice               `json:"device"`
	Origin       discoveryOrigin               `json:"origin"`
	Availability discoveryAvailability         `json:"availability"`
	Components   map[string]discoveryComponent `json:"components"`
}

type discoveryDevice struct {
	Identifiers []string `json:"identifiers"`
	Name        string   `json:"name"`
}

type discoveryOrigin struct {
	Name       string `json:"name"`
	SWVersion  string `json:"sw_version"`
	SupportURL string `json:"support_url"`
}

type discoveryAvailability struct {
	Topic string `json:"topic"`
}

type discoveryComponent struct {
	Platform        string `json:"platform"`
	UniqueID        string `json:"unique_id,omitempty"`
	DefaultEntityID string `json:"default_entity_id,omitempty"`
	Name            string `json:"name,omitempty"`
	DeviceClass     string `json:"device_class,omitempty"`
	StateTopic      string `json:"state_topic,omitempty"`
	CommandTopic    string `json:"command_topic,omitempty"`
	PayloadOn       string `json:"payload_on,omitempty"`
	PayloadOff      string `json:"payload_off,omitempty"`
}

// discoveryPayload describes all entities. isolatable holds the units whose
// AllowIsolate property is true.
func (c *config) discoveryPayload(isolatable map[string]bool) string {
	uniqueID := entityPrefix + c.hostname
	components := map[string]discoveryComponent{
		"logind/preparing-for-shutdown": {
			Platform:        "binary_sensor",
			UniqueID:        uniqueID + "-logind-preparing-for-shutdown",
			DefaultEntityID: "binary_sensor." + c.hostname + "_logind_preparing_for_shutdown",
			Name:            "preparing for shutdown",
			StateTopic:      c.preparingTopic(),
			PayloadOn:       "true",
			PayloadOff:      "false",
		},
	}
	for _, action := range powerActions {
		if slices.Contains(c.disabledActions, action) {
			// Without other keys, Home Assistant removes the entity. It would keep
			// one that is merely left out.
			components["logind/"+action] = discoveryComponent{Platform: "button"}
			continue
		}
		component := discoveryComponent{
			Platform:        "button",
			UniqueID:        uniqueID + "-logind-" + action,
			DefaultEntityID: "button." + c.hostname + "_logind_" + strings.ReplaceAll(action, "-", "_"),
			Name:            strings.ReplaceAll(action, "-", " "),
			CommandTopic:    c.topicPrefix + "/" + action,
		}
		if action == actionReboot {
			component.DeviceClass = "restart"
		}
		components["logind/"+action] = component
	}
	for _, unit := range c.monitorUnits {
		components["unit/system/"+unit+"/active-state"] = discoveryComponent{
			Platform:        "sensor",
			UniqueID:        uniqueID + "-unit-system-" + unit + "-active-state",
			DefaultEntityID: "sensor." + c.hostname + "_unit_system_" + unit + "_active_state",
			Name:            unit + " active state",
			StateTopic:      c.unitTopic(unit, "active-state"),
		}
	}
	for _, unit := range c.controlUnits {
		for _, verb := range unitVerbs {
			if verb == "isolate" && !isolatable[unit] {
				continue
			}
			components["unit/system/"+unit+"/"+verb] = discoveryComponent{
				Platform:        "button",
				UniqueID:        uniqueID + "-unit-system-" + unit + "-" + verb,
				DefaultEntityID: "button." + c.hostname + "_unit_system_" + unit + "_" + verb,
				Name:            unit + " " + verb,
				CommandTopic:    c.unitTopic(unit, verb),
			}
		}
	}

	payload, err := json.Marshal(discovery{
		Device:       discoveryDevice{Identifiers: []string{c.hostname}, Name: c.hostname},
		Origin:       discoveryOrigin{Name: "systemd-mqtt", SWVersion: version, SupportURL: projectURL},
		Availability: discoveryAvailability{Topic: c.statusTopic()},
		Components:   components,
	})
	if err != nil {
		panic(err) // strings and maps of strings always marshal
	}
	return string(payload)
}
