package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/godbus/dbus/v5"
)

// How soon to look again at units that could not be resolved or loaded.
const unitRetryDelay = time.Minute

// unitWatcher publishes the state of the monitored units and finds out which
// of the controlled ones can be isolated.
type unitWatcher struct {
	bus  *systemBus
	link *mqttLink
	cfg  *config

	paths      map[string]dbus.ObjectPath // by unit name, once matched
	problems   map[string]string          // last logged, by unit name
	isolatable map[string]bool
}

func newUnitWatcher(bus *systemBus, link *mqttLink, cfg *config) *unitWatcher {
	return &unitWatcher{
		bus: bus, link: link, cfg: cfg,
		paths:      map[string]dbus.ObjectPath{},
		problems:   map[string]string{},
		isolatable: map[string]bool{},
	}
}

func (w *unitWatcher) run(ctx context.Context) {
	if len(w.cfg.monitorUnits)+len(w.cfg.controlUnits) == 0 {
		return
	}
	signals := w.bus.signals()

	retry := time.NewTimer(0)
	defer retry.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-retry.C:
			if !w.resolveAll(ctx) {
				retry.Reset(unitRetryDelay)
			}
		case s, ok := <-signals:
			if !ok {
				return
			}
			switch s.Name {
			case systemdManager + ".Reloading":
				var active bool
				if dbus.Store(s.Body, &active) == nil && !active && w.bus.sentBy(ctx, s, systemdName) {
					slog.Debug("systemd has reloaded its units")
					retry.Reset(0)
				}
			case propertiesInterface + ".PropertiesChanged":
				w.changed(ctx, s)
			}
		}
	}
}

// resolveAll reports whether every unit is loaded and watched.
func (w *unitWatcher) resolveAll(ctx context.Context) bool {
	ok := true
	if err := w.subscribe(ctx); err != nil {
		ok = false
		w.problem(ctx, "", err)
	} else {
		w.solved("")
	}
	for _, unit := range slices.Compact(slices.Sorted(slices.Values(slices.Concat(w.cfg.monitorUnits, w.cfg.controlUnits)))) {
		if err := w.resolve(ctx, unit); err != nil {
			ok = false
			w.problem(ctx, unit, err)
		} else {
			w.solved(unit)
		}
	}
	w.link.setDiscovery(w.cfg.discoveryPayload(w.isolatable))
	return ok
}

func (w *unitWatcher) subscribe(ctx context.Context) error {
	if err := w.bus.match(ctx, dbus.WithMatchSender(systemdName), dbus.WithMatchObjectPath(systemdPath),
		dbus.WithMatchInterface(systemdManager), dbus.WithMatchMember("Reloading")); err != nil {
		return err
	}
	// Without a subscriber systemd may not send unit signals at all.
	if err := w.bus.systemd(ctx, "Subscribe").Err; err != nil && !isBusError(err, errorAlreadySubscribed) {
		return fmt.Errorf("subscribe to systemd: %w", err)
	}
	return nil
}

func (w *unitWatcher) resolve(ctx context.Context, unit string) error {
	// Unlike GetUnit, this also works for units that are not in memory.
	var path dbus.ObjectPath
	if err := w.bus.systemd(ctx, "LoadUnit", unit).Store(&path); err != nil {
		return err
	}
	if w.paths[unit] != path {
		if err := w.bus.match(ctx, dbus.WithMatchSender(systemdName), dbus.WithMatchObjectPath(path),
			dbus.WithMatchInterface(propertiesInterface), dbus.WithMatchMember("PropertiesChanged")); err != nil {
			return err
		}
		w.paths[unit] = path
	}

	// Read only after subscribing, so that no change falls in between.
	var properties map[string]dbus.Variant
	if err := w.bus.call(ctx, systemdName, path, propertiesInterface+".GetAll", systemdUnit).Store(&properties); err != nil {
		return err
	}
	isolate, _ := properties["AllowIsolate"].Value().(bool)
	w.isolatable[unit] = isolate
	w.publish(unit, properties)

	if load, _ := properties["LoadState"].Value().(string); load != "loaded" && load != "masked" {
		return errors.New("load state is " + load)
	}
	return nil
}

func (w *unitWatcher) changed(ctx context.Context, s *dbus.Signal) {
	var iface string
	var properties map[string]dbus.Variant
	var invalidated []string
	if dbus.Store(s.Body, &iface, &properties, &invalidated) != nil || iface != systemdUnit {
		return
	}
	// Aliases can make several names share one path.
	var units []string
	for unit, path := range w.paths {
		if path == s.Path {
			units = append(units, unit)
		}
	}
	if len(units) == 0 || !w.bus.sentBy(ctx, s, systemdName) {
		return
	}
	for _, unit := range units {
		w.publish(unit, properties)
	}
}

func (w *unitWatcher) publish(unit string, properties map[string]dbus.Variant) {
	state, ok := properties["ActiveState"].Value().(string)
	if ok && slices.Contains(w.cfg.monitorUnits, unit) {
		w.link.setState(w.cfg.unitTopic(unit, "active-state"), state)
	}
}

// problem logs an error only when it differs from the last one for the unit,
// because resolving is retried indefinitely.
func (w *unitWatcher) problem(ctx context.Context, unit string, err error) {
	if ctx.Err() == nil && w.problems[unit] != err.Error() {
		w.problems[unit] = err.Error()
		slog.Warn("unit problem, will keep retrying", "unit", unit, "error", err)
	}
}

func (w *unitWatcher) solved(unit string) { delete(w.problems, unit) }

// controlUnit asks systemd for a job and does not wait until it has finished.
func controlUnit(ctx context.Context, bus *systemBus, cmd command) {
	method, mode := "", "replace"
	switch cmd.action {
	case "start":
		method = "StartUnit"
	case "stop":
		method = "StopUnit"
	case "restart":
		method = "RestartUnit"
	case "isolate":
		method, mode = "StartUnit", "isolate"
	default:
		return
	}
	slog.Info("unit command", "unit", cmd.unit, "action", cmd.action)
	if err := bus.systemd(ctx, method, cmd.unit, mode).Err; err != nil {
		slog.Error("unit command failed", "unit", cmd.unit, "action", cmd.action, "error", err)
	}
}
