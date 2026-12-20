package main

import (
	"context"
	"log/slog"
	"strings"
	"syscall"
	"time"

	"github.com/godbus/dbus/v5"
)

// Longest time to hold up a shutdown or sleep for the broker's acknowledgement.
const reportTimeout = 2 * time.Second

// shutdownReporter publishes logind's PrepareForShutdown state and takes the link
// offline for a sleep. It holds a delay lock, so that the messages get out before
// the network goes down.
type shutdownReporter struct {
	bus  *systemBus
	link *mqttLink

	ready  bool
	lockFD int // -1 if the lock is not held
}

func newShutdownReporter(bus *systemBus, link *mqttLink) *shutdownReporter {
	return &shutdownReporter{bus: bus, link: link, lockFD: -1}
}

func (r *shutdownReporter) run(ctx context.Context) {
	defer r.release()
	signals := r.bus.signals()

	retry := time.NewTimer(0)
	defer retry.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-retry.C:
			if err := r.setUp(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("cannot watch for shutdowns with logind", "error", err, "retry_in", busRetryDelay)
				retry.Reset(busRetryDelay)
			}
		case s, ok := <-signals:
			if !ok {
				return
			}
			if s.Path != logindPath || len(s.Body) == 0 {
				continue
			}
			active, ok := s.Body[0].(bool)
			if !ok || !strings.HasPrefix(s.Name, logindManager+".") || !r.bus.sentBy(ctx, s, logindName) {
				continue
			}
			switch s.Name {
			case logindManager + ".PrepareForShutdown":
				slog.Info("logind announced a shutdown state", "preparing", active)
				r.handle(ctx, active)
				if !active && r.lockFD < 0 {
					retry.Reset(0)
				}
			case logindManager + ".PrepareForSleep":
				if active {
					// Programs such as NetworkManager act on the same signal and
					// turn off the network, so this has to be quick.
					r.link.sleep(ctx)
					r.release()
					// In case the resume is missed.
					retry.Reset(sleepLimit)
					continue
				}
				slog.Info("resumed from sleep")
				r.link.forceReconnect()
				if r.lockFD < 0 {
					retry.Reset(0)
				}
			}
		}
	}
}

// setUp completes whatever is still missing. It is safe to call it again.
func (r *shutdownReporter) setUp(ctx context.Context) error {
	if !r.ready {
		for _, member := range []string{"PrepareForShutdown", "PrepareForSleep"} {
			if err := r.bus.match(ctx, dbus.WithMatchSender(logindName), dbus.WithMatchObjectPath(logindPath),
				dbus.WithMatchInterface(logindManager), dbus.WithMatchMember(member)); err != nil {
				return err
			}
		}
	}
	if r.lockFD < 0 {
		fd, err := r.bus.inhibit(ctx, "shutdown:sleep", "systemd-mqtt", "Report shutdown and sleep over MQTT", "delay")
		if err != nil {
			return err
		}
		r.lockFD = fd
	}
	if !r.ready {
		// Read only after subscribing, so that no change falls in between.
		var preparing bool
		if err := r.bus.logindProperty(ctx, "PreparingForShutdown", &preparing); err != nil {
			return err
		}
		r.ready = true
		r.handle(ctx, preparing)
	}
	return nil
}

func (r *shutdownReporter) handle(ctx context.Context, preparing bool) {
	if !preparing {
		r.link.setState(r.link.cfg.preparingTopic(), "false")
		return
	}
	reportShutdown(ctx, r.link)
	r.release()
}

func (r *shutdownReporter) release() {
	if r.lockFD >= 0 {
		_ = syscall.Close(r.lockFD)
		r.lockFD = -1
	}
}

// reportShutdown publishes that the machine is about to shut down. It returns
// after reportTimeout at the latest, whether or not that worked.
func reportShutdown(ctx context.Context, link *mqttLink) {
	ctx, cancel := context.WithTimeout(ctx, reportTimeout)
	defer cancel()
	if err := link.publishNow(ctx, link.cfg.preparingTopic(), "true"); err != nil {
		slog.Warn("shutdown not reported to the broker", "error", err)
	}
}
