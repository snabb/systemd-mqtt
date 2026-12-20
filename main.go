// Systemd-mqtt lets MQTT clients such as Home Assistant power off, reboot,
// suspend and lock a machine that runs systemd, and reports shutdown and unit states.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"runtime/debug"
	"strings"
	"syscall"
	"time"

	"github.com/coreos/go-systemd/v22/daemon"
)

var version = buildVersion()

// buildVersion returns the release or commit that Go recorded in the binary.
func buildVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok || info.Main.Version == "" || info.Main.Version == "(devel)" {
		return "dev"
	}
	return strings.TrimPrefix(info.Main.Version, "v")
}

// Time for the final messages to the broker after being told to stop.
const stopTimeout = 3 * time.Second

func main() {
	hostname, err := os.Hostname()
	if err == nil {
		var cfg *config
		cfg, err = parseConfig(os.Args[1:], hostname, os.Stdout)
		if errors.Is(err, errHelp) {
			return
		}
		if err == nil {
			slog.SetDefault(newLogger(os.Stderr, cfg.logLevel))
			err = run(cfg)
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "systemd-mqtt:", err)
		os.Exit(1)
	}
}

// run returns nil after a signal and an error if the system bus is lost.
func run(cfg *config) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	bus, err := connectSystemBus()
	if err != nil {
		return err
	}
	slog.Info("starting", "version", version, "topic_prefix", cfg.topicPrefix)

	var link *mqttLink
	manager := &power{
		manager: busPowerManager{bus},
		delay:   cfg.poweroffDelay,
		report: func(ctx context.Context, preparing bool) {
			if preparing {
				reportShutdown(ctx, link)
			} else {
				link.setState(cfg.preparingTopic(), "false")
			}
		},
		sleeping: func(ctx context.Context) { link.sleep(ctx) },
		resumed:  func() { link.forceReconnect() },
	}
	// Unit commands run one after another, so that "stop" and "start" keep
	// their order.
	unitCommands := make(chan command, 16)
	dispatch := func(cmd command) {
		if cmd.unit == "" {
			manager.start(ctx, cmd.action)
			return
		}
		select {
		case unitCommands <- cmd:
		default:
			slog.Error("too many pending unit commands, dropping one", "unit", cmd.unit, "action", cmd.action)
		}
	}
	link = newMQTTLink(cfg, dispatch, func() { sdNotify(daemon.SdNotifyWatchdog) }, bus.resolveMDNS)

	// The link gets its own context, so that it can still say goodbye when the
	// bus is lost.
	linkCtx, stopLink := context.WithCancel(ctx)
	defer stopLink()
	linkDone := make(chan struct{})
	go func() {
		defer close(linkDone)
		link.run(linkCtx)
	}()
	go newShutdownReporter(bus, link).run(ctx)
	go newUnitWatcher(bus, link, cfg).run(ctx)
	go func() {
		for {
			select {
			case cmd := <-unitCommands:
				controlUnit(ctx, bus, cmd)
			case <-ctx.Done():
				return
			}
		}
	}()

	// Ready regardless of the broker, so that its outage does not block boot.
	sdNotify(daemon.SdNotifyReady)

	var result error
	select {
	case <-ctx.Done():
		slog.Info("stopping")
		sdNotify(daemon.SdNotifyStopping)
	case <-bus.conn.Context().Done():
		result = errors.New("lost the connection to the system bus")
	}
	stopLink()
	select {
	case <-linkDone:
	case <-time.After(stopTimeout):
	}
	return result
}

func sdNotify(state string) {
	if _, err := daemon.SdNotify(false, state); err != nil {
		slog.Warn("cannot notify systemd", "error", err)
	}
}
