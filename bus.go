package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"syscall"
	"time"

	"github.com/godbus/dbus/v5"
)

const (
	busCallTimeout = 10 * time.Second
	busRetryDelay  = 10 * time.Second

	propertiesInterface = "org.freedesktop.DBus.Properties"

	logindName    = "org.freedesktop.login1"
	logindPath    = dbus.ObjectPath("/org/freedesktop/login1")
	logindManager = "org.freedesktop.login1.Manager"

	systemdName    = "org.freedesktop.systemd1"
	systemdPath    = dbus.ObjectPath("/org/freedesktop/systemd1")
	systemdManager = "org.freedesktop.systemd1.Manager"
	systemdUnit    = "org.freedesktop.systemd1.Unit"

	errorInvalidArgs       = "org.freedesktop.DBus.Error.InvalidArgs"
	errorInProgress        = "org.freedesktop.login1.OperationInProgress"
	errorAlreadySubscribed = "org.freedesktop.systemd1.AlreadySubscribed"
)

// systemBus wraps the system bus connection. Once the connection is lost, its
// context ends and it cannot be used again.
type systemBus struct {
	conn *dbus.Conn
}

func connectSystemBus() (*systemBus, error) {
	// The default signal handler does not guarantee the order of signals.
	conn, err := dbus.ConnectSystemBus(dbus.WithSignalHandler(dbus.NewSequentialSignalHandler()))
	if err != nil {
		return nil, fmt.Errorf("system bus: %w", err)
	}
	return &systemBus{conn: conn}, nil
}

func (b *systemBus) call(ctx context.Context, name string, path dbus.ObjectPath, method string, args ...any) *dbus.Call {
	ctx, cancel := context.WithTimeout(ctx, busCallTimeout)
	defer cancel()
	return b.conn.Object(name, path).CallWithContext(ctx, method, 0, args...)
}

func (b *systemBus) logind(ctx context.Context, method string, args ...any) error {
	return b.call(ctx, logindName, logindPath, logindManager+"."+method, args...).Err
}

func (b *systemBus) logindProperty(ctx context.Context, property string, value any) error {
	return b.call(ctx, logindName, logindPath, propertiesInterface+".Get", logindManager, property).Store(value)
}

func (b *systemBus) systemd(ctx context.Context, method string, args ...any) *dbus.Call {
	return b.call(ctx, systemdName, systemdPath, systemdManager+"."+method, args...)
}

func (b *systemBus) match(ctx context.Context, options ...dbus.MatchOption) error {
	ctx, cancel := context.WithTimeout(ctx, busCallTimeout)
	defer cancel()
	return b.conn.AddMatchSignalContext(ctx, options...)
}

// signals returns a channel with all signals that match any rule of the
// connection. It is closed when the connection is lost.
func (b *systemBus) signals() <-chan *dbus.Signal {
	ch := make(chan *dbus.Signal, 16)
	b.conn.Signal(ch)
	return ch
}

// sentBy reports whether a signal really comes from the owner of a bus name.
// Match rules do not ensure that: any local user can address a signal to this
// process directly.
func (b *systemBus) sentBy(ctx context.Context, s *dbus.Signal, name string) bool {
	var owner string
	if err := b.call(ctx, "org.freedesktop.DBus", "/org/freedesktop/DBus", "org.freedesktop.DBus.GetNameOwner", name).Store(&owner); err != nil {
		slog.Warn("ignoring a signal, cannot verify its sender", "signal", s.Name, "error", err)
		return false
	}
	if s.Sender != owner {
		slog.Warn("ignoring a forged signal", "signal", s.Name, "sender", s.Sender)
		return false
	}
	return true
}

// inhibit takes a logind inhibitor lock. The caller owns the returned file
// descriptor, and closing it releases the lock.
func (b *systemBus) inhibit(ctx context.Context, what, who, why, mode string) (int, error) {
	// The call itself must not be cancelled: godbus would drop a late reply
	// without closing its descriptor, and the leaked lock would delay every
	// shutdown until this process exits.
	call := b.conn.Object(logindName, logindPath).
		Go(logindManager+".Inhibit", 0, make(chan *dbus.Call, 1), what, who, why, mode)
	ctx, cancel := context.WithTimeout(ctx, busCallTimeout)
	defer cancel()
	select {
	case <-call.Done:
		var fd dbus.UnixFD
		if err := call.Store(&fd); err != nil {
			return -1, err
		}
		return int(fd), nil
	case <-ctx.Done():
		go func() {
			<-call.Done
			var fd dbus.UnixFD
			if call.Store(&fd) == nil {
				_ = syscall.Close(int(fd))
			}
		}()
		return -1, ctx.Err()
	}
}

func isBusError(err error, name string) bool {
	var e dbus.Error
	return errors.As(err, &e) && e.Name == name
}
