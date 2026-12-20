package main

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	// Public logind flag since systemd 257. Without it logind applies "block"
	// inhibitors to root too.
	logindSkipInhibitors = 1 << 4

	busyRetryDelay   = 2 * time.Second
	busyRetryLimit   = 30 * time.Second
	stopGrace        = 15 * time.Second
	directRetryDelay = 10 * time.Second
	directRetryLimit = 5 * time.Minute
	resumeWatch      = 30 * time.Second

	// logind's built-in default, used if the property cannot be read.
	defaultInhibitDelay = 5 * time.Second

	// Listing inhibitors is only for the log and must not hold up the action.
	listTimeout = time.Second
)

// powerManager is the part of logind and systemd that power actions need.
type powerManager interface {
	PowerOff(ctx context.Context, flags uint64) error
	Reboot(ctx context.Context, flags uint64) error
	Suspend(ctx context.Context, flags uint64) error
	LockSessions(ctx context.Context) error
	PreparingForSleep(ctx context.Context) (bool, error)
	InhibitDelayMax(ctx context.Context) (time.Duration, error)
	Inhibitors(ctx context.Context) ([]inhibitor, error)
	// StartTarget asks systemd directly, bypassing logind, inhibitors and polkit.
	StartTarget(ctx context.Context, target string) error
}

// inhibitor is an entry of logind's ListInhibitors. The field order matters.
type inhibitor struct {
	What, Who, Why, Mode string
	UID, PID             uint32
}

// power runs power actions. Each action runs at most once at a time, and none
// of them waits for another. Poweroff and reboot exclude each other.
type power struct {
	manager powerManager
	// delay applies to poweroff only.
	delay time.Duration
	// report publishes the shutdown state and returns within a few seconds.
	report func(ctx context.Context, preparing bool)
	// sleeping and resumed are called before and after a suspend that logind does
	// not know about. sleeping returns within a few seconds.
	sleeping func(ctx context.Context)
	resumed  func()

	mu      sync.Mutex
	pending map[string]string // action by kind
}

// start begins an action in the background. It ends early if ctx does, which
// is how this process learns that the machine is in fact going down.
func (p *power) start(ctx context.Context, action string) {
	kind := action
	if action == actionReboot {
		kind = actionPoweroff
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if pending, ok := p.pending[kind]; ok {
		slog.Info("ignoring command, an action is already pending", "action", action, "pending", pending)
		return
	}
	if p.pending == nil {
		p.pending = map[string]string{}
	}
	p.pending[kind] = action
	go func() {
		defer func() {
			p.mu.Lock()
			defer p.mu.Unlock()
			delete(p.pending, kind)
		}()
		switch action {
		case actionPoweroff:
			slog.Info("powering off", "delay", p.delay)
			if sleep(ctx, p.delay) {
				p.shutdown(ctx, action, p.manager.PowerOff)
			}
		case actionReboot:
			slog.Info("rebooting")
			p.shutdown(ctx, action, p.manager.Reboot)
		case actionSuspend:
			p.suspend(ctx)
		case actionLock:
			p.lock(ctx)
		}
	}()
}

// shutdown powers off or reboots. The target is named after the action.
func (p *power) shutdown(ctx context.Context, action string, request func(context.Context, uint64) error) {
	p.logBlockers(ctx, "shutdown")
	err := p.askLogind(ctx, request, nil)
	if ctx.Err() != nil {
		return
	}
	if err == nil {
		limit, err := p.manager.InhibitDelayMax(ctx)
		if err != nil {
			slog.Warn("cannot read logind's InhibitDelayMaxUSec", "error", err)
			limit = defaultInhibitDelay
		}
		slog.Info("logind accepted the " + action)
		if !sleep(ctx, limit+stopGrace) {
			return
		}
		slog.Error("still running although logind accepted the " + action + ", asking systemd directly")
	} else {
		slog.Warn("logind did not accept the "+action+", asking systemd directly", "error", err)
	}

	p.report(ctx, true)
	for deadline := time.Now().Add(directRetryLimit); ; {
		err := p.manager.StartTarget(ctx, action+".target")
		if err == nil {
			slog.Info("systemd accepted the " + action)
		} else if ctx.Err() == nil {
			slog.Error("systemd did not accept the "+action, "error", err)
		}
		// systemd stops this process if the shutdown really proceeds, so keep
		// trying even after it has accepted.
		if !sleep(ctx, directRetryDelay) {
			return
		}
		if !time.Now().Before(deadline) {
			break
		}
	}
	slog.Log(ctx, levelCritical, "giving up, the machine is still running", "action", action)
	p.report(ctx, false)
}

func (p *power) suspend(ctx context.Context) {
	slog.Info("suspending")
	start := time.Now()
	p.logBlockers(ctx, "sleep")
	// Repeating a request that has had its effect, or still will, would suspend
	// the machine again after the resume.
	preparing := func() bool {
		sleeping, err := p.manager.PreparingForSleep(ctx)
		return err == nil && sleeping
	}
	err := p.askLogind(ctx, p.manager.Suspend, func() bool { return preparing() || sleptSince(start) })
	if err == nil || ctx.Err() != nil || sleptSince(start) {
		return
	}
	if errors.Is(err, context.DeadlineExceeded) {
		slog.Error("logind did not answer, but may still suspend", "error", err)
		return
	}
	slog.Warn("logind did not suspend, asking systemd directly", "error", err)
	// This path skips PrepareForSleep, which desktops use to lock the screen.
	p.lock(ctx)
	p.sleeping(ctx)
	// Another sleep may have begun meanwhile. If it is still under way, logind
	// will announce the resume.
	if preparing() {
		return
	}
	defer p.resumed()
	if sleptSince(start) {
		return
	}
	if err := p.manager.StartTarget(ctx, "suspend.target"); err != nil {
		slog.Error("systemd did not suspend", "error", err)
		return
	}
	if waitForResume(ctx) {
		slog.Info("resumed from sleep")
	}
}

// sleptSince reports whether the machine has slept since t. While it sleeps, the
// wall clock moves on but the monotonic clock does not.
func sleptSince(t time.Time) bool {
	now := time.Now()
	// Round(0) strips the monotonic reading.
	return now.Round(0).Sub(t.Round(0))-now.Sub(t) > time.Second
}

// waitForResume reports whether the machine slept within the next
// resumeWatch of running time.
func waitForResume(ctx context.Context) bool {
	for start := time.Now(); time.Since(start) < resumeWatch; {
		before := time.Now()
		if !sleep(ctx, time.Second) {
			return false
		}
		if sleptSince(before) {
			return true
		}
	}
	return false
}

func (p *power) lock(ctx context.Context) {
	slog.Info("locking all sessions")
	if err := p.manager.LockSessions(ctx); err != nil {
		slog.Error("cannot lock sessions", "error", err)
	}
}

// logBlockers logs which programs are about to be overridden.
func (p *power) logBlockers(ctx context.Context, what string) {
	ctx, cancel := context.WithTimeout(ctx, listTimeout)
	defer cancel()
	inhibitors, err := p.manager.Inhibitors(ctx)
	if err != nil {
		slog.Warn("cannot list inhibitors", "error", err)
		return
	}
	for _, i := range inhibitors {
		if i.Mode == "block" && slices.Contains(strings.Split(i.What, ":"), what) {
			slog.Warn("overriding a program that blocks this", "program", i.Who, "reason", i.Why, "uid", i.UID, "pid", i.PID)
		}
	}
}

// askLogind makes a request that overrides inhibitors. It retries while logind
// is busy, unless done reports that the action is already under way.
func (p *power) askLogind(ctx context.Context, request func(context.Context, uint64) error, done func() bool) error {
	flags := uint64(logindSkipInhibitors)
	deadline := time.Now().Add(busyRetryLimit)
	for {
		err := request(ctx, flags)
		switch {
		case isBusError(err, errorInvalidArgs) && flags != 0:
			// systemd before 257 rejects the flag and lets root bypass
			// inhibitors without it.
			flags = 0
			continue
		case isBusError(err, errorInProgress):
			if done != nil && done() {
				return nil
			}
			if !time.Now().Before(deadline) || !sleep(ctx, busyRetryDelay) {
				return err
			}
			if done != nil && done() {
				return nil
			}
			continue
		}
		return err
	}
}

// sleep reports whether the full time passed before ctx ended.
func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// busPowerManager implements powerManager on the system bus.
type busPowerManager struct {
	bus *systemBus
}

func (m busPowerManager) PowerOff(ctx context.Context, flags uint64) error {
	return m.bus.logind(ctx, "PowerOffWithFlags", flags)
}

func (m busPowerManager) Reboot(ctx context.Context, flags uint64) error {
	return m.bus.logind(ctx, "RebootWithFlags", flags)
}

func (m busPowerManager) Suspend(ctx context.Context, flags uint64) error {
	return m.bus.logind(ctx, "SuspendWithFlags", flags)
}

func (m busPowerManager) LockSessions(ctx context.Context) error {
	return m.bus.logind(ctx, "LockSessions")
}

func (m busPowerManager) PreparingForSleep(ctx context.Context) (bool, error) {
	var sleeping bool
	err := m.bus.logindProperty(ctx, "PreparingForSleep", &sleeping)
	return sleeping, err
}

func (m busPowerManager) InhibitDelayMax(ctx context.Context) (time.Duration, error) {
	var usec uint64
	err := m.bus.logindProperty(ctx, "InhibitDelayMaxUSec", &usec)
	// The cap keeps a bogus value from postponing the fallback for good.
	return time.Duration(min(usec, uint64(10*time.Minute/time.Microsecond))) * time.Microsecond, err
}

func (m busPowerManager) Inhibitors(ctx context.Context) ([]inhibitor, error) {
	var list []inhibitor
	err := m.bus.call(ctx, logindName, logindPath, logindManager+".ListInhibitors").Store(&list)
	return list, err
}

func (m busPowerManager) StartTarget(ctx context.Context, target string) error {
	// The mode logind itself uses: later jobs cannot cancel the shutdown.
	return m.bus.systemd(ctx, "StartUnit", target, "replace-irreversibly").Err
}
