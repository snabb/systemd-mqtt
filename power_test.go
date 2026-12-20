package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/godbus/dbus/v5"
)

var (
	errInvalidArgs = dbus.Error{Name: errorInvalidArgs}
	errInProgress  = dbus.Error{Name: errorInProgress}
	errDenied      = dbus.Error{Name: "org.freedesktop.DBus.Error.AccessDenied"}
)

// fakePower logs each call with its time since the start.
type fakePower struct {
	t        *testing.T
	start    time.Time
	mu       sync.Mutex
	log      []string
	logind   func(flags uint64) error
	target   error
	sleeping bool
	goodbye  func() // runs while the link goes offline
	power    *power // kept between runs
}

func (f *fakePower) add(format string, args ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.log = append(f.log, fmt.Sprintf("%v ", time.Since(f.start))+fmt.Sprintf(format, args...))
}

func (f *fakePower) PowerOff(_ context.Context, flags uint64) error {
	f.add("poweroff %#x", flags)
	return f.logind(flags)
}

func (f *fakePower) Reboot(_ context.Context, flags uint64) error {
	f.add("reboot %#x", flags)
	return f.logind(flags)
}

func (f *fakePower) Suspend(_ context.Context, flags uint64) error {
	f.add("suspend %#x", flags)
	return f.logind(flags)
}

func (f *fakePower) LockSessions(context.Context) error { f.add("lock"); return nil }

func (f *fakePower) PreparingForSleep(context.Context) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sleeping, nil
}

func (f *fakePower) InhibitDelayMax(context.Context) (time.Duration, error) {
	return 30 * time.Second, nil
}

func (f *fakePower) Inhibitors(context.Context) ([]inhibitor, error) { return nil, nil }

func (f *fakePower) StartTarget(_ context.Context, target string) error {
	f.add("start %s", target)
	return f.target
}

func (f *fakePower) expect(want ...string) {
	f.t.Helper()
	if !slices.Equal(f.log, want) {
		f.t.Errorf("got  %q\nwant %q", f.log, want)
	}
}

// runPower runs an action for the given time, then stops the process.
func runPower(t *testing.T, f *fakePower, limit time.Duration, actions ...string) {
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()
	f.t, f.start = t, time.Now()
	if f.power == nil {
		f.power = &power{manager: f, delay: 4 * time.Second, report: func(_ context.Context, preparing bool) { f.add("report %v", preparing) },
			sleeping: func(context.Context) {
				f.add("sleeping")
				if f.goodbye != nil {
					f.goodbye()
				}
			}, resumed: func() { f.add("resumed") }}
	}
	for _, action := range actions {
		f.power.start(ctx, action)
	}
	<-ctx.Done()
	synctest.Wait()
}

func always(err error) func(uint64) error { return func(uint64) error { return err } }

func TestPoweroffAccepted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakePower{logind: always(nil)}
		runPower(t, f, 40*time.Second, actionPoweroff, actionPoweroff)
		f.expect("4s poweroff 0x10")
	})
}

func TestPoweroffOldLogind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakePower{logind: func(flags uint64) error {
			if flags != 0 {
				return errInvalidArgs
			}
			return nil
		}}
		runPower(t, f, 40*time.Second, actionPoweroff)
		f.expect("4s poweroff 0x10", "4s poweroff 0x0")
	})
}

func TestPoweroffDenied(t *testing.T) {
	for _, err := range []error{errDenied, context.DeadlineExceeded, errors.New("other")} {
		synctest.Test(t, func(t *testing.T) {
			f := &fakePower{logind: always(err)}
			runPower(t, f, 5*time.Second, actionPoweroff)
			f.expect("4s poweroff 0x10", "4s report true", "4s start poweroff.target")
		})
	}
}

func TestPoweroffBusyThenAccepted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		f := &fakePower{logind: func(uint64) error {
			if calls++; calls < 3 {
				return errInProgress
			}
			return nil
		}}
		runPower(t, f, 10*time.Second, actionPoweroff)
		f.expect("4s poweroff 0x10", "6s poweroff 0x10", "8s poweroff 0x10")
	})
}

func TestPoweroffStaysBusy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakePower{logind: always(errInProgress)}
		runPower(t, f, 35*time.Second, actionPoweroff)
		if n := len(f.log); n != 18 {
			t.Fatalf("%d calls: %q", n, f.log)
		}
		f.log = f.log[15:]
		f.expect("34s poweroff 0x10", "34s report true", "34s start poweroff.target")
	})
}

func TestPoweroffAcceptedButStillRunning(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakePower{logind: always(nil)}
		runPower(t, f, 50*time.Second, actionPoweroff)
		f.expect("4s poweroff 0x10", "49s report true", "49s start poweroff.target")
	})
}

func TestPoweroffGivesUpAndCanBeRepeated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakePower{logind: always(errDenied), target: errDenied}
		runPower(t, f, 10*time.Minute, actionPoweroff)
		if n := len(f.log); n != 33 || f.log[31] != "4m54s start poweroff.target" || f.log[32] != "5m4s report false" {
			t.Fatalf("%d calls: %q", n, f.log)
		}
		f.log = nil
		runPower(t, f, 5*time.Second, actionPoweroff)
		f.expect("4s poweroff 0x10", "4s report true", "4s start poweroff.target")
	})
}

func TestReboot(t *testing.T) {
	for name, test := range map[string]struct {
		logind func(uint64) error
		want   []string
	}{
		"accepted": {always(nil), []string{"0s reboot 0x10"}},
		"denied":   {always(errDenied), []string{"0s reboot 0x10", "0s report true", "0s start reboot.target"}},
		"old logind": {func(flags uint64) error {
			if flags != 0 {
				return errInvalidArgs
			}
			return nil
		}, []string{"0s reboot 0x10", "0s reboot 0x0"}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := &fakePower{logind: test.logind}
				runPower(t, f, 5*time.Second, actionReboot)
				f.expect(test.want...)
			})
		})
	}
}

func TestPoweroffAndRebootExcludeEachOther(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakePower{logind: always(nil)}
		runPower(t, f, 10*time.Second, actionPoweroff, actionReboot)
		f.expect("4s poweroff 0x10")
		f.log = nil
		runPower(t, f, 10*time.Second, actionReboot, actionPoweroff)
		f.expect("0s reboot 0x10")
	})
}

// logind may still act on a request that it has not answered in time.
func TestSuspendUnanswered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakePower{logind: always(context.DeadlineExceeded)}
		runPower(t, f, time.Hour, actionSuspend)
		f.expect("0s suspend 0x10")
	})
}

func TestSuspend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakePower{logind: always(nil)}
		runPower(t, f, time.Hour, actionSuspend)
		f.expect("0s suspend 0x10")
	})
}

func TestSuspendDenied(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakePower{logind: always(errDenied)}
		runPower(t, f, time.Hour, actionSuspend)
		f.expect("0s suspend 0x10", "0s lock", "0s sleeping", "0s start suspend.target", "30s resumed")
		f.log, f.target = nil, errDenied
		runPower(t, f, time.Hour, actionSuspend)
		f.expect("0s suspend 0x10", "0s lock", "0s sleeping", "0s start suspend.target", "0s resumed")
	})
}

// The machine must not go to sleep again right after that sleep, nor be reported
// as online before it.
func TestAnotherSleepBeginsBeforeFallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakePower{logind: always(errDenied)}
		f.goodbye = func() {
			f.mu.Lock()
			defer f.mu.Unlock()
			f.sleeping = true
		}
		runPower(t, f, time.Hour, actionSuspend)
		f.expect("0s suspend 0x10", "0s lock", "0s sleeping")
	})
}

func TestSuspendAlreadyUnderWay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakePower{logind: always(errInProgress), sleeping: true}
		runPower(t, f, time.Hour, actionSuspend)
		f.expect("0s suspend 0x10")
	})
}

func TestSuspendStartsDuringRetryWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakePower{logind: always(errInProgress)}
		go func() {
			time.Sleep(time.Second)
			f.mu.Lock()
			defer f.mu.Unlock()
			f.sleeping = true
		}()
		runPower(t, f, time.Hour, actionSuspend)
		f.expect("0s suspend 0x10")
	})
}

func TestPendingPoweroffDoesNotBlockLock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakePower{logind: always(nil)}
		runPower(t, f, 5*time.Second, actionPoweroff, actionLock)
		f.expect("0s lock", "4s poweroff 0x10")
	})
}

func TestBackoff(t *testing.T) {
	for attempt := range 100 {
		d := backoff(attempt)
		if d < backoffMin || d > backoffMax {
			t.Errorf("attempt %d: %v", attempt, d)
		}
		if attempt == 0 && d > 2*time.Second {
			t.Errorf("first delay is %v", d)
		}
	}
}
