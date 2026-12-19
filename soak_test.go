//go:build integration

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestSoak restarts the broker over and over and checks that the daemon keeps
// coming back without using more memory or file descriptors. It only runs if
// SOAK is set to a duration, for example:
//
//	SOAK=24h go test -tags integration -run TestSoak -timeout 25h -v .
func TestSoak(t *testing.T) {
	duration, err := time.ParseDuration(os.Getenv("SOAK"))
	if err != nil {
		t.Skip("SOAK is not set to a duration")
	}
	b, o, s, p := setUpWith(t, func(s *services) {
		s.addUnit("a.service", fakeUnit{active: "active", load: "loaded"})
	}, "--monitor-system-unit", "a.service", "--log-level", "info")

	interval := min(duration/8, 5*time.Minute)
	var baseFDs, baseKB int
	for end, round := time.Now().Add(duration), 1; time.Now().Before(end); round++ {
		mark := o.mark()
		b.docker("restart", "-t", "1")
		o.next(mark, "p/status", "online", 45*time.Second)
		s.setActive("a.service", []string{"active", "inactive"}[round%2])
		time.Sleep(interval)
		p.running()

		fds, kb := usage(t, p.cmd.Process.Pid)
		t.Logf("round %d: %d descriptors, %d KiB resident", round, fds, kb)
		// The first rounds fill caches and grow the heap to its working size.
		if round == 3 {
			baseFDs, baseKB = fds, kb
		}
		if round > 3 && (fds > baseFDs+3 || kb > baseKB+baseKB/2) {
			t.Fatalf("growing: started at %d descriptors and %d KiB", baseFDs, baseKB)
		}
	}
}

func usage(t *testing.T, pid int) (fds, residentKB int) {
	proc := fmt.Sprintf("/proc/%d", pid)
	entries, err := os.ReadDir(filepath.Join(proc, "fd"))
	if err != nil {
		t.Fatal(err)
	}
	status, err := os.ReadFile(filepath.Join(proc, "status"))
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(string(status)) {
		if v, ok := strings.CutPrefix(line, "VmRSS:"); ok {
			_, _ = fmt.Sscan(v, &residentKB)
		}
	}
	return len(entries), residentKB
}

// TestIntegrationReconnectLeak makes hundreds of connections, which would take
// days with real outages.
func TestIntegrationReconnectLeak(t *testing.T) {
	t.Parallel()
	_, o, s, p := setUp(t)
	eventually(t, 5*time.Second, "lock", func() bool { return s.lockCount() == 1 })
	reconnect := func(n int) (fds, kb int) {
		for range n {
			mark := o.mark()
			s.emit(logindPath, logindManager+".PrepareForSleep", false)
			o.next(mark, "p/status", "online", 5*time.Second)
		}
		fds, kb = usage(t, p.cmd.Process.Pid)
		t.Logf("after %d more connections: %d descriptors, %d KiB resident", n, fds, kb)
		return fds, kb
	}
	baseFDs, baseKB := reconnect(100)
	var fds, kb int
	for range 10 {
		fds, kb = reconnect(100)
	}
	if fds > baseFDs+3 || kb > baseKB+baseKB/2 {
		t.Error("the daemon is leaking")
	}
}
