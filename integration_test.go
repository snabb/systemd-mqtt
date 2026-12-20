//go:build integration

// The integration tests run the real binary against fake logind and systemd
// services on a private bus, and a real Mosquitto in Docker. The binary is
// always given the address of the private bus, so it cannot reach the host's.
package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/godbus/dbus/v5"
)

const mosquittoImage = "eclipse-mosquitto:2"

var binary string

func TestMain(m *testing.M) { os.Exit(testMain(m)) }

func testMain(m *testing.M) int {
	dir, err := os.MkdirTemp("", "systemd-mqtt-test")
	if err != nil {
		panic(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	binary = filepath.Join(dir, "systemd-mqtt")
	args := []string{"build", "-o", binary}
	// The race detector distorts the memory use that the soak test measures.
	if os.Getenv("SOAK") == "" {
		args = append(args, "-race")
	}
	if out, err := exec.Command("go", append(args, ".")...).CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "%s\n", out)
		return 1
	}
	return m.Run()
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

// --- broker

type broker struct {
	t    *testing.T
	id   string
	port int
}

func freePort() int {
	l := must(net.Listen("tcp", "127.0.0.1:0"))
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port
}

// newBroker creates a broker without starting it. files are placed next to
// its configuration in /mosquitto/config.
func newBroker(t *testing.T, conf string, files map[string][]byte) *broker {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if files == nil {
		files = map[string][]byte{}
	}
	files["mosquitto.conf"] = []byte(conf)
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	b := &broker{t: t, port: freePort()}
	out, err := exec.Command("docker", "create", "-p", fmt.Sprintf("127.0.0.1:%d:1883", b.port),
		"-v", dir+":/mosquitto/config:ro", mosquittoImage).Output()
	if err != nil {
		t.Fatalf("docker create: %v", err)
	}
	b.id = strings.TrimSpace(string(out))
	t.Cleanup(func() { _ = exec.Command("docker", "rm", "-fv", b.id).Run() })
	return b
}

func (b *broker) docker(args ...string) {
	b.t.Helper()
	if out, err := exec.Command("docker", append(args, b.id)...).CombinedOutput(); err != nil {
		b.t.Fatalf("docker %v: %v: %s", args, err, out)
	}
}

const anonymous = "listener 1883\nallow_anonymous true\n"

// --- observer

type message struct {
	at             time.Time
	topic, payload string
	retained       bool
}

// observer records everything that the broker distributes.
type observer struct {
	t      *testing.T
	client paho.Client
	mu     sync.Mutex
	log    []message
}

func observe(t *testing.T, port int) *observer {
	o := &observer{t: t}
	opts := paho.NewClientOptions().AddBroker(fmt.Sprintf("tcp://127.0.0.1:%d", port)).
		SetClientID("observer").SetConnectRetry(true).SetConnectRetryInterval(100 * time.Millisecond).
		SetMaxReconnectInterval(200 * time.Millisecond)
	opts.SetOnConnectHandler(func(c paho.Client) {
		c.Subscribe("#", 1, func(_ paho.Client, m paho.Message) {
			o.mu.Lock()
			defer o.mu.Unlock()
			o.log = append(o.log, message{time.Now(), m.Topic(), string(m.Payload()), m.Retained()})
		})
	})
	o.client = paho.NewClient(opts)
	if token := o.client.Connect(); !token.WaitTimeout(20*time.Second) || token.Error() != nil {
		t.Fatalf("observer: %v", token.Error())
	}
	t.Cleanup(func() { o.client.Disconnect(0) })
	return o
}

func (o *observer) publish(topic, payload string, retained bool) {
	o.t.Helper()
	if token := o.client.Publish(topic, 1, retained, payload); !token.WaitTimeout(10*time.Second) || token.Error() != nil {
		o.t.Fatalf("publish %s: %v", topic, token.Error())
	}
}

func (o *observer) mark() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.log)
}

// next waits for a message after position from and returns it with the
// position that follows it.
func (o *observer) next(from int, topic, payload string, timeout time.Duration) (message, int) {
	o.t.Helper()
	var found message
	end := 0
	eventually(o.t, timeout, fmt.Sprintf("message %s %s", topic, payload), func() bool {
		o.mu.Lock()
		defer o.mu.Unlock()
		for i := from; i < len(o.log); i++ {
			if m := o.log[i]; m.topic == topic && (payload == "" || m.payload == payload) {
				found, end = m, i+1
				return true
			}
		}
		return false
	})
	return found, end
}

func eventually(t *testing.T, timeout time.Duration, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(timeout); !ok(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v: %s", timeout, what)
		}
	}
}

// --- fake services

type fakeUnit struct {
	active, load string
	isolate      bool
}

type services struct {
	t       *testing.T
	address string
	daemon  *exec.Cmd
	conn    *dbus.Conn

	mu    sync.Mutex
	calls []string
	locks []*os.File // read ends; EOF means that the lock was released
	units map[string]*fakeUnit

	// Set through configure, before the daemon starts.
	powerOff     func(flags uint64) *dbus.Error
	inhibitDelay time.Duration // applies to the first call only
}

const busConfig = `<!DOCTYPE busconfig PUBLIC "-//freedesktop//DTD D-Bus Bus Configuration 1.0//EN"
 "http://www.freedesktop.org/standards/dbus/1.0/busconfig.dtd">
<busconfig><type>system</type><listen>unix:path=%s</listen><auth>EXTERNAL</auth>
<policy context="default"><allow user="*"/><allow own="*"/><allow send_destination="*"/>
<allow send_type="signal"/><allow receive_sender="*"/></policy></busconfig>`

func unitPath(name string) dbus.ObjectPath {
	return systemdPath + "/unit/" + dbus.ObjectPath(strings.NewReplacer(".", "_2e", "-", "_2d").Replace(name))
}

func newServices(t *testing.T) *services {
	dir := must(os.MkdirTemp("", "smbus"))
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	s := &services{t: t, address: "unix:path=" + dir + "/bus", units: map[string]*fakeUnit{}}
	conf := filepath.Join(dir, "conf")
	if err := os.WriteFile(conf, fmt.Appendf(nil, busConfig, dir+"/bus"), 0o644); err != nil {
		t.Fatal(err)
	}
	s.daemon = exec.Command("dbus-daemon", "--nofork", "--nopidfile", "--config-file", conf)
	s.daemon.Stderr = os.Stderr
	if err := s.daemon.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.daemon.Process.Kill(); _ = s.daemon.Wait() })
	eventually(t, 10*time.Second, "private bus", func() bool {
		var err error
		s.conn, err = dbus.Connect(s.address)
		return err == nil
	})

	check := func(err error) {
		if err != nil {
			t.Fatal(err)
		}
	}
	check(s.conn.ExportMethodTable(map[string]any{
		"PowerOffWithFlags": func(flags uint64) *dbus.Error {
			s.record("PowerOff %#x", flags)
			s.mu.Lock()
			powerOff := s.powerOff
			s.mu.Unlock()
			if powerOff != nil {
				return powerOff(flags)
			}
			return nil
		},
		"RebootWithFlags":  func(flags uint64) *dbus.Error { s.record("Reboot %#x", flags); return nil },
		"SuspendWithFlags": func(flags uint64) *dbus.Error { s.record("Suspend %#x", flags); return nil },
		"LockSessions":     func() *dbus.Error { s.record("Lock"); return nil },
		"Inhibit":          s.inhibit,
		"ListInhibitors": func() ([]inhibitor, *dbus.Error) {
			return []inhibitor{
				{"shutdown:idle", "editor", "unsaved work", "block", 1000, 42},
				{"shutdown", "late", "only delays", "delay", 0, 43},
				{"sleep", "player", "playing", "block", 1000, 44},
			}, nil
		},
	}, logindPath, logindManager))
	check(s.conn.ExportMethodTable(map[string]any{
		"Get": func(_, name string) (dbus.Variant, *dbus.Error) {
			switch name {
			case "InhibitDelayMaxUSec":
				return dbus.MakeVariant(uint64(5_000_000)), nil
			default:
				return dbus.MakeVariant(false), nil
			}
		},
	}, logindPath, propertiesInterface))

	job := func(verb string) any {
		return func(unit, mode string) (dbus.ObjectPath, *dbus.Error) {
			s.record("%s %s %s", verb, unit, mode)
			return systemdPath + "/job/1", nil
		}
	}
	check(s.conn.ExportMethodTable(map[string]any{
		"Subscribe":   func() *dbus.Error { s.record("Subscribe"); return nil },
		"StartUnit":   job("Start"),
		"StopUnit":    job("Stop"),
		"RestartUnit": job("Restart"),
		"LoadUnit": func(name string) (dbus.ObjectPath, *dbus.Error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.units[name] == nil {
				return "/", dbus.NewError("org.freedesktop.DBus.Error.InvalidArgs", []any{"bad unit name"})
			}
			return unitPath(name), nil
		},
	}, systemdPath, systemdManager))
	for _, name := range []string{logindName, systemdName} {
		reply, err := s.conn.RequestName(name, dbus.NameFlagDoNotQueue)
		if err != nil || reply != dbus.RequestNameReplyPrimaryOwner {
			t.Fatalf("own %s: %v %v", name, reply, err)
		}
	}
	return s
}

func (s *services) configure(powerOff func(uint64) *dbus.Error, inhibitDelay time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.powerOff, s.inhibitDelay = powerOff, inhibitDelay
}

func (s *services) inhibit(what, _, _, mode string) (dbus.UnixFD, *dbus.Error) {
	s.mu.Lock()
	delay := s.inhibitDelay
	s.inhibitDelay = 0
	s.mu.Unlock()
	time.Sleep(delay)
	if what != "shutdown:sleep" || mode != "delay" {
		return 0, dbus.MakeFailedError(errors.New("unexpected inhibitor"))
	}
	r, w, err := os.Pipe()
	if err != nil {
		return 0, dbus.MakeFailedError(err)
	}
	s.mu.Lock()
	s.locks = append(s.locks, r)
	s.mu.Unlock()
	// The reply duplicates the descriptor when it is sent, so that this copy
	// can be closed a moment later.
	fd := dbus.UnixFD(w.Fd())
	time.AfterFunc(300*time.Millisecond, func() { _ = w.Close() })
	return fd, nil
}

func (s *services) lockCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.locks)
}

// released reports whether lock i has been closed by everyone.
func (s *services) released(i int, timeout time.Duration) bool {
	s.mu.Lock()
	lock := s.locks[i]
	s.mu.Unlock()
	_ = lock.SetReadDeadline(time.Now().Add(timeout))
	_, err := lock.Read(make([]byte, 1))
	return err == io.EOF
}

func (s *services) record(format string, args ...any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, fmt.Sprintf(format, args...))
}

func (s *services) called(call string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Contains(s.calls, call)
}

func (s *services) expectCall(call string, timeout time.Duration) {
	s.t.Helper()
	eventually(s.t, timeout, "call "+call, func() bool { return s.called(call) })
}

func (s *services) emit(path dbus.ObjectPath, name string, values ...any) {
	s.t.Helper()
	if err := s.conn.Emit(path, name, values...); err != nil {
		s.t.Fatal(err)
	}
}

func (s *services) addUnit(name string, unit fakeUnit) {
	s.mu.Lock()
	s.units[name] = &unit
	s.mu.Unlock()
	if err := s.conn.ExportMethodTable(map[string]any{
		"GetAll": func(string) (map[string]dbus.Variant, *dbus.Error) {
			s.mu.Lock()
			defer s.mu.Unlock()
			u := s.units[name]
			return map[string]dbus.Variant{
				"ActiveState":  dbus.MakeVariant(u.active),
				"LoadState":    dbus.MakeVariant(u.load),
				"AllowIsolate": dbus.MakeVariant(u.isolate),
			}, nil
		},
	}, unitPath(name), propertiesInterface); err != nil {
		s.t.Fatal(err)
	}
}

func (s *services) setActive(name, state string) {
	s.mu.Lock()
	s.units[name].active = state
	s.mu.Unlock()
	s.emit(unitPath(name), propertiesInterface+".PropertiesChanged", systemdUnit,
		map[string]dbus.Variant{"ActiveState": dbus.MakeVariant(state)}, []string{})
}

// --- daemon under test

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type process struct {
	t    *testing.T
	cmd  *exec.Cmd
	log  syncBuffer
	done chan struct{}
}

func start(t *testing.T, s *services, port int, args ...string) *process {
	return startEnv(t, s, port, nil, args...)
}

func startEnv(t *testing.T, s *services, port int, env []string, args ...string) *process {
	p := &process{t: t, done: make(chan struct{})}
	p.cmd = exec.Command(binary, append([]string{"--mqtt-host", "localhost", "--mqtt-port", fmt.Sprint(port),
		"--mqtt-topic-prefix", "p", "--poweroff-delay-seconds", "0.5", "--log-level", "debug"}, args...)...)
	p.cmd.Env = append(os.Environ(), "DBUS_SYSTEM_BUS_ADDRESS="+s.address, "NOTIFY_SOCKET=")
	p.cmd.Env = append(p.cmd.Env, env...)
	p.cmd.Stderr = &p.log
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { defer close(p.done); _ = p.cmd.Wait() }()
	t.Cleanup(func() {
		_ = p.cmd.Process.Kill()
		<-p.done
		if strings.Contains(p.log.String(), "DATA RACE") {
			t.Error("data race in the daemon")
		}
		if t.Failed() {
			t.Logf("daemon log:\n%s", p.log.String())
		}
	})
	return p
}

func plain(args ...string) []string { return append([]string{"--mqtt-disable-tls"}, args...) }

func (p *process) exit(timeout time.Duration) int {
	p.t.Helper()
	select {
	case <-p.done:
	case <-time.After(timeout):
		p.t.Fatalf("still running after %v", timeout)
	}
	return p.cmd.ProcessState.ExitCode()
}

func (p *process) running() {
	p.t.Helper()
	select {
	case <-p.done:
		p.t.Fatal("the daemon has exited")
	default:
	}
}

// setUp starts everything and waits until the daemon is online.
func setUp(t *testing.T, args ...string) (*broker, *observer, *services, *process) {
	return setUpWith(t, func(*services) {}, args...)
}

// --- tests

func TestIntegrationLifecycle(t *testing.T) {
	t.Parallel()
	_, o, s, p := setUp(t)

	// Once the state is known, a new connection must send everything in order.
	o.next(0, "p/preparing-for-shutdown", "false", 10*time.Second)
	mark := o.mark()
	s.emit(logindPath, logindManager+".PrepareForSleep", false)
	_, end := o.next(mark, "p/status", "online", 5*time.Second)
	o.mu.Lock()
	var order []string
	for _, m := range o.log[mark:end] {
		order = append(order, m.topic+" "+m.payload[:min(len(m.payload), 7)])
	}
	o.mu.Unlock()
	if want := []string{"p/status offline", "homeassistant/device/" + defaultObjectID() + "/config {\"devic",
		"p/preparing-for-shutdown false", "p/status online"}; !slices.Equal(order, want) {
		t.Errorf("messages of the new connection: %q, want %q", order, want)
	}

	for topic, call := range map[string]string{"p/suspend": "Suspend 0x10", "p/lock-all-sessions": "Lock", "p/poweroff": "PowerOff 0x10"} {
		o.publish(topic, "anything", false)
		s.expectCall(call, 5*time.Second)
	}

	mark = o.mark()
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	if code := p.exit(3 * time.Second); code != 0 {
		t.Errorf("exit code %d", code)
	}
	o.next(mark, "p/status", "offline", time.Second)
}

func defaultObjectID() string {
	return objectIDInvalid.ReplaceAllString(entityPrefix+must(os.Hostname()), "")
}

func TestIntegrationRetainedCommandIgnored(t *testing.T) {
	t.Parallel()
	b := newBroker(t, anonymous, nil)
	b.docker("start")
	o := observe(t, b.port)
	o.publish("p/poweroff", "x", true)
	s := newServices(t)
	p := start(t, s, b.port, plain()...)
	o.next(0, "p/status", "online", 15*time.Second)
	eventually(t, 5*time.Second, "retained message seen", func() bool {
		return strings.Contains(p.log.String(), "ignoring retained message")
	})
	time.Sleep(2 * time.Second)
	if s.called("PowerOff 0x10") {
		t.Error("a retained command was executed")
	}
}

func TestIntegrationBrokerDownThenRestarted(t *testing.T) {
	t.Parallel()
	b := newBroker(t, anonymous, nil)
	s := newServices(t)
	p := start(t, s, b.port, plain()...)
	time.Sleep(3 * time.Second)
	p.running()
	b.docker("start")
	o := observe(t, b.port)
	o.next(0, "p/status", "online", 15*time.Second)

	for range 3 {
		time.Sleep(backoffReset + time.Second)
		mark := o.mark()
		b.docker("restart", "-t", "1")
		// The first retries come after at most 2 s and 4 s.
		o.next(mark, "p/status", "online", 10*time.Second)
	}
	o.publish("p/lock-all-sessions", "", false)
	s.expectCall("Lock", 5*time.Second)
}

func TestIntegrationDeadConnection(t *testing.T) {
	t.Parallel()
	b := newBroker(t, anonymous, nil)
	b.docker("start")
	o := observe(t, b.port)
	s := newServices(t)
	proxy := newProxy(t, b.port)
	start(t, s, proxy.port, plain()...)
	_, mark := o.next(0, "p/status", "online", 15*time.Second)
	proxy.freeze()
	// 30 s keepalive, 10 s for the answer, 5 s check interval, then backoff.
	o.next(mark, "p/status", "online", 60*time.Second)
	o.publish("p/lock-all-sessions", "", false)
	s.expectCall("Lock", 5*time.Second)
}

func TestIntegrationRejectedLogin(t *testing.T) {
	t.Parallel()
	b := newBroker(t, "listener 1883\nallow_anonymous false\npassword_file /mosquitto/config/pw\n", map[string][]byte{"pw": nil})
	b.docker("start")
	s := newServices(t)
	p := start(t, s, b.port, plain("--mqtt-username", "me", "--mqtt-password", "hunter2")...)
	eventually(t, 20*time.Second, "repeated login errors", func() bool {
		return strings.Count(p.log.String(), "level=ERROR") >= 3
	})
	p.running()
	if strings.Contains(p.log.String(), "hunter2") {
		t.Error("the password was logged")
	}
}

func TestIntegrationReboot(t *testing.T) {
	t.Parallel()
	_, o, s, p := setUp(t)
	o.publish("p/reboot", "", false)
	s.expectCall("Reboot 0x10", 5*time.Second)
	o.publish("p/poweroff", "", false)
	eventually(t, 5*time.Second, "refusal", func() bool {
		return strings.Contains(p.log.String(), "action=poweroff pending=reboot")
	})
}

func TestIntegrationDisabledAction(t *testing.T) {
	t.Parallel()
	_, o, s, _ := setUp(t, "--disable-action", "suspend")
	o.publish("p/suspend", "", false)
	o.publish("p/lock-all-sessions", "", false)
	s.expectCall("Lock", 5*time.Second)
	time.Sleep(500 * time.Millisecond)
	if s.called("Suspend 0x10") {
		t.Error("a disabled action was performed")
	}
}

func TestIntegrationHungPoweroff(t *testing.T) {
	t.Parallel()
	_, o, s, _ := setUpWith(t, func(s *services) {
		s.configure(func(uint64) *dbus.Error { time.Sleep(time.Minute); return nil }, 0)
	})
	mark := o.mark()
	o.publish("p/poweroff", "", false)
	s.expectCall("PowerOff 0x10", 5*time.Second)
	o.publish("p/lock-all-sessions", "", false)
	s.expectCall("Lock", time.Second)
	s.expectCall("Start poweroff.target replace-irreversibly", 13*time.Second)
	o.next(mark, "p/preparing-for-shutdown", "true", time.Second)
}

func setUpWith(t *testing.T, prepare func(*services), args ...string) (*broker, *observer, *services, *process) {
	b := newBroker(t, anonymous, nil)
	b.docker("start")
	o := observe(t, b.port)
	s := newServices(t)
	prepare(s)
	p := start(t, s, b.port, plain(args...)...)
	o.next(0, "p/status", "online", 15*time.Second)
	return b, o, s, p
}

func TestIntegrationDeniedPoweroff(t *testing.T) {
	t.Parallel()
	_, o, s, p := setUpWith(t, func(s *services) {
		s.configure(func(uint64) *dbus.Error { return &errDenied }, 0)
	})
	o.publish("p/poweroff", "", false)
	s.expectCall("Start poweroff.target replace-irreversibly", 5*time.Second)
	if log := p.log.String(); strings.Count(log, "overriding a program") != 1 || !strings.Contains(log, "program=editor") {
		t.Error("the log does not name exactly the program that was overridden")
	}
}

func TestIntegrationOldLogind(t *testing.T) {
	t.Parallel()
	_, o, s, _ := setUpWith(t, func(s *services) {
		s.configure(func(flags uint64) *dbus.Error {
			if flags != 0 {
				return &errInvalidArgs
			}
			return nil
		}, 0)
	})
	o.publish("p/poweroff", "", false)
	s.expectCall("PowerOff 0x0", 5*time.Second)
	if s.called("Start poweroff.target replace-irreversibly") {
		t.Error("fallback used although logind accepted")
	}
}

func TestIntegrationShutdownReport(t *testing.T) {
	t.Parallel()
	b, o, s, p := setUp(t)
	eventually(t, 5*time.Second, "lock", func() bool { return s.lockCount() == 1 })
	if s.released(0, time.Second) {
		t.Fatal("the lock is not held")
	}
	mark := o.mark()
	s.emit(logindPath, logindManager+".PrepareForShutdown", true)
	o.next(mark, "p/preparing-for-shutdown", "true", 2*time.Second)
	if !s.released(0, 2*time.Second) {
		t.Fatal("the lock was not released")
	}
	// A cancelled shutdown.
	s.emit(logindPath, logindManager+".PrepareForShutdown", false)
	o.next(mark, "p/preparing-for-shutdown", "false", 2*time.Second)
	eventually(t, 2*time.Second, "new lock", func() bool { return s.lockCount() == 2 })

	// Without a broker the shutdown must not be held up.
	b.docker("stop", "-t", "1")
	eventually(t, 5*time.Second, "disconnection", func() bool {
		return strings.Contains(p.log.String(), "no connection to the broker")
	})
	s.emit(logindPath, logindManager+".PrepareForShutdown", true)
	if !s.released(1, time.Second) {
		t.Error("the lock was not released while disconnected")
	}
}

func TestIntegrationUnresponsiveBrokerDoesNotHoldUpShutdown(t *testing.T) {
	t.Parallel()
	b, _, s, _ := setUp(t)
	eventually(t, 5*time.Second, "lock", func() bool { return s.lockCount() == 1 })
	b.docker("pause")
	defer b.docker("unpause")
	s.emit(logindPath, logindManager+".PrepareForShutdown", true)
	if s.released(0, reportTimeout-500*time.Millisecond) {
		t.Error("the lock was released without waiting for the broker")
	}
	if !s.released(0, time.Second) {
		t.Error("the lock was not released in time")
	}
}

// Match rules do not stop a signal that is addressed to the daemon.
func TestIntegrationForgedSignals(t *testing.T) {
	t.Parallel()
	_, o, s, p := setUpWith(t, func(s *services) {
		s.addUnit("a.service", fakeUnit{active: "inactive", load: "loaded"})
	}, "--monitor-system-unit", "a.service")
	eventually(t, 5*time.Second, "lock", func() bool { return s.lockCount() == 1 })
	o.next(0, "p/unit/system/a.service/active-state", "inactive", 5*time.Second)
	mark := o.mark()

	other := must(dbus.Connect(s.address))
	defer func() { _ = other.Close() }()
	var names []string
	if err := other.BusObject().Call("org.freedesktop.DBus.ListNames", 0).Store(&names); err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		if !strings.HasPrefix(name, ":") {
			continue
		}
		for _, f := range []struct {
			path          dbus.ObjectPath
			iface, member string
			body          []any
		}{
			{logindPath, logindManager, "PrepareForShutdown", []any{true}},
			{logindPath, logindManager, "PrepareForSleep", []any{true}},
			{unitPath("a.service"), propertiesInterface, "PropertiesChanged", []any{systemdUnit,
				map[string]dbus.Variant{"ActiveState": dbus.MakeVariant("failed")}, []string{}}},
		} {
			other.Send(&dbus.Message{Type: dbus.TypeSignal, Body: f.body, Headers: map[dbus.HeaderField]dbus.Variant{
				dbus.FieldDestination: dbus.MakeVariant(name),
				dbus.FieldPath:        dbus.MakeVariant(f.path),
				dbus.FieldInterface:   dbus.MakeVariant(f.iface),
				dbus.FieldMember:      dbus.MakeVariant(f.member),
				dbus.FieldSignature:   dbus.MakeVariant(dbus.SignatureOf(f.body...)),
			}}, nil)
		}
	}
	eventually(t, 5*time.Second, "three refusals", func() bool {
		return strings.Count(p.log.String(), "ignoring a forged signal") == 3
	})
	if s.released(0, time.Second) {
		t.Error("a forged signal released the lock")
	}
	if n := o.mark(); n != mark {
		t.Errorf("a forged signal caused %d messages", n-mark)
	}
}

func TestIntegrationLateInhibitReply(t *testing.T) {
	t.Parallel()
	_, _, s, _ := setUpWith(t, func(s *services) { s.configure(nil, 12*time.Second) })
	eventually(t, 25*time.Second, "two locks", func() bool { return s.lockCount() == 2 })
	if !s.released(0, 3*time.Second) {
		t.Error("the lock from the late reply leaked")
	}
	if s.released(1, time.Second) {
		t.Error("the second lock is not held")
	}
}

func TestIntegrationHomeAssistantRestart(t *testing.T) {
	t.Parallel()
	_, o, _, _ := setUp(t)
	time.Sleep(resendDelay + time.Second) // the resend after connecting
	discoveryTopic := "homeassistant/device/" + defaultObjectID() + "/config"

	mark := o.mark()
	o.publish("homeassistant/status", "offline", false)
	o.publish("homeassistant/status", "online", false)
	sent, _ := o.next(mark, "homeassistant/status", "online", time.Second)
	found, _ := o.next(mark, discoveryTopic, "", time.Second)
	state, _ := o.next(mark, "p/preparing-for-shutdown", "false", resendDelay+2*time.Second)
	if found.at.Sub(sent.at) > time.Second || state.at.Sub(found.at) < resendDelay-time.Second {
		t.Errorf("discovery after %v, states after %v", found.at.Sub(sent.at), state.at.Sub(sent.at))
	}
}

func TestIntegrationSleep(t *testing.T) {
	t.Parallel()
	b, o, s, p := setUp(t)
	eventually(t, 5*time.Second, "lock", func() bool { return s.lockCount() == 1 })
	mark := o.mark()
	s.emit(logindPath, logindManager+".PrepareForSleep", true)
	o.next(mark, "p/status", "offline", time.Second)
	if !s.released(0, time.Second) {
		t.Fatal("the lock was not released")
	}
	mark = o.mark()
	time.Sleep(3 * time.Second)
	if n := o.mark(); n != mark {
		t.Errorf("%d messages during the sleep", n-mark)
	}
	s.emit(logindPath, logindManager+".PrepareForSleep", false)
	o.next(mark, "p/status", "online", 3*time.Second)
	eventually(t, 2*time.Second, "new lock", func() bool { return s.lockCount() == 2 })
	if s.released(1, time.Second) {
		t.Error("the new lock is not held")
	}

	b.docker("pause")
	defer b.docker("unpause")
	s.emit(logindPath, logindManager+".PrepareForSleep", true)
	if !s.released(1, reportTimeout+500*time.Millisecond) {
		t.Error("an unresponsive broker held up the sleep")
	}
	p.running()
}

func TestIntegrationMissedResume(t *testing.T) {
	t.Parallel()
	_, o, s, _ := setUp(t)
	eventually(t, 5*time.Second, "lock", func() bool { return s.lockCount() == 1 })
	mark := o.mark()
	s.emit(logindPath, logindManager+".PrepareForSleep", true)
	o.next(mark, "p/status", "offline", time.Second)
	o.next(mark, "p/status", "online", sleepLimit+5*time.Second)
	eventually(t, 5*time.Second, "new lock", func() bool { return s.lockCount() == 2 })
	if s.released(1, time.Second) {
		t.Error("the new lock is not held")
	}
}

// The resume is also noticed if the start of the sleep was missed.
func TestIntegrationResume(t *testing.T) {
	t.Parallel()
	_, o, s, _ := setUp(t)
	eventually(t, 5*time.Second, "lock", func() bool { return s.lockCount() == 1 })
	mark := o.mark()
	s.emit(logindPath, logindManager+".PrepareForSleep", false)
	o.next(mark, "p/status", "online", 3*time.Second)
}

func TestIntegrationUnits(t *testing.T) {
	t.Parallel()
	_, o, s, _ := setUpWith(t, func(s *services) {
		s.addUnit("a.service", fakeUnit{active: "inactive", load: "loaded"})
		s.addUnit("r.target", fakeUnit{active: "inactive", load: "loaded", isolate: true})
	}, "--monitor-system-unit", "a.service", "--monitor-system-unit", "missing.service",
		"--control-system-unit", "a.service", "--control-system-unit", "r.target")
	const aState = "p/unit/system/a.service/active-state"
	_, at := o.next(0, aState, "inactive", 5*time.Second)
	for _, state := range []string{"activating", "active"} {
		s.setActive("a.service", state)
		_, at = o.next(at, aState, state, 2*time.Second)
	}

	o.publish("p/unit/system/a.service/restart", "", false)
	s.expectCall("Restart a.service replace", 2*time.Second)
	o.publish("p/unit/system/a.service/stop", "", false)
	s.expectCall("Stop a.service replace", 2*time.Second)
	o.publish("p/unit/system/r.target/isolate", "", false)
	s.expectCall("Start r.target isolate", 2*time.Second)

	var last message
	o.mu.Lock()
	for _, m := range o.log {
		if strings.HasSuffix(m.topic, "/config") {
			last = m
		}
	}
	o.mu.Unlock()
	var d discovery
	if err := json.Unmarshal([]byte(last.payload), &d); err != nil {
		t.Fatal(err)
	}
	if _, ok := d.Components["unit/system/r.target/isolate"]; !ok {
		t.Error("no isolate button for r.target")
	}
	if _, ok := d.Components["unit/system/a.service/isolate"]; ok {
		t.Error("isolate button for a.service")
	}

	// The missing unit appears with a daemon-reload.
	s.addUnit("missing.service", fakeUnit{active: "active", load: "loaded"})
	s.emit(systemdPath, systemdManager+".Reloading", true)
	s.emit(systemdPath, systemdManager+".Reloading", false)
	o.next(at, "p/unit/system/missing.service/active-state", "active", 3*time.Second)
}

func TestIntegrationBusLost(t *testing.T) {
	t.Parallel()
	_, o, s, p := setUp(t)
	mark := o.mark()
	_ = s.daemon.Process.Kill()
	if code := p.exit(4 * time.Second); code != 1 {
		t.Errorf("exit code %d", code)
	}
	o.next(mark, "p/status", "offline", time.Second)
}

// Readiness must not depend on the broker, and the watchdog must be fed while
// the broker is down as well as while the connection is idle.
func TestIntegrationNotify(t *testing.T) {
	t.Parallel()
	path := filepath.Join(must(os.MkdirTemp("", "smnotify")), "socket")
	t.Cleanup(func() { _ = os.RemoveAll(filepath.Dir(path)) })
	conn, err := net.ListenUnixgram("unixgram", &net.UnixAddr{Name: path, Net: "unixgram"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	expect := func(want string, timeout time.Duration) {
		t.Helper()
		_ = conn.SetReadDeadline(time.Now().Add(timeout))
		for buf := make([]byte, 256); ; {
			n, err := conn.Read(buf)
			if err != nil {
				t.Fatalf("waiting for %s: %v", want, err)
			}
			if string(buf[:n]) == want {
				return
			}
		}
	}

	b := newBroker(t, anonymous, nil)
	s := newServices(t)
	p := startEnv(t, s, b.port, []string{"NOTIFY_SOCKET=" + path}, plain()...)
	expect("READY=1", 3*time.Second)
	expect("WATCHDOG=1", watchdogInterval+2*time.Second)
	b.docker("start")
	eventually(t, 30*time.Second, "connection", func() bool {
		return strings.Contains(p.log.String(), "connected to the broker")
	})
	for range 2 {
		expect("WATCHDOG=1", watchdogInterval+2*time.Second)
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	expect("STOPPING=1", time.Second)
}

// The broker is only known to Avahi. The second name is unknown to it and has
// to fall back to the normal lookup.
func TestIntegrationMDNS(t *testing.T) {
	t.Parallel()
	b := newBroker(t, anonymous, nil)
	b.docker("start")
	s := newServices(t)
	if err := s.conn.ExportMethodTable(map[string]any{
		"ResolveHostName": func(_, _ int32, name string, protocol int32, _ uint32) (int32, int32, string, int32, string, uint32, *dbus.Error) {
			if name != "broker.local" || protocol != avahiIPv4 {
				return 0, 0, "", 0, "", 0, dbus.NewError("org.freedesktop.Avahi.TimeoutError", nil)
			}
			return 1, 0, name, 0, "127.0.0.1", 0, nil
		},
	}, "/", avahiServer); err != nil {
		t.Fatal(err)
	}
	if _, err := s.conn.RequestName(avahiName, dbus.NameFlagDoNotQueue); err != nil {
		t.Fatal(err)
	}
	known := start(t, s, b.port, plain("--mqtt-host", "broker.local")...)
	unknown := start(t, s, b.port, plain("--mqtt-host", "unknown.local")...)
	eventually(t, 10*time.Second, "connection", func() bool {
		return strings.Contains(known.log.String(), "connected to the broker")
	})
	eventually(t, 15*time.Second, "fallback", func() bool {
		return strings.Contains(unknown.log.String(), "lookup unknown.local")
	})
}

func TestIntegrationTLS(t *testing.T) {
	t.Parallel()
	cert, key := selfSigned()
	b := newBroker(t, "listener 1883\nallow_anonymous true\ncertfile /mosquitto/config/cert\nkeyfile /mosquitto/config/key\n",
		map[string][]byte{"cert": cert, "key": key})
	b.docker("start")
	s := newServices(t)

	untrusted := start(t, s, b.port)
	eventually(t, 10*time.Second, "certificate error", func() bool {
		return strings.Contains(untrusted.log.String(), "certificate")
	})

	dir := t.TempDir()
	ca, otherCA := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "other.pem")
	other, _ := selfSigned()
	for path, data := range map[string][]byte{ca: cert, otherCA: other} {
		if err := os.WriteFile(path, data, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	system := []string{"SSL_CERT_FILE=" + ca}
	for name, p := range map[string]*process{
		"system's CA": startEnv(t, s, b.port, system),
		"CA file":     start(t, s, b.port, "--mqtt-ca-file", ca),
	} {
		eventually(t, 10*time.Second, "TLS connection with the "+name, func() bool {
			return strings.Contains(p.log.String(), "connected to the broker")
		})
	}
	for name, p := range map[string]*process{
		// The CA file replaces the system's CAs, which would accept the broker.
		"other CA":   startEnv(t, s, b.port, system, "--mqtt-ca-file", otherCA),
		"other name": start(t, s, b.port, "--mqtt-ca-file", ca, "--mqtt-host", "127.0.0.1"),
	} {
		eventually(t, 10*time.Second, "certificate error with the "+name, func() bool {
			return strings.Contains(p.log.String(), "certificate")
		})
		if strings.Contains(p.log.String(), "connected to the broker") {
			t.Errorf("connected with the %s", name)
		}
	}
}

func selfSigned() (cert, key []byte) {
	priv := must(ecdsa.GenerateKey(elliptic.P256(), rand.Reader))
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "localhost"}, DNSNames: []string{"localhost"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
	}
	der := must(x509.CreateCertificate(rand.Reader, template, template, priv.Public(), priv))
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: must(x509.MarshalPKCS8PrivateKey(priv))})
}

// --- proxy

// proxy forwards TCP connections. A frozen connection stays open but silent,
// like one whose peer has vanished.
type proxy struct {
	port   int
	mu     sync.Mutex
	frozen []context.CancelFunc
}

func newProxy(t *testing.T, target int) *proxy {
	l := must(net.Listen("tcp", "127.0.0.1:0"))
	p := &proxy{port: l.Addr().(*net.TCPAddr).Port}
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", target))
			if err != nil {
				_ = in.Close()
				continue
			}
			ctx, freeze := context.WithCancel(context.Background())
			p.mu.Lock()
			p.frozen = append(p.frozen, freeze)
			p.mu.Unlock()
			pipe := func(dst, src net.Conn) {
				buf := make([]byte, 4096)
				for {
					n, err := src.Read(buf)
					if ctx.Err() != nil {
						return // keeps both connections open
					}
					if err != nil {
						_ = dst.Close()
						return
					}
					_, _ = dst.Write(buf[:n])
				}
			}
			go pipe(in, out)
			go pipe(out, in)
		}
	}()
	return p
}

func (p *proxy) freeze() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, f := range p.frozen {
		f()
	}
}
