package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/eclipse/paho.mqtt.golang/packets"
)

// fakeBroker misbehaves in ways that a real broker cannot be told to. It works
// over net.Pipe, so that tests can run on synctest's clock.
type fakeBroker struct {
	start time.Time

	mu          sync.Mutex
	log         []string      // each entry starts with the time since start
	refusals    int           // how many more times to refuse p/poweroff
	ackDelay    time.Duration // of publishes
	withholdAck bool          // of publishes
	deaf        bool          // stops reading

	withholdSuback bool
}

func (b *fakeBroker) add(format string, args ...any) {
	b.log = append(b.log, fmt.Sprintf("%v ", time.Since(b.start))+fmt.Sprintf(format, args...))
}

func (b *fakeBroker) set(f func()) {
	b.mu.Lock()
	defer b.mu.Unlock()
	f()
}

// entries returns the log entries that contain text.
func (b *fakeBroker) entries(text string) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(b.log), func(s string) bool { return !strings.Contains(s, text) })
}

func (b *fakeBroker) open(context.Context) (net.Conn, error) {
	client, server := net.Pipe()
	closed := make(chan struct{})
	go b.serve(server, closed)
	return closeNotifier{client, sync.OnceFunc(func() { close(closed) })}, nil
}

type closeNotifier struct {
	net.Conn
	closed func()
}

func (c closeNotifier) Close() error {
	c.closed()
	return c.Conn.Close()
}

func (b *fakeBroker) serve(conn net.Conn, closed <-chan struct{}) {
	defer func() { _ = conn.Close() }()
	for {
		var deaf bool
		b.set(func() { deaf = b.deaf })
		if deaf {
			<-closed
			return
		}
		p, err := packets.ReadPacket(conn)
		if err != nil {
			return
		}
		if reply := b.reply(p); reply != nil && reply.Write(conn) != nil {
			return
		}
	}
}

func (b *fakeBroker) reply(p packets.ControlPacket) packets.ControlPacket {
	switch p := p.(type) {
	case *packets.ConnectPacket:
		b.set(func() { b.add("connect") })
		return packets.NewControlPacket(packets.Connack)
	case *packets.SubscribePacket:
		ack := packets.NewControlPacket(packets.Suback).(*packets.SubackPacket)
		ack.MessageID = p.MessageID
		var withhold bool
		b.set(func() {
			withhold = b.withholdSuback
			b.add("subscribe %s", strings.Join(slices.Sorted(slices.Values(p.Topics)), " "))
			for _, topic := range p.Topics {
				code := byte(1)
				if topic == "p/poweroff" && b.refusals > 0 {
					b.refusals--
					code = 0x80
				}
				ack.ReturnCodes = append(ack.ReturnCodes, code)
			}
		})
		if withhold {
			return nil
		}
		return ack
	case *packets.PublishPacket:
		var withhold bool
		var delay time.Duration
		b.set(func() {
			withhold, delay = b.withholdAck, b.ackDelay
			b.add("publish %s %s", p.TopicName, p.Payload)
		})
		if withhold {
			return nil
		}
		time.Sleep(delay)
		ack := packets.NewControlPacket(packets.Puback).(*packets.PubackPacket)
		ack.MessageID = p.MessageID
		return ack
	case *packets.DisconnectPacket:
		b.set(func() { b.add("disconnect") })
	case *packets.PingreqPacket:
		return packets.NewControlPacket(packets.Pingresp)
	}
	return nil
}

// withBroker runs test against a link that is connected to a fake broker.
func withBroker(t *testing.T, b *fakeBroker, test func(*testing.T, *mqttLink)) {
	synctest.Test(t, func(t *testing.T) {
		cfg, err := parseConfig([]string{"--mqtt-host", "broker", "--mqtt-disable-tls", "--mqtt-topic-prefix", "p"}, "host", io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		b.start = time.Now()
		l := newMQTTLink(cfg, func(command) {}, func() {}, nil)
		l.open = b.open
		// Not through setState, which would also announce a change.
		l.states["p/state"] = "false"
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); l.run(ctx) }()
		defer func() {
			cancel()
			<-done
			// synctest fails the test if any goroutine is still there after this.
			time.Sleep(time.Minute)
		}()
		test(t, l)
	})
}

func TestRefusedSubscriptionIsRetried(t *testing.T) {
	b := &fakeBroker{refusals: 2}
	withBroker(t, b, func(t *testing.T, _ *mqttLink) {
		time.Sleep(10 * time.Minute)
		want := []string{
			"0s subscribe homeassistant/status p/lock-all-sessions p/poweroff p/reboot p/suspend",
			"1m0s subscribe p/poweroff",
			"2m0s subscribe p/poweroff",
		}
		if got := b.entries("subscribe"); !slices.Equal(got, want) {
			t.Errorf("got %q, want %q", got, want)
		}
		if got := b.entries("connect"); len(got) != 1 {
			t.Errorf("connections: %q", got)
		}
	})
}

// A shutdown must be reported even while a subscription is being retried.
func TestShutdownWhileResubscribing(t *testing.T) {
	b := &fakeBroker{refusals: 1}
	withBroker(t, b, func(t *testing.T, l *mqttLink) {
		time.Sleep(30 * time.Second)
		b.set(func() { b.withholdSuback = true })
		time.Sleep(31 * time.Second)
		if err := l.publishNow(t.Context(), "p/state", "true"); err != nil {
			t.Error(err)
		}
		if got := b.entries("p/state true"); !slices.Equal(got, []string{"1m1s publish p/state true"}) {
			t.Errorf("log: %q", b.entries(""))
		}
		// The missing answer ends the session.
		time.Sleep(mqttAckTimeout)
		b.set(func() { b.withholdSuback = false })
		time.Sleep(time.Minute)
		if got := b.entries("status online"); len(got) != 2 {
			t.Errorf("online: %q", got)
		}
	})
}

func TestUnacknowledgedStateIsSentAgain(t *testing.T) {
	b := &fakeBroker{}
	withBroker(t, b, func(t *testing.T, l *mqttLink) {
		time.Sleep(time.Minute)
		b.set(func() { b.withholdAck = true })
		l.setState("p/state", "new")
		time.Sleep(5 * time.Second)
		b.set(func() { b.withholdAck = false })
		// The timeout, then a backoff of at most 2 s.
		time.Sleep(mqttAckTimeout)
		if got := b.entries("connect"); len(got) != 2 {
			t.Errorf("connections: %q", got)
		}
		if got := b.entries("publish p/state new"); len(got) < 2 {
			t.Errorf("publishes: %q", got)
		}
	})
}

func TestDeafPeerIsDetected(t *testing.T) {
	b := &fakeBroker{}
	withBroker(t, b, func(t *testing.T, _ *mqttLink) {
		time.Sleep(time.Minute)
		b.set(func() { b.deaf = true })
		time.Sleep(2*mqttKeepAlive + mqttWriteTimeout + mqttConnectTimeout)
		b.set(func() { b.deaf = false })
		time.Sleep(mqttConnectTimeout + backoffMax)
		if got := b.entries("status online"); len(got) != 2 {
			t.Errorf("online: %q", got)
		}
	})
}

// A shutdown can be announced after a new session has read the states and
// before it is online.
func TestShutdownWhileConnecting(t *testing.T) {
	b := &fakeBroker{ackDelay: time.Second}
	withBroker(t, b, func(t *testing.T, l *mqttLink) {
		time.Sleep(1500 * time.Millisecond)
		if err := l.publishNow(t.Context(), "p/state", "true"); !errors.Is(err, errNotConnected) {
			t.Fatalf("error %v", err)
		}
		time.Sleep(2 * time.Second)
		// Discovery, state and status take a second each.
		if got := b.entries("p/state"); !slices.Equal(got, []string{"1s publish p/state false", "3s publish p/state true"}) {
			t.Errorf("log: %q", b.entries(""))
		}
	})
}

func TestSleep(t *testing.T) {
	b := &fakeBroker{}
	withBroker(t, b, func(t *testing.T, l *mqttLink) {
		time.Sleep(10 * time.Second)
		l.sleep(t.Context())
		if got := b.entries("10s "); !slices.Equal(got, []string{"10s publish p/status offline", "10s disconnect"}) {
			t.Fatalf("not offline when sleep returned: %q", got)
		}
		l.setState("p/state", "new")
		if err := l.publishNow(t.Context(), "p/state", "newer"); !errors.Is(err, errNotConnected) {
			t.Errorf("error %v", err)
		}
		time.Sleep(30 * time.Second)
		l.forceReconnect()
		synctest.Wait()
		if got := b.entries(" connect"); !slices.Equal(got, []string{"0s connect", "40s connect"}) {
			t.Errorf("connections: %q", got)
		}
		if got := b.entries("40s "); len(got) != 5 || !strings.HasSuffix(got[len(got)-2], "p/state newer") || !strings.HasSuffix(got[len(got)-1], "online") {
			t.Errorf("after the resume: %q", got)
		}
	})
}

// Without a limit, a missed resume would leave the machine offline for good.
func TestSleepWithoutResume(t *testing.T) {
	b := &fakeBroker{}
	withBroker(t, b, func(t *testing.T, l *mqttLink) {
		time.Sleep(10 * time.Second)
		l.sleep(t.Context())
		time.Sleep(30 * time.Second)
		l.sleep(t.Context()) // starts the wait again
		time.Sleep(sleepLimit + time.Second)
		want := []string{"0s publish p/status online", "10s publish p/status offline", "1m40s publish p/status online"}
		if got := b.entries("publish p/status"); !slices.Equal(got, want) {
			t.Errorf("got %q, want %q", got, want)
		}
	})
}

func TestSleepWhileConnecting(t *testing.T) {
	b := &fakeBroker{ackDelay: time.Second}
	withBroker(t, b, func(t *testing.T, l *mqttLink) {
		// The status "online" has been sent, but not acknowledged.
		time.Sleep(2500 * time.Millisecond)
		l.sleep(t.Context())
		time.Sleep(30 * time.Second)
		if got := b.entries("publish p/status"); len(got) != 2 || !strings.HasSuffix(got[1], "offline") {
			t.Errorf("log: %q", b.entries(""))
		}
	})
}

func TestSleepDuringBackoff(t *testing.T) {
	b := &fakeBroker{}
	withBroker(t, b, func(t *testing.T, l *mqttLink) {
		synctest.Wait()
		var dials atomic.Int32
		l.open = func(context.Context) (net.Conn, error) { dials.Add(1); return nil, errors.New("no network") }
		l.forceReconnect()
		time.Sleep(time.Minute)
		start, before := time.Now(), dials.Load()
		l.sleep(t.Context())
		if d := time.Since(start); d != 0 {
			t.Errorf("sleep took %v", d)
		}
		time.Sleep(sleepLimit - time.Second)
		if n := dials.Load() - before; n != 0 {
			t.Errorf("%d attempts to connect during the sleep", n)
		}
	})
}

func TestUnresponsiveBrokerDoesNotHoldUpSleep(t *testing.T) {
	b := &fakeBroker{}
	withBroker(t, b, func(t *testing.T, l *mqttLink) {
		time.Sleep(10 * time.Second)
		b.set(func() { b.withholdAck = true })
		start := time.Now()
		l.sleep(t.Context())
		if d := time.Since(start); d > reportTimeout {
			t.Errorf("sleep took %v", d)
		}
	})
}

func TestOldReconnectRequestDoesNotEndSleep(t *testing.T) {
	l := newMQTTLink(mustConfig(t), nil, nil, nil)
	l.forceReconnect()
	if err := l.acceptSleep(nil); !errors.Is(err, errSleeping) || len(l.reconnect) != 0 {
		t.Errorf("error %v, %d requests left", err, len(l.reconnect))
	}
}

func TestStuckLinkDoesNotHoldUpSleep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		newMQTTLink(mustConfig(t), nil, nil, nil).sleep(t.Context()) // nothing runs the link
		if d := time.Since(start); d != reportTimeout {
			t.Errorf("sleep took %v", d)
		}
	})
}
