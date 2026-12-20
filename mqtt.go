package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"net"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/eclipse/paho.mqtt.golang/packets"
)

const (
	mqttKeepAlive      = 30 * time.Second
	mqttConnectTimeout = 10 * time.Second
	mqttAckTimeout     = 10 * time.Second
	mqttWriteTimeout   = 10 * time.Second
	mqttOfflineTimeout = time.Second

	// Larger than any message that makes sense here. paho allocates whatever
	// size a packet declares.
	mqttMaxPacket = 1 << 20

	backoffMin = time.Second
	backoffMax = 30 * time.Second
	// A connection that ends sooner does not reset the backoff, or two clients
	// with the same ID would keep evicting each other rapidly.
	backoffReset = 5 * time.Second

	// Home Assistant needs this long to subscribe to the state topics after
	// it has received the discovery message.
	resendDelay = 5 * time.Second

	// How soon to ask again for subscriptions that the broker refused.
	subscribeRetryDelay = time.Minute

	watchdogInterval = 15 * time.Second

	// How long to stay offline for a sleep without seeing a resume. Timers stand
	// still while the machine sleeps.
	sleepLimit = time.Minute
)

var (
	errNotConnected = errors.New("not connected to the broker")
	errForced       = errors.New("reconnect requested")
	errSleeping     = errors.New("the machine is going to sleep")
	errTimeout      = errors.New("no answer from the broker in time")
)

type publishRequest struct {
	topic string
	done  chan error // buffered
}

// mqttLink keeps one connection to the broker and publishes the latest
// discovery message and states on it.
//
// Only the goroutine in run publishes. That keeps states in order and lets it
// prove with its watchdog pings that the link is not stuck.
type mqttLink struct {
	cfg      *config
	commands map[string]command
	// dispatch must not block.
	dispatch func(command)
	// alive is called regularly while the link makes progress.
	alive func()
	// resolveMDNS looks up names that end in .local.
	resolveMDNS func(ctx context.Context, host string) (string, error)
	// open connects to the broker. Tests replace it.
	open func(ctx context.Context) (net.Conn, error)

	mu        sync.Mutex
	discovery string
	states    map[string]string

	changed   chan struct{}
	haOnline  chan struct{}
	reconnect chan struct{}
	requests  chan publishRequest

	// A sleep request is a channel that gets closed once the link is offline.
	sleeps  chan chan struct{}
	offline chan struct{} // the accepted request; only for the goroutine in run
}

func newMQTTLink(cfg *config, dispatch func(command), alive func(), resolveMDNS func(context.Context, string) (string, error)) *mqttLink {
	l := &mqttLink{
		resolveMDNS: resolveMDNS,
		cfg:         cfg,
		commands:    cfg.commandTopics(),
		dispatch:    dispatch,
		alive:       alive,
		discovery:   cfg.discoveryPayload(nil),
		states:      map[string]string{},
		changed:     make(chan struct{}, 1),
		haOnline:    make(chan struct{}, 1),
		reconnect:   make(chan struct{}, 1),
		requests:    make(chan publishRequest),
		sleeps:      make(chan chan struct{}),
	}
	l.open = l.dial
	return l
}

// notify wakes a receiver that coalesces events.
func notify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

func (l *mqttLink) setState(topic, payload string) {
	l.mu.Lock()
	l.states[topic] = payload
	l.mu.Unlock()
	notify(l.changed)
}

func (l *mqttLink) setDiscovery(payload string) {
	l.mu.Lock()
	l.discovery = payload
	l.mu.Unlock()
	notify(l.changed)
}

func (l *mqttLink) snapshot() (string, map[string]string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.discovery, maps.Clone(l.states)
}

// publishNow sets a state and waits until the broker has acknowledged it, ctx
// ends or it turns out that there is no working connection.
func (l *mqttLink) publishNow(ctx context.Context, topic, payload string) (err error) {
	defer func() {
		if err != nil {
			// A connection that is just being set up may not have seen the state.
			notify(l.changed)
		}
	}()
	l.mu.Lock()
	l.states[topic] = payload
	l.mu.Unlock()
	req := publishRequest{topic: topic, done: make(chan error, 1)}
	select {
	case l.requests <- req:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// forceReconnect drops the connection, or cuts a wait for the next attempt short.
func (l *mqttLink) forceReconnect() { notify(l.reconnect) }

// sleep reports the machine as offline and keeps the link down until
// forceReconnect. It returns once that is done, after reportTimeout at the latest.
func (l *mqttLink) sleep(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, reportTimeout)
	defer cancel()
	offline := make(chan struct{})
	select {
	case l.sleeps <- offline:
	case <-ctx.Done():
		return
	}
	select {
	case <-offline:
	case <-ctx.Done():
	}
}

func (l *mqttLink) acceptSleep(offline chan struct{}) error {
	// A reconnect requested before the sleep must not end it.
	select {
	case <-l.reconnect:
	default:
	}
	l.offline = offline
	return errSleeping
}

// stayOffline completes an accepted sleep request and waits for the resume.
func (l *mqttLink) stayOffline(ctx context.Context, watchdog <-chan time.Time) {
	for {
		slog.Info("offline while the machine sleeps")
		close(l.offline)
		switch err := l.wait(ctx, watchdog, nil, nil, sleepLimit); {
		case errors.Is(err, errSleeping):
			continue
		case errors.Is(err, errTimeout):
			slog.Warn("the machine did not sleep or its resume was missed, reconnecting")
		}
		return
	}
}

func (l *mqttLink) run(ctx context.Context) {
	watchdog := time.NewTicker(watchdogInterval)
	defer watchdog.Stop()
	l.alive()

	attempt := 0
	for {
		online, err := l.session(ctx, watchdog.C)
		if ctx.Err() != nil {
			return
		}
		if errors.Is(err, errForced) {
			slog.Info("reconnecting to the broker", "reason", err)
			attempt = 0
			continue
		}
		if errors.Is(err, errSleeping) {
			l.stayOffline(ctx, watchdog.C)
			attempt = 0
			continue
		}
		if online > backoffReset {
			attempt = 0
		}
		delay := backoff(attempt)
		attempt++
		level := slog.LevelWarn
		if errors.Is(err, packets.ErrorRefusedBadUsernameOrPassword) || errors.Is(err, packets.ErrorRefusedNotAuthorised) {
			level = slog.LevelError
		}
		slog.Log(ctx, level, "no connection to the broker", "broker", l.cfg.address(),
			"error", err, "retry_in", delay.Round(time.Millisecond))

		switch err := l.wait(ctx, watchdog.C, nil, nil, delay); {
		case errors.Is(err, errForced):
			attempt = 0
		case errors.Is(err, errSleeping):
			l.stayOffline(ctx, watchdog.C)
			attempt = 0
		}
	}
}

// backoff returns a random delay so that many clients do not return to a
// restarted broker at the same moment.
func backoff(attempt int) time.Duration {
	limit := backoffMax
	if attempt < 5 {
		limit = min(backoffMin<<(attempt+1), backoffMax)
	}
	return limit/2 + rand.N(limit/2+1)
}

// wait blocks until done is closed (nil result), the timeout passes, ctx ends,
// the connection is lost, or a reconnect or a sleep is requested. It keeps the watchdog alive
// and refuses publish requests, so it is for phases in which the link is not
// online.
func (l *mqttLink) wait(ctx context.Context, watchdog <-chan time.Time, lost <-chan error, done <-chan struct{}, timeout time.Duration) error {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case <-done:
			return nil
		case <-timer.C:
			return errTimeout
		case <-ctx.Done():
			return ctx.Err()
		case err := <-lost:
			return err
		case <-l.reconnect:
			return errForced
		case offline := <-l.sleeps:
			return l.acceptSleep(offline)
		case <-watchdog:
			l.alive()
		case req := <-l.requests:
			req.done <- errNotConnected
		}
	}
}

// mqttConn is a single connection. A paho client must not be reused after it
// has disconnected.
type mqttConn struct {
	client    paho.Client
	connected paho.Token
	lost      chan error

	// A second Disconnect can leave a paho goroutine behind.
	disconnect sync.Once

	cancelDial context.CancelFunc
	mu         sync.Mutex
	conn       net.Conn
	aborted    bool
}

// abort closes the connection without an MQTT DISCONNECT, if it is still open,
// and releases the client. It also works while the connection is being set up.
func (c *mqttConn) abort() {
	c.cancelDial()
	c.mu.Lock()
	c.aborted = true
	if c.conn != nil {
		_ = c.conn.Close()
	}
	c.mu.Unlock()
	go func() {
		<-c.connected.Done()
		// paho does not notice that the connection was closed on this side, so
		// without this its goroutines would stay around.
		c.disconnect.Do(func() { c.client.Disconnect(0) })
	}()
}

// deadlineConn limits every write. paho's own write timeout covers only PUBLISH,
// so that a dead peer could block the keepalive ping.
type deadlineConn struct{ net.Conn }

// SetWriteDeadline does nothing, because paho would clear the deadline of a ping
// that is being written at the same time.
func (c deadlineConn) SetWriteDeadline(time.Time) error { return nil }

func (c deadlineConn) Write(b []byte) (int, error) {
	if err := c.Conn.SetWriteDeadline(time.Now().Add(mqttWriteTimeout)); err != nil {
		return 0, err
	}
	return c.Conn.Write(b)
}

func (c *mqttConn) adopt(conn net.Conn) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.aborted {
		_ = conn.Close()
		return net.ErrClosed
	}
	c.conn = conn
	return nil
}

func (l *mqttLink) newConn(ctx context.Context) *mqttConn {
	dialCtx, cancel := context.WithTimeout(ctx, mqttConnectTimeout)
	c := &mqttConn{lost: make(chan error, 1), cancelDial: cancel}

	opts := paho.NewClientOptions()
	// The real address is dialled below. This one only has to parse.
	opts.AddBroker("tcp://broker:1883")
	opts.SetCustomOpenConnectionFn(func(*url.URL, paho.ClientOptions) (net.Conn, error) {
		conn, err := l.open(dialCtx)
		if err != nil {
			return nil, err
		}
		return deadlineConn{conn}, c.adopt(conn)
	})
	opts.SetClientID(l.cfg.clientID())
	// Without an explicit version paho retries refused logins as MQTT 3.1.
	opts.SetProtocolVersion(4)
	opts.SetCleanSession(true)
	opts.SetAutoReconnect(false)
	opts.SetConnectRetry(false)
	opts.SetConnectTimeout(mqttConnectTimeout)
	opts.SetKeepAlive(mqttKeepAlive)
	opts.SetPingTimeout(mqttConnectTimeout)
	// Also limits how long Publish waits for the previous write.
	opts.SetWriteTimeout(mqttWriteTimeout)
	opts.SetMaxIncomingPacketSize(mqttMaxPacket)
	opts.SetWill(l.cfg.statusTopic(), "offline", 1, true)
	if l.cfg.username != "" {
		opts.SetUsername(l.cfg.username)
	}
	if l.cfg.hasPassword {
		opts.SetPassword(l.cfg.password)
	}
	opts.SetDefaultPublishHandler(func(_ paho.Client, m paho.Message) { l.receive(m) })
	opts.SetConnectionLostHandler(func(_ paho.Client, err error) { c.lost <- err })
	c.client = paho.NewClient(opts)
	return c
}

func (l *mqttLink) dial(ctx context.Context) (net.Conn, error) {
	address := l.cfg.address()
	if isMDNSName(l.cfg.host) {
		if ip, err := l.resolveMDNS(ctx, l.cfg.host); err == nil {
			address = net.JoinHostPort(ip, strconv.Itoa(l.cfg.port))
		} else {
			// The name may still be in DNS or /etc/hosts.
			slog.Debug("no answer from Avahi", "name", l.cfg.host, "error", err)
		}
	}
	if !l.cfg.tls {
		return new(net.Dialer).DialContext(ctx, "tcp", address)
	}
	d := tls.Dialer{Config: &tls.Config{ServerName: l.cfg.host, RootCAs: l.cfg.rootCAs, MinVersion: tls.VersionTLS12}}
	return d.DialContext(ctx, "tcp", address)
}

func (l *mqttLink) receive(m paho.Message) {
	// A stored message is not a command given now. In particular, a retained
	// poweroff must not fire on every connect.
	if m.Retained() {
		slog.Debug("ignoring retained message", "topic", m.Topic())
		return
	}
	if m.Topic() == l.cfg.haStatusTopic {
		if string(m.Payload()) == "online" {
			notify(l.haOnline)
		}
		return
	}
	if cmd, ok := l.commands[m.Topic()]; ok {
		l.dispatch(cmd)
	}
}

// session runs one connection until it ends and reports how long it was online.
func (l *mqttLink) session(ctx context.Context, watchdog <-chan time.Time) (online time.Duration, err error) {
	c := l.newConn(ctx)
	c.connected = c.client.Connect()
	defer c.abort()
	defer func() {
		if (ctx.Err() != nil || errors.Is(err, errSleeping)) && c.client.IsConnectionOpen() {
			l.goodbye(c)
		}
	}()

	await := func(what string, token paho.Token) error {
		err := l.wait(ctx, watchdog, c.lost, token.Done(), mqttAckTimeout)
		if err == nil {
			err = token.Error()
		}
		if err != nil {
			return fmt.Errorf("%s: %w", what, err)
		}
		return nil
	}

	// paho enforces mqttConnectTimeout itself; this wait only has to outlast it.
	err = l.wait(ctx, watchdog, nil, c.connected.Done(), 2*mqttConnectTimeout)
	if err == nil {
		err = c.connected.Error()
	}
	if err != nil {
		return 0, err
	}

	// A refusal does not end the session: the broker may deliberately allow
	// only some of the commands.
	refused := append(slices.Collect(maps.Keys(l.commands)), l.cfg.haStatusTopic)
	subscribe := func() *paho.SubscribeToken {
		filters := map[string]byte{}
		for _, topic := range refused {
			filters[topic] = 1
		}
		return c.client.SubscribeMultiple(filters, nil).(*paho.SubscribeToken)
	}
	subscribed := func(token *paho.SubscribeToken) {
		refused = nil
		// paho does not treat a refused subscription as an error.
		for topic, code := range token.Result() {
			if code == 0x80 {
				slog.Error("the broker refused a subscription", "topic", topic, "retry_in", subscribeRetryDelay)
				refused = append(refused, topic)
			}
		}
	}
	subscription := subscribe()
	if err := await("subscribe", subscription); err != nil {
		return 0, err
	}
	subscribed(subscription)
	sent := map[string]string{}
	publish := func(topic, payload string, retain bool) paho.Token {
		slog.Debug("publishing", "topic", topic, "payload", payload)
		return c.client.Publish(topic, 1, retain, payload)
	}
	discovery, states := l.snapshot()
	if err := await("publish discovery", publish(l.cfg.discoveryTopic(), discovery, false)); err != nil {
		return 0, err
	}
	for _, topic := range slices.Sorted(maps.Keys(states)) {
		if err := await("publish state", publish(topic, states[topic], false)); err != nil {
			return 0, err
		}
		sent[topic] = states[topic]
	}
	if err := await("publish status", publish(l.cfg.statusTopic(), "online", true)); err != nil {
		return 0, err
	}
	slog.Info("connected to the broker", "broker", l.cfg.address())

	// From here on, waiting for an acknowledgement must not hold up the loop.
	// A missing one ends the session, and the next one sends everything again.
	unacknowledged := make(chan error, 1)
	watch := func(what string, token paho.Token) <-chan error {
		done := make(chan error, 1)
		go func() {
			err := errTimeout
			if token.WaitTimeout(mqttAckTimeout) {
				err = token.Error()
			}
			done <- err
			if err != nil {
				select {
				case unacknowledged <- fmt.Errorf("%s: %w", what, err):
				default:
				}
			}
		}()
		return done
	}
	send := func(topic, payload string) <-chan error {
		return watch("publish", publish(topic, payload, false))
	}

	since := time.Now()
	resend := time.NewTimer(resendDelay)
	defer resend.Stop()
	resubscribe := time.NewTicker(subscribeRetryDelay)
	defer resubscribe.Stop()
	var resubscribed <-chan error
	for {
		select {
		case <-ctx.Done():
			return time.Since(since), ctx.Err()
		case err := <-c.lost:
			return time.Since(since), err
		case err := <-unacknowledged:
			return time.Since(since), err
		case <-l.reconnect:
			return time.Since(since), errForced
		case offline := <-l.sleeps:
			return time.Since(since), l.acceptSleep(offline)
		case <-watchdog:
			l.alive()
		case <-l.changed:
			d, states := l.snapshot()
			if d != discovery {
				discovery = d
				send(l.cfg.discoveryTopic(), discovery)
				resend.Reset(resendDelay)
			}
			for topic, payload := range states {
				if old, ok := sent[topic]; !ok || old != payload {
					send(topic, payload)
					sent[topic] = payload
				}
			}
		case <-l.haOnline:
			slog.Info("Home Assistant has started, publishing discovery")
			discovery, _ = l.snapshot()
			send(l.cfg.discoveryTopic(), discovery)
			resend.Reset(resendDelay)
		case <-resend.C:
			_, sent = l.snapshot()
			for topic, payload := range sent {
				send(topic, payload)
			}
		case <-resubscribe.C:
			if len(refused) > 0 {
				subscription = subscribe()
				resubscribed = watch("subscribe", subscription)
			}
		case err := <-resubscribed:
			resubscribed = nil
			if err == nil {
				subscribed(subscription)
			}
		case req := <-l.requests:
			_, states := l.snapshot()
			sent[req.topic] = states[req.topic]
			done := send(req.topic, states[req.topic])
			go func() { req.done <- <-done }()
		}
	}
}

// goodbye replaces the last will, which the broker drops on a clean disconnect.
func (l *mqttLink) goodbye(c *mqttConn) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.client.Publish(l.cfg.statusTopic(), 1, true, "offline").WaitTimeout(mqttOfflineTimeout)
		c.disconnect.Do(func() { c.client.Disconnect(250) })
	}()
	select {
	case <-done:
	case <-time.After(2 * mqttOfflineTimeout):
	}
}
