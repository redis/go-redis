package redis_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/auth"
	"github.com/redis/go-redis/v9/maintnotifications"
)

type testStreamingProvider struct {
	mu          sync.Mutex
	credentials auth.Credentials
	listeners   []auth.CredentialsListener
}

func newTestStreamingProvider(username, password string) *testStreamingProvider {
	return &testStreamingProvider{
		credentials: auth.NewBasicCredentials(username, password),
	}
}

func (p *testStreamingProvider) Subscribe(listener auth.CredentialsListener) (auth.Credentials, auth.UnsubscribeFunc, error) {
	p.mu.Lock()
	p.listeners = append(p.listeners, listener)
	creds := p.credentials
	p.mu.Unlock()

	unsub := func() error {
		p.mu.Lock()
		defer p.mu.Unlock()
		for i, l := range p.listeners {
			if l == listener {
				p.listeners = append(p.listeners[:i], p.listeners[i+1:]...)
				break
			}
		}
		return nil
	}
	return creds, unsub, nil
}

func (p *testStreamingProvider) Update(username, password string) {
	p.mu.Lock()
	newCreds := auth.NewBasicCredentials(username, password)
	p.credentials = newCreds
	listeners := append([]auth.CredentialsListener(nil), p.listeners...)
	p.mu.Unlock()

	for _, l := range listeners {
		l.OnNext(newCreds)
	}
}

// The mock tracks credentials on the subscribed socket independently of any
// ordinary connections that authenticate through the same provider.
type mockPubSubSocket struct {
	net.Conn
	protocol           int
	username, password string
	channels           map[string]string // channel to message or smessage
}

func (c *mockPubSubSocket) frame() string {
	if c.protocol == 3 {
		return ">3"
	}
	return "*3"
}

func (c *mockPubSubSocket) publish(channel, payload string) error {
	kind := c.channels[channel]
	_, err := fmt.Fprintf(c, "%s\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",
		c.frame(), len(kind), kind, len(channel), channel, len(payload), payload)
	return err
}

type mockRESP3Server struct {
	beforeReply func(net.Conn, []string)
	ln          net.Listener
	mu          sync.Mutex
	conns       []*mockPubSubSocket
	commands    [][]string
	authErr     error
	helloErr    error
	changed     chan struct{}
}

func newMockRESP3Server(t *testing.T) *mockRESP3Server {
	t.Helper()
	return startMockRESP3Server(t, nil)
}

func startMockRESP3Server(t *testing.T, beforeReply func(net.Conn, []string)) *mockRESP3Server {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	s := &mockRESP3Server{
		beforeReply: beforeReply,
		ln:          ln,
		changed:     make(chan struct{}, 1),
	}
	go s.acceptLoop()
	return s
}

func (s *mockRESP3Server) Close() {
	_ = s.ln.Close()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		_ = c.Close()
	}
}

func (s *mockRESP3Server) acceptLoop() {
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		socket := &mockPubSubSocket{Conn: c, protocol: 2, channels: make(map[string]string)}
		s.conns = append(s.conns, socket)
		s.mu.Unlock()
		go s.handleConn(socket)
	}
}

func (s *mockRESP3Server) handleConn(c *mockPubSubSocket) {
	defer func() {
		s.mu.Lock()
		c.channels = nil
		s.mu.Unlock()
		_ = c.Close()
	}()
	rd := bufio.NewReader(c)

	for {
		line, err := rd.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimRight(line, "\r\n")
		if !strings.HasPrefix(line, "*") {
			continue
		}
		n, err := strconv.Atoi(strings.TrimPrefix(line, "*"))
		if err != nil || n <= 0 {
			continue
		}

		args := make([]string, n)
		for i := 0; i < n; i++ {
			lenLine, err := rd.ReadString('\n')
			if err != nil {
				return
			}
			argLen, _ := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(lenLine, "$")))
			argBuf := make([]byte, argLen+2)
			if _, err := io.ReadFull(rd, argBuf); err != nil {
				return
			}
			args[i] = string(argBuf[:argLen])
		}

		if s.beforeReply != nil {
			s.beforeReply(c.Conn, args)
		}
		s.reply(c, args)
	}
}

func (s *mockRESP3Server) reply(c *mockPubSubSocket, args []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.commands = append(s.commands, args)
	select {
	case s.changed <- struct{}{}:
	default:
	}
	switch strings.ToUpper(args[0]) {
	case "HELLO":
		if s.helloErr != nil {
			_, _ = fmt.Fprintf(c, "-ERR %s\r\n", s.helloErr)
			return
		}
		c.protocol, _ = strconv.Atoi(args[1])
		if len(args) >= 5 && strings.EqualFold(args[2], "auth") {
			c.username, c.password = args[3], args[4]
		}
		header := "*4"
		if c.protocol == 3 {
			header = "%2"
		}
		_, _ = fmt.Fprintf(c, "%s\r\n+server\r\n+redis\r\n+proto\r\n:%d\r\n", header, c.protocol)
	case "SUBSCRIBE", "SSUBSCRIBE":
		kind := strings.ToLower(args[0])
		for _, channel := range args[1:] {
			if kind == "ssubscribe" {
				c.channels[channel] = "smessage"
			} else {
				c.channels[channel] = "message"
			}
			_, _ = fmt.Fprintf(c, "%s\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n:%d\r\n",
				c.frame(), len(kind), kind, len(channel), channel, len(c.channels))
		}
	case "AUTH":
		if s.authErr != nil {
			_, _ = fmt.Fprintf(c, "-WRONGPASS %s\r\n", s.authErr)
			return
		}
		if len(args) == 3 {
			c.username, c.password = args[1], args[2]
		}
		_, _ = io.WriteString(c, "+OK\r\n")
	case "PING":
		_, _ = io.WriteString(c, "+PONG\r\n")
	default:
		_, _ = io.WriteString(c, "+OK\r\n")
	}
}

func (s *mockRESP3Server) Publish(channel, payload string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		if c.channels[channel] != "" {
			_ = c.publish(channel, payload)
		}
	}
}

func (s *mockRESP3Server) HasCommand(name string, matchArg string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, cmd := range s.commands {
		if strings.EqualFold(cmd[0], name) {
			if matchArg == "" {
				return true
			}
			for _, arg := range cmd[1:] {
				if strings.Contains(arg, matchArg) {
					return true
				}
			}
		}
	}
	return false
}

func TestPubSubRESP3StreamingCredsActiveReader(t *testing.T) {
	srv := newMockRESP3Server(t)
	defer srv.Close()

	provider := newTestStreamingProvider("init_user", "init_pass")
	client := redis.NewClient(&redis.Options{
		Addr:                         srv.ln.Addr().String(),
		Protocol:                     3,
		StreamingCredentialsProvider: provider,
		PoolSize:                     1,
		ReadTimeout:                  3 * time.Second,
		WriteTimeout:                 3 * time.Second,
		DisableIdentity:              true,
		MaintNotificationsConfig: &maintnotifications.Config{
			Mode: maintnotifications.ModeDisabled,
		},
	})
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ps := client.Subscribe(ctx, "alerts")
	defer ps.Close()

	// Wait for subscription confirmation
	msg, err := ps.Receive(ctx)
	if err != nil {
		t.Fatalf("ps.Receive subscribe confirmation failed: %v", err)
	}
	sub, ok := msg.(*redis.Subscription)
	if !ok || sub.Kind != "subscribe" || sub.Channel != "alerts" {
		t.Fatalf("unexpected subscription confirmation: %v", msg)
	}

	// Active reader goroutine waiting on messages
	msgCh := make(chan *redis.Message, 1)
	errCh := make(chan error, 1)
	go func() {
		m, e := ps.ReceiveMessage(context.Background())
		if e != nil {
			errCh <- e
			return
		}
		msgCh <- m
	}()

	// Allow reader goroutine to block in ReceiveTimeout
	time.Sleep(100 * time.Millisecond)

	// Trigger streaming credentials rotation while reader is actively waiting
	provider.Update("rotated_user", "rotated_pass")

	// Wait for AUTH rotated_user command to be processed
	deadline := time.Now().Add(2 * time.Second)
	for !srv.HasCommand("AUTH", "rotated_user") && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if !srv.HasCommand("AUTH", "rotated_user") {
		t.Fatal("expected server to receive AUTH rotated_user command")
	}

	// Server publishes a message to the active subscription
	srv.Publish("alerts", "critical_alert_payload")

	// Active reader should receive message despite in-place re-auth
	select {
	case m := <-msgCh:
		if m.Channel != "alerts" || m.Payload != "critical_alert_payload" {
			t.Fatalf("unexpected message: %v", m)
		}
	case e := <-errCh:
		t.Fatalf("reader failed with error: %v", e)
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for active reader to receive message after re-auth")
	}
}

func TestPubSubRESP3StreamingCredsIdleReader(t *testing.T) {
	srv := newMockRESP3Server(t)
	defer srv.Close()

	provider := newTestStreamingProvider("init_user", "init_pass")
	client := redis.NewClient(&redis.Options{
		Addr:                         srv.ln.Addr().String(),
		Protocol:                     3,
		StreamingCredentialsProvider: provider,
		PoolSize:                     1,
		ReadTimeout:                  3 * time.Second,
		WriteTimeout:                 3 * time.Second,
		DisableIdentity:              true,
		MaintNotificationsConfig: &maintnotifications.Config{
			Mode: maintnotifications.ModeDisabled,
		},
	})
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ps := client.Subscribe(ctx, "idle_channel")
	defer ps.Close()

	// Wait for subscription confirmation
	msg, err := ps.Receive(ctx)
	if err != nil {
		t.Fatalf("ps.Receive failed: %v", err)
	}
	if sub, ok := msg.(*redis.Subscription); !ok || sub.Kind != "subscribe" {
		t.Fatalf("expected subscribe confirmation, got %v", msg)
	}

	// Trigger credential rotation when reader is idle (no goroutine inside Receive)
	provider.Update("idle_user", "idle_pass")

	// Verify AUTH was issued inline
	deadline := time.Now().Add(2 * time.Second)
	for !srv.HasCommand("AUTH", "idle_user") && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if !srv.HasCommand("AUTH", "idle_user") {
		t.Fatal("expected server to receive AUTH idle_user command inline")
	}

	// Subsequent message reception succeeds
	srv.Publish("idle_channel", "payload_after_idle_reauth")

	m, err := ps.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("failed to receive message after idle reauth: %v", err)
	}
	if m.Channel != "idle_channel" || m.Payload != "payload_after_idle_reauth" {
		t.Fatalf("unexpected message: %v", m)
	}
}

func TestPubSubRESP3StreamingCredsAuthError(t *testing.T) {
	srv := newMockRESP3Server(t)
	defer srv.Close()

	provider := newTestStreamingProvider("init_user", "init_pass")
	client := redis.NewClient(&redis.Options{
		Addr:                         srv.ln.Addr().String(),
		Protocol:                     3,
		StreamingCredentialsProvider: provider,
		PoolSize:                     1,
		ReadTimeout:                  2 * time.Second,
		WriteTimeout:                 2 * time.Second,
		DisableIdentity:              true,
		MaintNotificationsConfig: &maintnotifications.Config{
			Mode: maintnotifications.ModeDisabled,
		},
	})
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ps := client.Subscribe(ctx, "err_channel")
	defer ps.Close()

	_, err := ps.Receive(ctx)
	if err != nil {
		t.Fatalf("initial subscribe failed: %v", err)
	}

	// Set server to fail upcoming AUTH commands
	srv.mu.Lock()
	srv.authErr = errors.New("invalid credentials provided")
	srv.mu.Unlock()

	// Trigger credential rotation
	provider.Update("bad_user", "bad_pass")

	// Verify AUTH was received and failed
	deadline := time.Now().Add(2 * time.Second)
	for !srv.HasCommand("AUTH", "bad_user") && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if !srv.HasCommand("AUTH", "bad_user") {
		t.Fatal("expected server to receive AUTH bad_user command")
	}

	// Reader should observe authentication error and trigger reconnect
	_, err = ps.Receive(ctx)
	if err == nil {
		t.Fatal("expected receive to fail with authentication error")
	}
	if !strings.Contains(err.Error(), "invalid credentials provided") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestPubSubRESP3StreamingCredsBufferedMessages(t *testing.T) {
	srv := newMockRESP3Server(t)
	defer srv.Close()

	provider := newTestStreamingProvider("init_user", "init_pass")
	client := redis.NewClient(&redis.Options{
		Addr:                         srv.ln.Addr().String(),
		Protocol:                     3,
		StreamingCredentialsProvider: provider,
		PoolSize:                     1,
		ReadTimeout:                  3 * time.Second,
		WriteTimeout:                 3 * time.Second,
		DisableIdentity:              true,
		MaintNotificationsConfig: &maintnotifications.Config{
			Mode: maintnotifications.ModeDisabled,
		},
	})
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	channel := "buffered_channel"
	ps := client.Subscribe(ctx, channel)
	defer ps.Close()

	// Wait for subscription confirmation
	msg, err := ps.Receive(ctx)
	if err != nil {
		t.Fatalf("ps.Receive failed: %v", err)
	}
	if sub, ok := msg.(*redis.Subscription); !ok || sub.Kind != "subscribe" {
		t.Fatalf("expected subscribe confirmation, got %v", msg)
	}

	// Publish 5 messages to the subscribed channel while no reader is active.
	// These messages buffer on the subscriber socket.
	expectedMessages := []string{"msg-1", "msg-2", "msg-3", "msg-4", "msg-5"}
	for _, payload := range expectedMessages {
		srv.Publish(channel, payload)
	}

	// Rotate credentials while messages are buffered
	provider.Update("rotated_user", "rotated_pass")

	// Wait for the server to process the AUTH command
	deadline := time.Now().Add(2 * time.Second)
	for !srv.HasCommand("AUTH", "rotated_user") && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !srv.HasCommand("AUTH", "rotated_user") {
		t.Fatal("expected server to receive AUTH rotated_user command")
	}

	// Verify all 5 buffered messages are delivered in order without data loss
	for i, expected := range expectedMessages {
		m, err := ps.ReceiveMessage(ctx)
		if err != nil {
			t.Fatalf("failed to receive message %d (%s): %v", i+1, expected, err)
		}
		if m.Channel != channel || m.Payload != expected {
			t.Fatalf("message %d mismatch: got Channel=%q Payload=%q, want Channel=%q Payload=%q",
				i+1, m.Channel, m.Payload, channel, expected)
		}
	}

	// Verify that the connection was retained and never dropped or reconnected.
	// Exactly one connection should have been established on the server.
	srv.mu.Lock()
	connsLen := len(srv.conns)
	srv.mu.Unlock()
	if connsLen != 1 {
		t.Fatalf("expected connection to be preserved (conns=1), but saw %d connections", connsLen)
	}

	// Verify normal message flow continues on the existing connection
	srv.Publish(channel, "msg-after-rotation")
	postRotMsg, err := ps.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("failed to receive message after credential rotation: %v", err)
	}
	if postRotMsg.Payload != "msg-after-rotation" {
		t.Fatalf("unexpected post-rotation payload: got %q, want %q", postRotMsg.Payload, "msg-after-rotation")
	}
}

type immediateRotatingProvider struct {
	mu           sync.Mutex
	initCreds    auth.Credentials
	rotatedCreds auth.Credentials
}

func (p *immediateRotatingProvider) Subscribe(listener auth.CredentialsListener) (auth.Credentials, auth.UnsubscribeFunc, error) {
	// Trigger rotation inside Subscribe before newPubSubConn finishes
	go listener.OnNext(p.rotatedCreds)
	return p.initCreds, func() error { return nil }, nil
}

func TestPubSubRESP3StreamingCredsEarlyRotation(t *testing.T) {
	srv := newMockRESP3Server(t)
	defer srv.Close()

	provider := &immediateRotatingProvider{
		initCreds:    auth.NewBasicCredentials("init_user", "init_pass"),
		rotatedCreds: auth.NewBasicCredentials("early_rotated_user", "early_rotated_pass"),
	}
	client := redis.NewClient(&redis.Options{
		Addr:                         srv.ln.Addr().String(),
		Protocol:                     3,
		StreamingCredentialsProvider: provider,
		PoolSize:                     1,
		ReadTimeout:                  3 * time.Second,
		WriteTimeout:                 3 * time.Second,
		DisableIdentity:              true,
		MaintNotificationsConfig: &maintnotifications.Config{
			Mode: maintnotifications.ModeDisabled,
		},
	})
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ps := client.Subscribe(ctx, "early_channel")
	defer ps.Close()

	_, err := ps.Receive(ctx)
	if err != nil {
		t.Fatalf("ps.Receive failed: %v", err)
	}

	// Verify AUTH was received for early_rotated_user despite rotation during initConn window
	deadline := time.Now().Add(2 * time.Second)
	for !srv.HasCommand("AUTH", "early_rotated_user") && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	if !srv.HasCommand("AUTH", "early_rotated_user") {
		t.Fatal("expected server to receive AUTH early_rotated_user command")
	}
}

func TestPubSubRESP2StreamingCredsReconnectOnRotation(t *testing.T) {
	srv := newMockRESP3Server(t)
	defer srv.Close()

	provider := newTestStreamingProvider("init_user", "init_pass")
	client := redis.NewClient(&redis.Options{
		Addr:                         srv.ln.Addr().String(),
		Protocol:                     2,
		StreamingCredentialsProvider: provider,
		PoolSize:                     1,
		ReadTimeout:                  2 * time.Second,
		WriteTimeout:                 2 * time.Second,
		DisableIdentity:              true,
		MaintNotificationsConfig: &maintnotifications.Config{
			Mode: maintnotifications.ModeDisabled,
		},
	})
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ps := client.Subscribe(ctx, "resp2_channel")
	defer ps.Close()

	_, err := ps.Receive(ctx)
	if err != nil {
		t.Fatalf("initial subscribe failed: %v", err)
	}

	// Trigger credential rotation under RESP2
	provider.Update("resp2_new_user", "resp2_new_pass")

	// Wait briefly and verify no in-place AUTH was sent over pubsub socket
	time.Sleep(200 * time.Millisecond)
	if srv.HasCommand("AUTH", "resp2_new_user") {
		t.Fatal("expected RESP2 Pub/Sub socket NOT to issue in-place AUTH")
	}

	// Verify subscriber reconnects on rotation and receives messages
	srv.Publish("resp2_channel", "payload_after_reconnect")
	m, err := ps.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("failed to receive message after reconnect: %v", err)
	}
	if m.Channel != "resp2_channel" || m.Payload != "payload_after_reconnect" {
		t.Fatalf("unexpected message: %v", m)
	}
}

// Rapid credential rotations must reach the server in rotation order: the
// AUTH commands on the wire form an increasing subsequence of the rotations,
// and the last AUTH always carries the newest credentials (#4302 point 1).
// Intermediate rotations may be coalesced away while a re-auth is in flight,
// but an older AUTH must never be written after a newer one.
func TestPubSubRESP3StreamingCredsRotationsStayOrdered(t *testing.T) {
	srv := newMockRESP3Server(t)
	defer srv.Close()

	provider := newTestStreamingProvider("init_user", "init_pass")
	client := redis.NewClient(&redis.Options{
		Addr:                         srv.ln.Addr().String(),
		Protocol:                     3,
		StreamingCredentialsProvider: provider,
		PoolSize:                     1,
		ReadTimeout:                  3 * time.Second,
		WriteTimeout:                 3 * time.Second,
		DisableIdentity:              true,
		MaintNotificationsConfig: &maintnotifications.Config{
			Mode: maintnotifications.ModeDisabled,
		},
	})
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ps := client.Subscribe(ctx, "ordered_channel")
	defer ps.Close()

	if _, err := ps.Receive(ctx); err != nil {
		t.Fatalf("ps.Receive failed: %v", err)
	}

	// Snapshot the commands seen so far so the initial handshake AUTH
	// does not interfere with the rotation assertions.
	srv.mu.Lock()
	base := len(srv.commands)
	srv.mu.Unlock()

	authUsers := func() []string {
		srv.mu.Lock()
		defer srv.mu.Unlock()
		var users []string
		for _, cmd := range srv.commands[base:] {
			if strings.EqualFold(cmd[0], "AUTH") && len(cmd) > 1 {
				users = append(users, cmd[1])
			}
		}
		return users
	}

	// Fire ten rotations back to back.
	const rotations = 10
	for i := 0; i < rotations; i++ {
		provider.Update(fmt.Sprintf("round_user_%d", i), "pass")
	}

	// Wait for the newest rotation's AUTH to land; once it is on the
	// wire, no earlier rotation can follow it.
	lastUser := fmt.Sprintf("round_user_%d", rotations-1)
	deadline := time.Now().Add(5 * time.Second)
	for {
		users := authUsers()
		if len(users) > 0 && users[len(users)-1] == lastUser {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for AUTH %s (saw %v)", lastUser, users)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// The AUTH usernames must be strictly increasing in rotation order.
	users := authUsers()
	prev := -1
	for _, user := range users {
		var n int
		if _, err := fmt.Sscanf(user, "round_user_%d", &n); err != nil {
			t.Fatalf("unexpected AUTH username %q", user)
		}
		if n <= prev {
			t.Fatalf("AUTH out of order: %v", users)
		}
		prev = n
	}
	if prev != rotations-1 {
		t.Fatalf("last AUTH is %q, want %q", users[len(users)-1], lastUser)
	}
}

func TestPubSubRESP2FallbackStreamingCredsReconnect(t *testing.T) {
	srv := newMockRESP3Server(t)
	defer srv.Close()

	srv.mu.Lock()
	srv.helloErr = errors.New("unknown command 'HELLO'")
	srv.mu.Unlock()

	provider := newTestStreamingProvider("init_user", "init_pass")
	client := redis.NewClient(&redis.Options{
		Addr:                         srv.ln.Addr().String(),
		Protocol:                     3, // Protocol 3 configured, falls back to RESP2 when HELLO is rejected
		StreamingCredentialsProvider: provider,
		PoolSize:                     1,
		ReadTimeout:                  3 * time.Second,
		WriteTimeout:                 3 * time.Second,
		DisableIdentity:              true,
		MaintNotificationsConfig: &maintnotifications.Config{
			Mode: maintnotifications.ModeDisabled,
		},
	})
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ps := client.Subscribe(ctx, "fallback_channel")
	defer ps.Close()

	msg, err := ps.Receive(ctx)
	if err != nil {
		t.Fatalf("initial subscribe failed: %v", err)
	}
	if sub, ok := msg.(*redis.Subscription); !ok || sub.Kind != "subscribe" {
		t.Fatalf("expected subscribe confirmation, got %v", msg)
	}

	// Trigger credential rotation under RESP2 fallback
	provider.Update("fallback_new_user", "fallback_new_pass")

	// Wait for the reconnected connection to complete AUTH during handshake
	deadline := time.Now().Add(2 * time.Second)
	for !srv.HasCommand("AUTH", "fallback_new_user") && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if !srv.HasCommand("AUTH", "fallback_new_user") {
		t.Fatal("expected server to receive AUTH fallback_new_user command after reconnect")
	}

	// Verify subscriber can receive messages on the reconnected connection
	srv.Publish("fallback_channel", "payload_after_fallback_reauth")
	m, err := ps.ReceiveMessage(ctx)
	if err != nil {
		t.Fatalf("failed to receive message after fallback reauth: %v", err)
	}
	if m.Channel != "fallback_channel" || m.Payload != "payload_after_fallback_reauth" {
		t.Fatalf("unexpected message: %v", m)
	}
}

// expectDelivery waits for the wire credentials on the subscriber, sends one
// marker on that socket, and checks it reached the original public handle.
func (s *mockRESP3Server) expectDelivery(t *testing.T, ctx context.Context, ps *redis.PubSub, protocol int, channel, user, password, marker string) net.Conn {
	t.Helper()
	var socket *mockPubSubSocket
	for socket == nil {
		s.mu.Lock()
		for _, c := range s.conns {
			if c.protocol == protocol && c.channels[channel] != "" && c.username == user && c.password == password {
				socket = c
				break
			}
		}
		if socket != nil {
			err := socket.publish(channel, marker)
			s.mu.Unlock()
			if err != nil {
				t.Fatalf("publish %q on %s: %v", marker, channel, err)
			}
			break
		}
		s.mu.Unlock()
		select {
		case <-s.changed:
		case <-ctx.Done():
			t.Fatalf("%s: no RESP%d subscription on %s with the expected credentials for %s", marker, protocol, channel, user)
		}
	}
	msg, err := ps.ReceiveMessage(ctx)
	if err != nil || msg.Channel != channel || msg.Payload != marker {
		t.Fatalf("want %q on %s, got %v (error %v)", marker, channel, msg, err)
	}
	return socket.Conn
}

func expectStreamingSubscriptions(t *testing.T, ctx context.Context, ps *redis.PubSub, kind string, channels ...string) {
	t.Helper()
	pending := make(map[string]bool, len(channels))
	for _, channel := range channels {
		pending[channel] = true
	}
	for len(pending) > 0 {
		event, err := ps.Receive(ctx)
		ack, ok := event.(*redis.Subscription)
		if err != nil || !ok || ack.Kind != kind || !pending[ack.Channel] {
			t.Fatalf("awaiting %s on %v: got %v (error %v)", kind, pending, event, err)
		}
		delete(pending, ack.Channel)
	}
}

func TestClusterPubSubStreamingCredsShardedRotation(t *testing.T) {
	for _, protocol := range []int{2, 3} {
		t.Run(fmt.Sprintf("RESP%d", protocol), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			// The two hash tags belong to slots 5061 and 12182 respectively.
			channels := []string{"{bar}:alerts", "{foo}:alerts"}
			// Hold the first shard's AUTH (RESP3) or replacement HELLO AUTH
			// (RESP2), so the middle marker is delivered during a real refresh.
			const freshPassword = "rotated-password"
			authStarted := make(chan net.Conn, 1)
			gate, resume := context.WithCancel(ctx)
			first := startMockRESP3Server(t, func(c net.Conn, args []string) {
				auth := len(args) == 3 && strings.EqualFold(args[0], "auth") && args[2] == freshPassword
				helloAuth := len(args) >= 5 && strings.EqualFold(args[0], "hello") && strings.EqualFold(args[2], "auth") && args[4] == freshPassword
				if !auth && !helloAuth {
					return
				}
				select {
				case authStarted <- c:
				case <-gate.Done():
					return
				}
				<-gate.Done()
			})
			nodes := []*mockRESP3Server{first, newMockRESP3Server(t)}
			for _, node := range nodes {
				t.Cleanup(node.Close)
			}
			addrs := []string{nodes[0].ln.Addr().String(), nodes[1].ln.Addr().String()}
			provider := newTestStreamingProvider("subscriber", "first")
			client := redis.NewClusterClient(&redis.ClusterOptions{
				Addrs:                        addrs,
				Protocol:                     protocol,
				StreamingCredentialsProvider: provider,
				DisableIdentity:              true,
				MaintNotificationsConfig:     &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
				ClusterSlots: func(context.Context) ([]redis.ClusterSlot, error) {
					return []redis.ClusterSlot{
						{Start: 0, End: 8191, Nodes: []redis.ClusterNode{{Addr: addrs[0]}}},
						{Start: 8192, End: 16383, Nodes: []redis.ClusterNode{{Addr: addrs[1]}}},
					}, nil
				},
			})
			defer client.Close()
			ps := client.SSubscribe(ctx, channels...)
			defer ps.Close()
			defer resume()

			expectStreamingSubscriptions(t, ctx, ps, "ssubscribe", channels...)

			before := make([]net.Conn, len(nodes))
			for i, node := range nodes {
				ch := channels[i]
				before[i] = node.expectDelivery(t, ctx, ps, protocol, ch, "subscriber", "first", ch+"/before")
			}
			go provider.Update("subscriber", freshPassword)
			var refreshing net.Conn
			select {
			case refreshing = <-authStarted:
			case <-ctx.Done():
				t.Fatal("first shard did not receive the new credentials")
			}
			ch := channels[0]
			first.expectDelivery(t, ctx, ps, protocol, ch, "subscriber", "first", ch+"/during")
			resume()
			for i, node := range nodes {
				ch := channels[i]
				after := node.expectDelivery(t, ctx, ps, protocol, ch, "subscriber", freshPassword, ch+"/after")
				if i == 0 && after != refreshing {
					t.Fatalf("%s: fresh credentials were observed on a different socket from the subscriber", ch)
				}
				if (after == before[i]) != (protocol == 3) {
					t.Fatalf("%s: same shard socket after refresh = %t, expected %t", ch, after == before[i], protocol == 3)
				}
			}
		})
	}
}

func TestMultiDBPubSubStreamingCredsAfterFailover(t *testing.T) {
	for _, protocol := range []int{2, 3} {
		t.Run(fmt.Sprintf("RESP%d", protocol), func(t *testing.T) {
			source, target := newMockRESP3Server(t), newMockRESP3Server(t)
			defer source.Close()
			defer target.Close()
			sourceCreds := newTestStreamingProvider("source", "source-pass")
			targetCreds := newTestStreamingProvider("target", "initial-pass")
			sourceDB := newTestDB("source", source.ln.Addr().String(), 1, true)
			targetDB := newTestDB("target", target.ln.Addr().String(), 0.5, true)
			sourceDB.cfg.Options.Protocol = protocol
			targetDB.cfg.Options.Protocol = protocol
			sourceDB.cfg.Options.StreamingCredentialsProvider = sourceCreds
			targetDB.cfg.Options.StreamingCredentialsProvider = targetCreds
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			opts := baseOptions()
			opts.Clients = []redis.MultiDBClientConfig{sourceDB.cfg, targetDB.cfg}
			opts.HealthCheckInterval = 30 * time.Millisecond
			opts.CircuitBreakerConfig = &redis.MultiDBCircuitBreakerConfig{
				FailureThreshold: 1,
				SuccessThreshold: 1,
				GracePeriod:      time.Hour,
			}
			client, err := redis.NewMultiDBClient(ctx, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()

			const channel = "member-events"
			sub := client.Subscribe(ctx, channel)
			defer sub.Close()
			expectStreamingSubscriptions(t, ctx, sub, "subscribe", channel)
			source.expectDelivery(t, ctx, sub, protocol, channel, "source", "source-pass", "before-switch")

			// Refresh the standby first: the replacement must dial with this member's latest credentials.
			targetCreds.Update("target", "before-switch-pass")
			sourceDB.check.healthy.Store(false)
			arrived := target.expectDelivery(t, ctx, sub, protocol, channel, "target", "before-switch-pass", "after-switch")
			if got := client.ActiveDatabaseID(); got != 1 {
				t.Fatalf("expected failover to member 1, active member is %d", got)
			}

			targetCreds.Update("target", "after-switch-pass")
			rotated := target.expectDelivery(t, ctx, sub, protocol, channel, "target", "after-switch-pass", "after-refresh")
			if same := arrived == rotated; same != (protocol == 3) {
				t.Fatalf("RESP%d: target subscriber kept its physical connection = %t", protocol, same)
			}
		})
	}
}
