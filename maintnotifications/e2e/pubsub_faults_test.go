package e2e

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

func waitDeliveryAction(ctx context.Context, fi *FaultInjectorClient, response *ActionResponse, err error) error {
	if err != nil {
		return err
	}
	status, err := fi.WaitForAction(ctx, response.ActionID, WithMaxWaitTime(5*time.Minute))
	if err != nil {
		return err
	}
	if status.Status != StatusSuccess && status.Status != StatusFinished {
		return fmt.Errorf("action %s: %s: %v", response.ActionID, status.Status, status.Error)
	}
	return nil
}

func TestPubSubFaultDelivery(t *testing.T) {
	for _, fault := range []string{"MovingUnderLoad", "ProxyDown", "NetworkLatency"} {
		t.Run(fault, func(t *testing.T) {
			mock := GetTestMode() == TestModeProxyMock
			if fault != "MovingUnderLoad" && (mock || faultInjector == nil) {
				t.Skip("requires a private fault injector with proxy_failure / network_latency and a disposable standalone database")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
			defer cancel()
			bdb, factory, _, cleanup := SetupTestDatabaseAndFactory(t, ctx, "standalone")
			defer cleanup()
			name := fmt.Sprintf("delivery-%d", time.Now().UnixNano())
			mode := maintnotifications.ModeDisabled
			if fault == "MovingUnderLoad" {
				mode = maintnotifications.ModeEnabled
			}
			opts := &CreateClientOptions{Protocol: 3, ClientName: name, MaxRetries: -1, MaintNotificationsConfig: &maintnotifications.Config{Mode: mode}}
			sub, err := factory.Create("subscriber", opts)
			if err != nil {
				t.Fatal(err)
			}
			opts.ClientName = name + "-pub"
			pub, err := factory.Create("publisher", opts)
			if err != nil {
				t.Fatal(err)
			}
			ch := "delivery:" + name
			d := measureSubscription(t, ctx, sub.Subscribe(ctx, ch), "subscribe", []string{ch}, pub.Publish)
			defer d.stop()
			d.startLoad(ctx)
			switch fault {
			case "MovingUnderLoad":
				// Filter by both subscription and name: pool/dial activity does not
				// prove the physical socket serving this subscription was handed off.
				readID := func() string {
					s, err := pub.Do(ctx, "CLIENT", "LIST", "TYPE", "PUBSUB").Text()
					if err != nil {
						return ""
					}
					for _, line := range strings.Split(s, "\n") {
						fields := strings.Fields(line)
						if slices.Contains(fields, "name="+name) {
							for _, field := range fields {
								if id, ok := strings.CutPrefix(field, "id="); ok {
									return id
								}
							}
						}
					}
					return ""
				}
				oldID := readID()
				if oldID == "" {
					t.Fatal("could not identify the subscribed socket before MOVING")
				}
				tracker := NewTrackingNotificationsHook()
				setupNotificationHooks(sub, tracker)
				if mock {
					injector, err := NewNotificationInjector()
					if err != nil {
						t.Fatal(err)
					}
					// The e2e profile supplies the running RESP proxy.
					if err := injector.InjectMOVING(ctx, time.Now().Unix(), 2, ""); err != nil {
						t.Fatal(err)
					}
				} else {
					for _, action := range []ActionType{ActionMigrate, ActionBind} {
						resp, err := faultInjector.TriggerAction(ctx, ActionRequest{Type: action, Parameters: map[string]interface{}{"bdb_id": bdb}})
						if err := waitDeliveryAction(ctx, faultInjector, resp, err); err != nil {
							t.Fatal(err)
						}
					}
				}
				standaloneEventually(t, 30*time.Second, "MOVING followed by a new subscribed socket", func() bool {
					id := readID()
					return tracker.GetMovingCount() > 0 && id != "" && id != oldID
				})
				if window := d.ledger.Report("during"); window.Published < 2 || window.Received == 0 {
					t.Fatalf("insufficient active publish traffic across MOVING: %+v", window)
				}
			case "ProxyDown":
				proxy := func(ctx context.Context, op ProxyFailureOp) error {
					resp, err := faultInjector.TriggerProxyFailure(ctx, ProxyFailureRequest{BDBID: bdb, Op: op, WaitForActive: op == ProxyStart})
					return waitDeliveryAction(ctx, faultInjector, resp, err)
				}
				restored := false
				defer func() {
					if !restored {
						cleanupCtx, done := context.WithTimeout(context.Background(), 5*time.Minute)
						defer done()
						if err := proxy(cleanupCtx, ProxyStart); err != nil {
							t.Errorf("restoring proxy: %v", err)
						}
					}
				}()
				if err := proxy(ctx, ProxyStop); err != nil {
					t.Fatal(err)
				}
				standaloneEventually(t, 20*time.Second, "proxy to stop serving", func() bool { return pub.Ping(ctx).Err() != nil })
				if err := proxy(ctx, ProxyStart); err != nil {
					t.Fatal(err)
				}
				restored = true
			case "NetworkLatency":
				const delay = 300 * time.Millisecond
				start := time.Now()
				if err := pub.Ping(ctx).Err(); err != nil {
					t.Fatal(err)
				}
				baseline := time.Since(start)
				resp, err := faultInjector.TriggerBDBNetworkLatency(ctx, bdb, 0, delay, 10*time.Second)
				if err != nil {
					t.Fatal(err)
				}
				standaloneEventually(t, 12*time.Second, "observable extra round-trip latency", func() bool {
					start := time.Now()
					err := pub.Ping(ctx).Err()
					return err == nil && time.Since(start) >= baseline+delay/2
				})
				if err := waitDeliveryAction(ctx, faultInjector, resp, nil); err != nil {
					t.Fatal(err)
				}
				standaloneEventually(t, 30*time.Second, "latency restored", func() bool {
					start := time.Now()
					err := pub.Ping(ctx).Err()
					return err == nil && time.Since(start) < baseline+delay/2
				})
			}
			// For these eventual-recovery scenarios wait for the server-side
			// subscription independently. Never re-subscribe or retry a verification ID.
			waitForSubscriberCount(t, ctx, pub, 30*time.Second, 1, ch)
			d.finish(t, ctx)
		})
	}
}

func TestPubSubTransportProxy(t *testing.T) {
	endpoint := os.Getenv("E2E_FAKE_FI_ENDPOINT")
	if endpoint == "" {
		t.Skip("set E2E_FAKE_FI_ENDPOINT to the private standalone Redis fixture")
	}
	opts, err := redis.ParseURL(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	admin := redis.NewClient(opts)
	t.Cleanup(func() { _ = admin.Close() })
	for _, fault := range []string{"ProxyDown", "NetworkLatency"} {
		t.Run(fault, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			proxy := startDeliveryProxy(t, opts.Addr)
			clientOpts := *opts
			clientOpts.Addr = proxy.Addr().String()
			clientOpts.Protocol = 3
			sub := redis.NewClient(&clientOpts)
			t.Cleanup(func() { _ = sub.Close() })
			ch := fmt.Sprintf("transport:%s:%d", fault, time.Now().UnixNano())
			d := measureSubscription(t, ctx, sub.Subscribe(ctx, ch), "subscribe", []string{ch}, admin.Publish)
			d.startLoad(ctx)
			switch fault {
			case "ProxyDown":
				proxy.disconnect()
				waitForSubscriberCount(t, ctx, admin, 5*time.Second, 0, ch)
				d.batch(ctx, "during") // publishes while no subscriber is connected
				proxy.restore()
				waitForSubscriberCount(t, ctx, admin, 8*time.Second, 1, ch)
			case "NetworkLatency":
				const latency = 100 * time.Millisecond
				proxy.delay.Store(int64(latency))
				start := time.Now()
				d.verify(t, ctx, "delayed")
				if proxy.delayed.Load() == 0 || time.Since(start) < latency {
					t.Fatal("verified message did not cross the delayed stream")
				}
				proxy.delay.Store(0)
			}
			d.finish(t, ctx)
		})
	}
}

// Drop established streams and delay server-to-client bytes in a real TCP path.
// This covers the transport effect locally; the private FI tests independently
// exercise the Enterprise proxy and tc/netem actions.
type deliveryProxy struct {
	net.Listener
	upstream string
	mu       sync.Mutex
	offline  bool
	conns    map[net.Conn]bool
	delay    atomic.Int64
	delayed  atomic.Int64
	wg       sync.WaitGroup
}

func startDeliveryProxy(t *testing.T, upstream string) *deliveryProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &deliveryProxy{Listener: ln, upstream: upstream, conns: make(map[net.Conn]bool)}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for {
			downstream, err := ln.Accept()
			if err != nil {
				return
			}
			p.mu.Lock()
			if p.offline {
				p.mu.Unlock()
				_ = downstream.Close()
				continue
			}
			p.conns[downstream] = true
			p.wg.Add(1)
			go p.forward(downstream)
			p.mu.Unlock()
		}
	}()
	t.Cleanup(func() { _ = ln.Close(); p.disconnect(); p.wg.Wait() })
	return p
}

func (p *deliveryProxy) disconnect() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.offline = true
	for c := range p.conns {
		_ = c.Close()
	}
}
func (p *deliveryProxy) restore() { p.mu.Lock(); p.offline = false; p.mu.Unlock() }

func (p *deliveryProxy) forward(down net.Conn) {
	defer p.wg.Done()
	defer func() { _ = down.Close(); p.mu.Lock(); delete(p.conns, down); p.mu.Unlock() }()
	up, err := net.DialTimeout("tcp", p.upstream, time.Second)
	if err != nil {
		return
	}
	done := make(chan struct{})
	go func() { defer close(done); _, _ = io.Copy(up, down); _ = up.Close() }()
	// Closing either side wakes both copies, even with an idle subscribed socket.
	defer func() { _ = up.Close(); _ = down.Close(); <-done }()
	buf := make([]byte, 32*1024)
	for {
		n, err := up.Read(buf)
		if n > 0 {
			if d := time.Duration(p.delay.Load()); d > 0 {
				time.Sleep(d)
				p.delayed.Add(1)
			}
			if _, werr := down.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}
