package redis

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9/maintnotifications"
)

// movedShardCluster is a two-node cluster whose old node owns every slot until
// it drops the subscription to a shard channel, as Redis does when the slot of
// the channel moves to another node. The topology the client loads stays the
// old one, so only the MOVED reply leads to the new node.
type movedShardCluster struct {
	client *ClusterClient

	mu sync.Mutex
	// dropped marks the shard channels whose slot moved to the new node.
	dropped map[string]bool
	// oldCmds and newCmds are the pub/sub commands each node received.
	oldCmds, newCmds []string
}

// newMovedShardCluster moves the slot of a channel named in moves right after
// it confirms the subscription to the channel that moves maps it to.
func newMovedShardCluster(t *testing.T, protocol int, moves map[string]string) *movedShardCluster {
	t.Helper()
	c := &movedShardCluster{dropped: make(map[string]bool)}
	frame := func(kind, channel, last string) string {
		typ := "*"
		if protocol == 3 {
			typ = ">"
		}
		return fmt.Sprintf("%s3\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n%s\r\n", typ, len(kind), kind, len(channel), channel, last)
	}
	message := func(channel, payload string) string {
		return frame("smessage", channel, fmt.Sprintf("$%d\r\n%s", len(payload), payload))
	}
	node := func(cmds *[]string, subscribe func(channels []string) string) string {
		return newFallbackTestServer(t, func(args []string) string {
			channels := args[1 : len(args)-1]
			switch args[0] {
			case "hello":
				return "%0\r\n"
			case "ping":
				return fmt.Sprintf("$%d\r\n%s\r\n", len(channels[0]), channels[0])
			case "ssubscribe", "sunsubscribe":
				c.mu.Lock()
				defer c.mu.Unlock()
				*cmds = append(*cmds, strings.Join(args[:len(args)-1], " "))
				if args[0] == "ssubscribe" {
					return subscribe(channels)
				}
				if len(channels) == 0 {
					channels = []string{"news"}
				}
				return frame("sunsubscribe", channels[0], ":0")
			}
			return "+OK\r\n"
		})
	}
	newAddr := node(&c.newCmds, func(channels []string) string {
		var out strings.Builder
		for _, ch := range channels {
			out.WriteString(frame("ssubscribe", ch, ":1") + message(ch, "from new node"))
		}
		return out.String()
	})
	oldAddr := node(&c.oldCmds, func(channels []string) string {
		var out strings.Builder
		for _, ch := range channels {
			if c.dropped[ch] {
				// Another channel of the connection is not affected.
				return fmt.Sprintf("-MOVED %d %s\r\n", clusterKeySlot(ch), newAddr) + message("sport", "from old node")
			}
			out.WriteString(frame("ssubscribe", ch, ":1"))
			if moved := moves[ch]; moved != "" {
				c.dropped[moved] = true
				out.WriteString(frame("sunsubscribe", moved, ":0"))
			}
		}
		return out.String()
	})
	c.client = NewClusterClient(&ClusterOptions{
		Protocol:                 protocol,
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		ClusterSlots: func(context.Context) ([]ClusterSlot, error) {
			return []ClusterSlot{{Start: 0, End: 16383, Nodes: []ClusterNode{{Addr: oldAddr}}}}, nil
		},
	})
	t.Cleanup(func() { _ = c.client.Close() })
	return c
}

func (c *movedShardCluster) commands() (oldCmds, newCmds string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return strings.Join(c.oldCmds, ", "), strings.Join(c.newCmds, ", ")
}

func TestClusterSSubscribeFollowsMovedSlot(t *testing.T) {
	for _, protocol := range []int{2, 3} {
		t.Run(fmt.Sprintf("RESP%d", protocol), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			c := newMovedShardCluster(t, protocol, map[string]string{"news": "news"})
			pubsub := c.client.SSubscribe(ctx, "news")
			defer pubsub.Close()

			select {
			case msg := <-pubsub.Channel():
				if msg.Channel != "news" || msg.Payload != "from new node" {
					t.Fatalf("received %v, want the message of the new node", msg)
				}
			case <-ctx.Done():
				oldCmds, newCmds := c.commands()
				t.Fatalf("no message after the slot moved; old node got [%s], new node got [%s]", oldCmds, newCmds)
			}
		})
	}
}

// A subscription that fails with MOVED because the client's topology is stale
// needs the same redirect.
func TestClusterSSubscribeFollowsMovedReply(t *testing.T) {
	ctx := context.Background()
	c := newMovedShardCluster(t, 3, nil)
	c.dropped["news"] = true
	pubsub := c.client.SSubscribe(ctx, "news")
	defer pubsub.Close()

	msg, err := pubsub.ReceiveTimeout(ctx, 2*time.Second)
	if err != nil {
		t.Fatalf("ReceiveTimeout() = %v, want the confirmation of the new node", err)
	}
	if sub, ok := msg.(*Subscription); !ok || sub.Kind != "ssubscribe" || sub.Channel != "news" {
		t.Fatalf("received %v, want the confirmation of the new node", msg)
	}
}

func TestClusterSUnsubscribeIsNotUndone(t *testing.T) {
	ctx := context.Background()
	c := newMovedShardCluster(t, 3, nil)
	pubsub := c.client.SSubscribe(ctx, "news")
	defer pubsub.Close()
	if err := pubsub.SUnsubscribe(ctx, "news"); err != nil {
		t.Fatal(err)
	}

	for _, want := range []string{"ssubscribe", "sunsubscribe"} {
		msg, err := pubsub.ReceiveTimeout(ctx, 2*time.Second)
		if sub, ok := msg.(*Subscription); err != nil || !ok || sub.Kind != want {
			t.Fatalf("received %v, %v; want a %s confirmation", msg, err, want)
		}
	}
	if msg, err := pubsub.ReceiveTimeout(ctx, 50*time.Millisecond); err == nil {
		t.Fatalf("received %v after the unsubscribe", msg)
	}
	if oldCmds, _ := c.commands(); oldCmds != "ssubscribe news, sunsubscribe news" {
		t.Fatalf("node got [%s], want no new subscription", oldCmds)
	}
}

// The connection also serves a shard channel whose slot did not move. Moving
// it would end that subscription, so it stays and the caller gets the error.
func TestClusterSSubscribeMovedKeepsOtherSlots(t *testing.T) {
	ctx := context.Background()
	c := newMovedShardCluster(t, 3, map[string]string{"sport": "news"})
	pubsub := c.client.SSubscribe(ctx, "news")
	defer pubsub.Close()
	if err := pubsub.SSubscribe(ctx, "sport"); err != nil {
		t.Fatal(err)
	}

	var movedErr error
	for {
		msg, err := pubsub.ReceiveTimeout(ctx, 2*time.Second)
		if err != nil {
			if _, ok := IsMovedError(err); !ok || movedErr != nil {
				t.Fatalf("ReceiveTimeout() = %v", errors.Join(movedErr, err))
			}
			movedErr = err
			continue
		}
		if msg, ok := msg.(*Message); ok {
			if msg.Channel != "sport" || msg.Payload != "from old node" {
				t.Fatalf("received %v, want the message of the other channel", msg)
			}
			break
		}
	}
	if movedErr == nil {
		t.Fatal("the MOVED reply was not returned")
	}
	if _, newCmds := c.commands(); newCmds != "" {
		t.Fatalf("new node got [%s], want nothing", newCmds)
	}
}

// The reply to SUnsubscribe is not a dropped subscription, even if the caller
// wants the channel again by the time it arrives.
func TestClusterSSubscribeAfterSUnsubscribe(t *testing.T) {
	ctx := context.Background()
	c := newMovedShardCluster(t, 3, nil)
	pubsub := c.client.SSubscribe(ctx, "news")
	defer pubsub.Close()
	for range 2 {
		if err := pubsub.SUnsubscribe(ctx); err != nil {
			t.Fatal(err)
		}
		if err := pubsub.SSubscribe(ctx, "news"); err != nil {
			t.Fatal(err)
		}
	}

	for _, want := range []string{"ssubscribe", "sunsubscribe", "ssubscribe", "sunsubscribe", "ssubscribe"} {
		msg, err := pubsub.ReceiveTimeout(ctx, 2*time.Second)
		if sub, ok := msg.(*Subscription); err != nil || !ok || sub.Kind != want {
			t.Fatalf("received %v, %v; want a %s confirmation", msg, err, want)
		}
	}
	if msg, err := pubsub.ReceiveTimeout(ctx, 50*time.Millisecond); err == nil {
		t.Fatalf("received %v, want no extra confirmation", msg)
	}
	if len(pubsub.ssubs) != 0 {
		t.Fatalf("pending subscriptions = %v, want none", pubsub.ssubs)
	}
}

// A RESP2 credentials rotation replaces the connection. Replies that were
// pending on the old one must not hide a slot move on the new one.
func TestClusterSSubscribeFollowsMovedSlotAfterRotation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	moves := make(map[string]string)
	c := newMovedShardCluster(t, 2, moves)
	pubsub := c.client.SSubscribe(ctx, "news")
	defer pubsub.Close()
	if _, err := pubsub.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	if err := pubsub.SUnsubscribe(ctx, "news"); err != nil {
		t.Fatal(err)
	}
	if err := pubsub.SSubscribe(ctx, "news"); err != nil {
		t.Fatal(err)
	}
	// Move the slot only after the old connection subscribed again.
	for oldCmds := ""; oldCmds != "ssubscribe news, sunsubscribe news, ssubscribe news"; oldCmds, _ = c.commands() {
		if ctx.Err() != nil {
			t.Fatalf("old node got [%s]", oldCmds)
		}
		time.Sleep(time.Millisecond)
	}
	c.mu.Lock()
	moves["news"] = "news"
	c.mu.Unlock()
	if err := pubsub.rotateRESP2(pubsub.cn); err != nil {
		t.Fatal(err)
	}

	select {
	case msg := <-pubsub.Channel():
		if msg.Payload != "from new node" {
			t.Fatalf("received %v, want the message of the new node", msg)
		}
	case <-ctx.Done():
		oldCmds, newCmds := c.commands()
		t.Fatalf("no message after the slot moved; old node got [%s], new node got [%s]", oldCmds, newCmds)
	}
}

// redirectLoop is a cluster of two nodes that redirect SSUBSCRIBE to each
// other until settled is set.
type redirectLoop struct {
	client     *ClusterClient
	subscribes atomic.Int32
	settled    atomic.Bool
	// delay is how long a node takes to reply to SSUBSCRIBE.
	delay time.Duration
}

func newRedirectLoop(t *testing.T, maxRedirects int, minBackoff time.Duration) *redirectLoop {
	t.Helper()
	l := &redirectLoop{}
	var addrs [2]string
	ready := make(chan struct{})
	for i := range addrs {
		addrs[i] = newFallbackTestServer(t, func(args []string) string {
			<-ready
			switch args[0] {
			case "hello":
				return "%0\r\n"
			case "subscribe":
				return ">3\r\n$9\r\nsubscribe\r\n$5\r\nsport\r\n:1\r\n"
			case "ssubscribe":
				l.subscribes.Add(1)
				time.Sleep(l.delay)
				if l.settled.Load() {
					return ">3\r\n$10\r\nssubscribe\r\n$4\r\nnews\r\n:1\r\n"
				}
				return fmt.Sprintf("-MOVED %d %s\r\n", clusterKeySlot("news"), addrs[1-i])
			}
			return "+OK\r\n"
		})
	}
	close(ready)
	l.client = NewClusterClient(&ClusterOptions{
		Protocol:                 3,
		MaxRedirects:             maxRedirects,
		MinRetryBackoff:          minBackoff,
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		ClusterSlots: func(context.Context) ([]ClusterSlot, error) {
			return []ClusterSlot{{Start: 0, End: 16383, Nodes: []ClusterNode{{Addr: addrs[0]}}}}, nil
		},
	})
	t.Cleanup(func() { _ = l.client.Close() })
	return l
}

func TestClusterSSubscribeMaxRedirects(t *testing.T) {
	for _, tt := range []struct{ maxRedirects, subscribes int }{{-1, 1}, {1, 2}, {2, 3}} {
		t.Run(fmt.Sprint(tt.maxRedirects), func(t *testing.T) {
			ctx := context.Background()
			l := newRedirectLoop(t, tt.maxRedirects, time.Millisecond)
			pubsub := l.client.SSubscribe(ctx, "news")
			defer pubsub.Close()

			_, err := pubsub.ReceiveTimeout(ctx, 2*time.Second)
			if _, ok := IsMovedError(err); !ok {
				t.Fatalf("ReceiveTimeout() = %v, want the MOVED error", err)
			}
			if n := int(l.subscribes.Load()); n != tt.subscribes {
				t.Fatalf("subscribed %d times, want %d", n, tt.subscribes)
			}

			l.settled.Store(true)
			if msg, err := pubsub.ReceiveTimeout(ctx, 2*time.Second); err != nil {
				t.Fatalf("received %v, %v; want a confirmation once the nodes agree", msg, err)
			}
		})
	}
}

// Redirects share the timeout of one ReceiveTimeout call, and the next call
// continues with the subscription.
func TestClusterSSubscribeRedirectTimeout(t *testing.T) {
	for _, tt := range []struct {
		name           string
		maxRedirects   int
		delay, timeout time.Duration
	}{
		{"SlowReply", 3, 60 * time.Millisecond, 100 * time.Millisecond},
		{"ManyRedirects", 1000, 0, 10 * time.Millisecond},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			l := newRedirectLoop(t, tt.maxRedirects, time.Millisecond)
			l.delay = tt.delay
			pubsub := l.client.SSubscribe(ctx, "news")
			defer pubsub.Close()

			_, err := pubsub.ReceiveTimeout(ctx, tt.timeout)
			var netErr net.Error
			if !errors.As(err, &netErr) || !netErr.Timeout() {
				t.Fatalf("ReceiveTimeout() = %v, want a timeout", err)
			}

			l.settled.Store(true)
			msg, err := pubsub.ReceiveTimeout(ctx, 2*time.Second)
			if sub, ok := msg.(*Subscription); err != nil || !ok || sub.Kind != "ssubscribe" {
				t.Fatalf("received %v, %v; want the confirmation", msg, err)
			}
		})
	}
}

// Any node serves a classic channel, so a PubSub that also has a shard channel
// connects to the owner of the slot.
func TestClusterSSubscribeMixedWithoutRedirects(t *testing.T) {
	ctx := context.Background()
	slot := clusterKeySlot("news")
	var addrs [2]string
	var wrongNode atomic.Int32
	confirm := func(kind, channel string) string {
		return fmt.Sprintf(">3\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n:1\r\n", len(kind), kind, len(channel), channel)
	}
	ready := make(chan struct{})
	for i := range addrs {
		addrs[i] = newFallbackTestServer(t, func(args []string) string {
			<-ready
			switch args[0] {
			case "hello":
				return "%0\r\n"
			case "ssubscribe":
				if i == 0 {
					wrongNode.Add(1)
					return fmt.Sprintf("-MOVED %d %s\r\n", slot, addrs[1])
				}
				return confirm(args[0], args[1])
			case "subscribe":
				return confirm(args[0], args[1])
			}
			return "+OK\r\n"
		})
	}
	close(ready)
	client := NewClusterClient(&ClusterOptions{
		Protocol:                 3,
		MaxRedirects:             -1,
		DisableIdentity:          true,
		MaintNotificationsConfig: &maintnotifications.Config{Mode: maintnotifications.ModeDisabled},
		ClusterSlots: func(context.Context) ([]ClusterSlot, error) {
			return []ClusterSlot{
				{Start: 0, End: slot - 1, Nodes: []ClusterNode{{Addr: addrs[0]}}},
				{Start: slot, End: slot, Nodes: []ClusterNode{{Addr: addrs[1]}}},
				{Start: slot + 1, End: 16383, Nodes: []ClusterNode{{Addr: addrs[0]}}},
			}, nil
		},
	})
	defer client.Close()
	pubsub := client.Subscribe(ctx, "sport")
	defer pubsub.Close()
	if err := pubsub.SSubscribe(ctx, "news"); err != nil {
		t.Fatal(err)
	}

	for range 10 {
		msg, _ := pubsub.ReceiveTimeout(ctx, time.Second)
		if sub, ok := msg.(*Subscription); ok && sub.Kind == "ssubscribe" {
			if n := wrongNode.Load(); n != 1 {
				t.Fatalf("the other node got %d SSUBSCRIBE commands, want 1", n)
			}
			return
		}
	}
	t.Fatal("the shard channel was never subscribed")
}

// A context that ends during the backoff must not leave a healthy connection
// without the subscription.
func TestClusterSSubscribeRedirectCanceled(t *testing.T) {
	l := newRedirectLoop(t, 3, 300*time.Millisecond)
	pubsub := l.client.SSubscribe(context.Background(), "news")
	defer pubsub.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if msg, err := pubsub.Receive(ctx); err == nil {
		t.Fatalf("received %v, want an error", msg)
	}

	l.settled.Store(true)
	msg, err := pubsub.ReceiveTimeout(context.Background(), 2*time.Second)
	if sub, ok := msg.(*Subscription); err != nil || !ok || sub.Kind != "ssubscribe" {
		t.Fatalf("received %v, %v; want the confirmation", msg, err)
	}
}

// Two nodes that redirect to each other must not cause a reconnect storm. The
// confirmation of the classic channel arrives between the redirects.
func TestClusterSSubscribeRedirectLoop(t *testing.T) {
	ctx := context.Background()
	l := newRedirectLoop(t, 3, 0)
	pubsub := l.client.Subscribe(ctx, "sport")
	defer pubsub.Close()
	if err := pubsub.SSubscribe(ctx, "news"); err != nil {
		t.Fatal(err)
	}

	moved := 0
	for start := time.Now(); time.Since(start) < 500*time.Millisecond; {
		if _, err := pubsub.ReceiveTimeout(ctx, time.Second); err != nil {
			if _, ok := IsMovedError(err); !ok {
				t.Fatal(err)
			}
			moved++
		}
	}
	if moved == 0 {
		t.Error("the MOVED error was never returned")
	}
	if n := l.subscribes.Load(); n > 50 {
		t.Errorf("subscribed %d times in 500ms, want a backoff", n)
	}
}
