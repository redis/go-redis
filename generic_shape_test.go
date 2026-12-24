package redis

import (
	"runtime"
	"testing"
	"time"
)

func TestAPPointer(t *testing.T) {
	var p apPointer
	a, b := &AutoPipeliner{}, &AutoPipeliner{}

	if p.Load() != nil {
		t.Fatal("zero value: want nil")
	}
	p.Store(a)
	if p.Load() != a {
		t.Fatal("Load after Store: want a")
	}
	if p.CompareAndSwap(b, nil) {
		t.Fatal("CompareAndSwap with wrong old value: want false")
	}
	if !p.CompareAndSwap(a, b) || p.Load() != b {
		t.Fatal("CompareAndSwap(a, b): want true and b stored")
	}
	if old := p.Swap(nil); old != b || p.Load() != nil {
		t.Fatal("Swap(nil): want b returned and nil stored")
	}
}

func TestWeakClient(t *testing.T) {
	if (weakClient{}).Value() != nil {
		t.Fatal("zero value: want nil")
	}
	if makeWeakClient(&Client{}).Value() != nil {
		t.Fatal("client without selfRef: want nil")
	}

	c := NewClient(&Options{Addr: "127.0.0.1:1"})
	w := makeWeakClient(c)
	runtime.GC()
	runtime.GC()
	if w.Value() != c {
		t.Fatal("live client: weak pointer must resolve to it")
	}

	clone := c.WithTimeout(time.Second)
	if clone.selfRef == c.selfRef || clone.selfRef.c != clone {
		t.Fatal("WithTimeout: clone must get its own selfRef")
	}
	_ = clone.Close()
	_ = c.Close()
	runtime.KeepAlive(c)

	// A collected client clears the weak pointer.
	w = makeWeakClient(NewClient(&Options{Addr: "127.0.0.1:1"}))
	for i := 0; i < 20 && w.Value() != nil; i++ {
		runtime.GC()
		time.Sleep(10 * time.Millisecond)
	}
	if w.Value() != nil {
		t.Fatal("dropped client: weak pointer must clear")
	}
}

// cscClientWeak must resolve to the owner Client while it is alive, on the
// owner and on a WithTimeout clone, so closeCanonical calls Client.Close.
func TestCSCClientWeakResolvesToOwner(t *testing.T) {
	client := NewClient(&Options{
		Protocol:        3,
		ClientSideCache: NewLocalCache(CacheConfig{MaxEntries: 8}),
	})
	t.Cleanup(func() { _ = client.Close() })
	clone := client.WithTimeout(time.Second)

	runtime.GC()
	runtime.GC()
	if got := client.baseClient.cscClientWeak.Value(); got != client {
		t.Fatalf("owner cscClientWeak = %p, want %p", got, client)
	}
	if got := clone.baseClient.cscClientWeak.Value(); got != client {
		t.Fatalf("clone cscClientWeak = %p, want owner %p", got, client)
	}
	runtime.KeepAlive(clone)
}

func TestNewFailoverClientSetsSelfRef(t *testing.T) {
	c := NewFailoverClient(&FailoverOptions{MasterName: "m", SentinelAddrs: []string{"127.0.0.1:1"}})
	defer c.Close()
	if c.selfRef == nil || c.selfRef.c != c {
		t.Fatal("NewFailoverClient: want selfRef pointing to the client")
	}
}

func TestWeakClusterClient(t *testing.T) {
	if (weakClusterClient{}).Value() != nil {
		t.Fatal("zero value: want nil")
	}
	if makeWeakClusterClient(&ClusterClient{}).Value() != nil {
		t.Fatal("client without selfRef: want nil")
	}

	c := &ClusterClient{}
	c.selfRef = &clusterClientRef{c: c}
	w := makeWeakClusterClient(c)
	runtime.GC()
	runtime.GC()
	if w.Value() != c {
		t.Fatal("live cluster client: weak pointer must resolve to it")
	}
	runtime.KeepAlive(c)

	// A collected client clears the weak pointer.
	w = func() weakClusterClient {
		c := &ClusterClient{}
		c.selfRef = &clusterClientRef{c: c}
		return makeWeakClusterClient(c)
	}()
	for i := 0; i < 20 && w.Value() != nil; i++ {
		runtime.GC()
		time.Sleep(10 * time.Millisecond)
	}
	if w.Value() != nil {
		t.Fatal("dropped cluster client: weak pointer must clear")
	}
}

func TestNewClusterClientSetsSelfRef(t *testing.T) {
	c := NewClusterClient(&ClusterOptions{Addrs: []string{"127.0.0.1:1"}})
	defer c.Close()
	if c.selfRef == nil || c.selfRef.c != c {
		t.Fatal("NewClusterClient: want selfRef pointing to the client")
	}
}
