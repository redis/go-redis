package redis

import (
	"sync/atomic"
	"unsafe"
	"weak"
)

// Do not instantiate generic types such as atomic.Pointer[T] or weak.Pointer[T]
// with T = Client, ClusterClient, AutoPipeliner, or any other struct that embeds
// cmdable. The compiler then builds the instantiation again in every package
// that imports go-redis, with a wrapper for each promoted command method, which
// adds megabytes to each importer's archive (golang/go#56718, issue #4468).
// scripts/check-import-archive-size.sh checks this in CI. Use the types below.

// apPointer is an atomic *AutoPipeliner with the method set of
// atomic.Pointer[AutoPipeliner].
type apPointer struct {
	_ noCopy
	p unsafe.Pointer
}

func (x *apPointer) Load() *AutoPipeliner {
	return (*AutoPipeliner)(atomic.LoadPointer(&x.p))
}

func (x *apPointer) Store(v *AutoPipeliner) {
	atomic.StorePointer(&x.p, unsafe.Pointer(v))
}

func (x *apPointer) Swap(v *AutoPipeliner) *AutoPipeliner {
	return (*AutoPipeliner)(atomic.SwapPointer(&x.p, unsafe.Pointer(v)))
}

func (x *apPointer) CompareAndSwap(old, v *AutoPipeliner) bool {
	return atomic.CompareAndSwapPointer(&x.p, unsafe.Pointer(old), unsafe.Pointer(v))
}

// noCopy makes go vet's copylocks check report copies, like the noCopy field
// in sync/atomic types.
type noCopy struct{}

func (*noCopy) Lock()   {}
func (*noCopy) Unlock() {}

// clientRef is the target of weak pointers to a Client. The Client holds its
// clientRef in selfRef, so the clientRef lives exactly as long as the Client.
type clientRef struct{ c *Client }

// weakClient is a weak pointer to a Client.
type weakClient struct{ p weak.Pointer[clientRef] }

// makeWeakClient returns a weak pointer to c. It returns a nil weak pointer if
// c has no selfRef.
func makeWeakClient(c *Client) weakClient {
	if c == nil || c.selfRef == nil {
		return weakClient{}
	}
	return weakClient{p: weak.Make(c.selfRef)}
}

// Value returns the Client, or nil if it was collected.
func (w weakClient) Value() *Client {
	if r := w.p.Value(); r != nil {
		return r.c
	}
	return nil
}
