package redis

import (
	"strconv"
	"testing"
)

// benchBarrierRegistrations returns the client's write registrations so far
// (-1 when the client has no built-in cache).
func benchBarrierRegistrations(c *Client) int64 {
	lc, ok := c.csc.(*LocalCache)
	if !ok {
		return -1
	}
	return int64(lc.barrier.registrations())
}

// BenchmarkCSCWriteBarrier measures one registration plus release against a
// full default-size cache (10000 entries).
func BenchmarkCSCWriteBarrier(b *testing.B) {
	c := NewLocalCache(CacheConfig{MaxEntries: 10000})
	for i := 0; i < 10000; i++ {
		k := "cached:" + strconv.Itoa(i)
		token, _ := c.Reserve("get|"+k, []string{barrierTestPrefix + k})
		c.FulfillOwned("get|"+k, token, 0, []byte("v"))
	}
	keys := make([]string, 4096)
	for i := range keys {
		keys[i] = "uncached:" + strconv.Itoa(i)
	}
	b.Run("uncached-key", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			c.writeBegin(barrierTestPrefix, keys[i%len(keys):i%len(keys)+1], 0).release()
		}
	})
	b.Run("uncached-key/parallel", func(b *testing.B) {
		b.ReportAllocs()
		b.RunParallel(func(pb *testing.PB) {
			i := 0
			for pb.Next() {
				i++
				c.writeBegin(barrierTestPrefix, keys[i%len(keys):i%len(keys)+1], 0).release()
			}
		})
	})
	b.Run("classify+register/SET", func(b *testing.B) {
		view := defaultCommandMetadataView()
		cmd := NewStatusCmd(nil, "set", "uncached:1", "v")
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			var buf [cscBarrierInline]string
			ks, _ := cscWriteKeys(view, cmd, buf[:0])
			c.writeBegin(barrierTestPrefix, ks, 0).release()
		}
	})
}
