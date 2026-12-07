package tests

import (
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	cache "github.com/champ-isaac/layer1-cache-connector"
	"github.com/champ-isaac/layer1-cache-connector/inmemory"
)

// BenchmarkClientGetParallel times Client.Get from every CPU on a small hot
// set. Client.Get returns a string, so it allocates nothing, and the time left
// is the lock and the read bookkeeping. Run it with -cpu 1,4,N: an ns/op that
// rises with the CPU count means readers contend. The cachetest GetHitParallel
// case cannot show that, because its 1 KiB copy per Get makes it allocator-bound.
func BenchmarkClientGetParallel(b *testing.B) {
	for _, tc := range []struct {
		name string
		opts []inmemory.Option
	}{
		{"Unlimited", nil},
		{"AllKeysLRU", []inmemory.Option{inmemory.WithMaxMemory(1 << 30), inmemory.WithEvictionPolicy(cache.AllKeysLRU)}},
		{"LRU", []inmemory.Option{inmemory.WithMaxMemory(1 << 30), inmemory.WithEvictionPolicy(cache.LRU)}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			c := inmemory.New(append([]inmemory.Option{inmemory.WithCleanupInterval(time.Hour)}, tc.opts...)...)
			b.Cleanup(func() { _ = c.Close() })
			keys := make([]string, 128)
			for i := range keys {
				keys[i] = "k" + strconv.Itoa(i)
				c.Set(keys[i], "value", 0)
			}
			var next atomic.Int64
			b.ReportAllocs()
			b.ResetTimer()
			b.RunParallel(func(pb *testing.PB) {
				i := int(next.Add(1)) * 97
				for pb.Next() {
					if v, ok := c.Get(keys[i%len(keys)]); !ok || v != "value" {
						b.Errorf("Get(%q) = %q, %v", keys[i%len(keys)], v, ok)
						return
					}
					i++
				}
			})
		})
	}
}
