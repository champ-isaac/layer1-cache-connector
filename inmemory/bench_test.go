package inmemory

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	cache "github.com/champ-isaac/layer1-cache-connector"
	"github.com/champ-isaac/layer1-cache-connector/cachetest"
)

// BenchmarkCache runs the shared backend benchmarks twice: on New(), which has
// no limit, and on what cache.Open("inmemory:") returns, a cache limited to
// cache.DefaultMaxMemory with allkeys-lru. The second is what a consumer gets
// from the factory, and its reads and writes do extra bookkeeping.
func BenchmarkCache(b *testing.B) {
	b.Run("Unlimited", func(b *testing.B) {
		cachetest.Bench(b, func(b *testing.B) cache.Cache {
			c := NewCache(New())
			b.Cleanup(func() { _ = c.Close() })
			return c
		})
	})
	b.Run("Default", func(b *testing.B) {
		cachetest.Bench(b, func(b *testing.B) cache.Cache {
			c, err := cache.Open(context.Background(), "inmemory:")
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = c.Close() })
			if l := c.(adapter).client.lim; l == nil || l.max != cache.DefaultMaxMemory() || l.spec != cache.BuiltinEvictionPolicy.Spec() {
				b.Fatal("the factory cache is not the default limited cache, so this case would time the wrong code")
			}
			return c
		})
	})
}

// BenchmarkClientGetParallel times Client.Get from every CPU on a small hot
// set. Client.Get returns a string, so it allocates nothing, and the time left
// is the lock and the read bookkeeping. Run it with -cpu 1,4,N: an ns/op that
// rises with the CPU count means readers contend. The cachetest GetHitParallel
// case cannot show that, because its 1 KiB copy per Get makes it allocator-bound.
func BenchmarkClientGetParallel(b *testing.B) {
	for _, tc := range []struct {
		name string
		opts []Option
	}{
		{"Unlimited", nil},
		{"AllKeysLRU", []Option{WithMaxMemory(1 << 30), WithEvictionPolicy(cache.AllKeysLRU)}},
		{"LRU", []Option{WithMaxMemory(1 << 30), WithEvictionPolicy(cache.LRU)}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			c := New(append([]Option{WithCleanupInterval(time.Hour)}, tc.opts...)...)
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
