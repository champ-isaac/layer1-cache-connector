package inmemory

import (
	"context"
	"testing"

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
