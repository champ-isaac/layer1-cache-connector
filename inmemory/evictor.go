package inmemory

import (
	cache "github.com/champ-isaac/layer1-cache-connector"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/arc"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/clock"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/fifo"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/lfu"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/lru"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/s3fifo"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/sieve"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/slru"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/twoQ"
)

// evictor is one exact eviction algorithm. The limiter calls it under
// Client.mu and keeps its own all and volatile lists in step, so an evictor only
// orders keys. add, remove and victim run under the write lock. hit runs under
// the read lock when a Get finds a key, so several hits can run at once and hit
// must be safe for that. remove is called once for every key that leaves the
// cache, whatever the reason: a Delete, a sweep, an eviction or a reclaim.
type evictor interface {
	// Add is called once for a key that is new, after it is stored.
	Add(e *entry)
	// Hit is called for a Get that finds the key and for an overwrite of it.
	Hit(e *entry)
	Remove(e *entry)
	// Victim returns the key to evict next, never keep, or nil when there is
	// none. It may change the evictor's own state, as the clock hand does, but
	// it does not remove the key. The limiter does that through remove.
	Victim(keep *entry) *entry
}

// An evictor may also implement these two. The limiter finds them once, when
// the policy is set.
type (
	// announcer hears the key of a write that is about to add a new key, before
	// any key is evicted for it. ARC needs it, because which list it evicts from
	// depends on whether the key was recently evicted.
	announcer interface{ Announce(key string) }
	// resizer hears that a key already in the cache was overwritten. delta is the
	// change in bytes, zero when the value kept its size, and e.size is already
	// the new size. A policy that keeps a byte count per list adjusts it here, and
	// one that counts writes counts this one.
	resizer interface{ Resized(e *entry, delta int64) }
)

func newEvictor(p cache.EvictionPolicy, l *limiter) evictor {
	switch p {
	case cache.LFU:
		return &lfu.Ev{}
	case cache.LFUAging:
		return &lfu.AgingEv{}
	case cache.SLRU:
		return &slru.Ev{Limit: &l.max}
	case cache.TwoQ:
		return &twoQ.Ev{Limit: &l.max}
	case cache.S3FIFO:
		return &s3fifo.Ev{Limit: &l.max}
	case cache.ARC:
		return &arc.Ev{Limit: &l.max}
	case cache.FIFO:
		return &fifo.Ev{}
	case cache.LRU:
		return &lru.Ev{}
	case cache.Clock:
		return &clock.Ev{}
	case cache.Sieve:
		return &sieve.Ev{}
	}
	return nil
}
