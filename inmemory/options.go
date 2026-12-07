package inmemory

import (
	"time"

	cache "github.com/champ-isaac/layer1-cache-connector"
)

type Option func(*Client)

// WithCleanupInterval sets how often the background janitor removes expired
// entries. A zero or negative d is ignored and the default of one minute stays,
// because time.NewTicker panics on a non-positive interval. Expired entries are
// never returned by Get whatever the interval is.
func WithCleanupInterval(d time.Duration) Option {
	return func(c *Client) {
		if d > 0 {
			c.interval = d
		}
	}
}

// WithMaxMemory caps the accounted size of all entries at n bytes. An entry
// counts len(key) + len(value) + 180 bytes. That is an estimate of the size the
// cache accounts for, not of the process RSS. A zero or negative n is ignored
// and memory stays unlimited, the default of New. The factory behind
// cache.Open applies cache.DefaultMaxMemory instead. With a limit and no
// WithEvictionPolicy the policy is noeviction, as in Redis.
func WithMaxMemory(n int64) Option {
	return func(c *Client) {
		if n > 0 {
			c.limiter().max = n
		}
	}
}

// WithEvictionPolicy sets how keys are evicted when a write does not fit under
// WithMaxMemory, and has no effect without it. An invalid policy is ignored.
// Victims are sampled as in Redis: up to five candidates, all of them when the
// pool has five or fewer, and the best one by the policy's rank. An expired
// candidate always goes first. Recency is approximate: it is the number of
// writes before a key's last use, so keys used between the same two writes tie,
// and a read does not advance any shared counter. A key used after a write is
// more recent than a key whose last use was before it. LFU counts every Get
// and write of a key and never ages the count, and breaks ties by that
// recency. A volatile policy evicts only keys that have a ttl, never falls
// back to the others, and rejects the write when no key has one.
//
// A local policy (cache.FIFO, cache.LRU, cache.Clock, cache.Sieve, cache.LFU,
// cache.LFUAging, cache.SLRU, cache.TwoQ, cache.S3FIFO, cache.ARC) is exact and
// does not sample. It evicts any key. Expired keys are reclaimed before it
// evicts a live one.
func WithEvictionPolicy(p cache.EvictionPolicy) Option {
	return func(c *Client) {
		if p.Valid() {
			l := c.limiter()
			l.spec = p.Spec()
			l.ev = newEvictor(p, l)
			l.an, _ = l.ev.(announcer)
			l.rs, _ = l.ev.(resizer)
		}
	}
}
