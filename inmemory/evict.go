package inmemory

import (
	"fmt"
	"math"
	"math/rand/v2"
	"time"

	cache "github.com/champ-isaac/layer1-cache-connector"
)

const (
	// entryStructBytes is what one entry costs on the heap. unsafe.Sizeof(entry{})
	// is 128 bytes, which is exactly the allocator's 128 byte size class. It was
	// 120 before entry.bucket was added, and that field used the 8 bytes the class
	// had to spare. There is none left: a test fails when the struct outgrows
	// this, because the next size class is 144 bytes. Raise it, and entryOverhead
	// with it, when that happens.
	entryStructBytes = 128

	// entryOverhead is the bytes counted for a key on top of len(key)+len(value),
	// an estimate and not an exact size. It was derived on Go 1.26, 64-bit, from:
	//   entryStructBytes  the entry. The lists of a local policy run through
	//                     entry.prev and entry.next, so a key has no list element
	//                     of its own.
	//   44                its slot in Client.data, a map[string]*entry. A slot is
	//                     25 bytes when full (a 16 byte key header, an 8 byte
	//                     pointer, a control byte). A probe measured 35 to 56
	//                     bytes per key as the map grew, 44 on average.
	//   8                 its pointer in limiter.all.
	// Not counted: the pointer in limiter.volatile (8 bytes, only for a key with
	// a ttl), the rounding of the key and value strings to size classes, and the
	// ghost keys of arc, 2q and s3-fifo, which hold no value and are bounded.
	entryOverhead = entryStructBytes + 44 + 8

	samples = 5
)

var never = time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)

type limiter struct {
	max      int64
	used     int64
	spec     cache.PolicySpec
	all      []*entry
	volatile []*entry
	intn     func(int) int

	// ev is set for a local policy (cache.EvictionPolicy.Local) and nil for the
	// eight Redis-style ones, which sample all and volatile instead.
	ev evictor
	an announcer // ev, when it also implements announcer
	rs resizer   // ev, when it also implements resizer

	nextExpiry time.Time
}

// evictor is one exact eviction algorithm. The limiter calls it under
// Client.mu and keeps its own all and volatile lists in step, so an evictor only
// orders keys. add, remove and victim run under the write lock. hit runs under
// the read lock when a Get finds a key, so several hits can run at once and hit
// must be safe for that. remove is called once for every key that leaves the
// cache, whatever the reason: a Delete, a sweep, an eviction or a reclaim.
type evictor interface {
	// add is called once for a key that is new, after it is stored.
	add(e *entry)
	// hit is called for a Get that finds the key and for an overwrite of it.
	hit(e *entry)
	remove(e *entry)
	// victim returns the key to evict next, never keep, or nil when there is
	// none. It may change the evictor's own state, as the clock hand does, but
	// it does not remove the key. The limiter does that through remove.
	victim(keep *entry) *entry
}

// An evictor may also implement these two. The limiter finds them once, when
// the policy is set.
type (
	// announcer hears the key of a write that is about to add a new key, before
	// any key is evicted for it. ARC needs it, because which list it evicts from
	// depends on whether the key was recently evicted.
	announcer interface{ announce(key string) }
	// resizer hears that a key already in the cache was overwritten. delta is the
	// change in bytes, zero when the value kept its size, and e.size is already
	// the new size. A policy that keeps a byte count per list adjusts it here, and
	// one that counts writes counts this one.
	resizer interface{ resized(e *entry, delta int64) }
)

func newEvictor(p cache.EvictionPolicy, l *limiter) evictor {
	switch p {
	case cache.LFU:
		return &lfuEv{}
	case cache.LFUAging:
		return &lfuAgingEv{}
	case cache.SLRU:
		return &slruEv{lim: l}
	case cache.TwoQ:
		return &twoQEv{lim: l}
	case cache.S3FIFO:
		return &s3Ev{lim: l}
	case cache.ARC:
		return &arcEv{lim: l}
	case cache.FIFO:
		return &fifoEv{}
	case cache.LRU:
		return &lruEv{}
	case cache.Clock:
		return &clockEv{}
	case cache.Sieve:
		return &sieveEv{}
	}
	return nil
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

func (c *Client) limiter() *limiter {
	if c.lim == nil {
		c.lim = &limiter{spec: cache.NoEviction.Spec(), intn: rand.IntN} // #nosec G404 -- eviction sampling, not security
	}
	return c.lim
}

func (c *Client) setLimited(key, value string, expires time.Time) error {
	l := c.lim
	size := int64(len(key)+len(value)) + entryOverhead
	if size > l.max {
		return fmt.Errorf("inmemory: an entry of %d bytes is larger than max_memory of %d bytes: %w", size, l.max, cache.ErrOutOfMemory)
	}
	e := c.data[key]
	var old int64
	if e != nil {
		old = e.size
	}
	fresh := e == nil
	if fresh && l.an != nil {
		l.an.announce(key)
	}
	for l.used-old+size > l.max {
		now := c.now()
		if l.ev != nil && c.reclaimExpired(now, e) {
			continue
		}
		v := l.victim(now, e)
		if v == nil && e != nil && e.expired(now) {
			delete(c.data, key)
			l.unlink(e)
			e, old = nil, 0
			continue
		}
		if v == nil && c.reclaimExpired(now, e) {
			continue
		}
		if v == nil {
			why := "no other key has a ttl, which a volatile policy needs to evict"
			if !l.spec.Evictable(true) {
				why = "the policy is noeviction"
			}
			return fmt.Errorf("inmemory: max_memory of %d bytes is full and %s: %w", l.max, why, cache.ErrOutOfMemory)
		}
		delete(c.data, v.key)
		l.unlink(v)
	}
	if e == nil {
		e = &entry{key: key, pos: len(l.all)}
		l.all = append(l.all, e)
		c.data[key] = e
		fresh = true
	}
	had, has := !e.expires.IsZero(), !expires.IsZero()
	switch {
	case has && !had:
		e.vpos = len(l.volatile)
		l.volatile = append(l.volatile, e)
	case had && !has:
		l.volatile = swapDelete(l.volatile, e.vpos, vposOf)
	}
	l.used += size - old
	e.value, e.expires, e.size = value, expires, size
	if !fresh && l.rs != nil {
		l.rs.resized(e, size-old)
	}
	if has && expires.Before(l.nextExpiry) {
		l.nextExpiry = expires
	}
	switch {
	case l.ev == nil:
		c.tick.Add(1)
		c.touch(e)
	case fresh:
		l.ev.add(e)
	default:
		l.ev.hit(e)
	}
	return nil
}

func (c *Client) reclaimExpired(now time.Time, keep *entry) bool {
	l := c.lim
	if now.Before(l.nextExpiry) {
		return false
	}
	freed := false
	next := never
	for i := len(l.volatile) - 1; i >= 0; i-- {
		e := l.volatile[i]
		if e != keep && e.expired(now) {
			delete(c.data, e.key)
			l.unlink(e)
			freed = true
		} else if e.expires.Before(next) {
			next = e.expires
		}
	}
	l.nextExpiry = next
	return freed
}

func (l *limiter) victim(now time.Time, keep *entry) *entry {
	if l.ev != nil {
		return l.ev.victim(keep)
	}
	pool := l.all
	if !l.spec.Evictable(false) {
		pool = l.volatile
	}
	n := len(pool)
	if n == 0 || !l.spec.Evictable(true) {
		return nil
	}
	off := l.intn(n)
	var best *entry
	for i := range min(n, samples) {
		j := (off + i) % n
		if n > samples {
			j = l.intn(n)
			if pool[j] == keep {
				j = (j + 1) % n
			}
		}
		e := pool[j]
		switch {
		case e == keep:
		case e.expired(now):
			return e
		case best == nil || l.better(e, best):
			best = e
		}
	}
	return best
}

func (l *limiter) better(a, b *entry) bool {
	switch l.spec.Rank {
	case cache.RankLRU:
		return a.last.Load() < b.last.Load()
	case cache.RankLFU:
		fa, fb := a.freq.Load(), b.freq.Load()
		return fa < fb || fa == fb && a.last.Load() < b.last.Load()
	case cache.RankTTL:
		return a.expires.Before(b.expires)
	}
	return false
}

func (c *Client) touch(e *entry) {
	switch c.lim.spec.Rank {
	case cache.RankLFU:
		if f := e.freq.Load(); f < math.MaxUint32 {
			e.freq.CompareAndSwap(f, f+1)
		}
		fallthrough
	case cache.RankLRU:
		c.stamp(e)
	case cache.RankLocal:
		c.lim.ev.hit(e)
	}
}

// stamp gives e the current recency, which is the number of writes so far.
// Only a write advances c.tick, under the write lock. A read just copies it, so
// readers share no counter they must write to, and the reads that happen
// between two writes tie. That is approximate LRU: recency ties are broken per
// write interval.
func (c *Client) stamp(e *entry) {
	if t := c.tick.Load(); e.last.Load() != t {
		e.last.Store(t)
	}
}

func (l *limiter) unlink(e *entry) {
	if e == nil {
		return
	}
	l.used -= e.size
	if l.ev != nil {
		l.ev.remove(e)
	}
	l.all = swapDelete(l.all, e.pos, posOf)
	if !e.expires.IsZero() {
		l.volatile = swapDelete(l.volatile, e.vpos, vposOf)
	}
}

func swapDelete(s []*entry, i int, at func(*entry) *int) []*entry {
	last := len(s) - 1
	s[i] = s[last]
	*at(s[i]) = i
	s[last] = nil
	return s[:last]
}

func posOf(e *entry) *int  { return &e.pos }
func vposOf(e *entry) *int { return &e.vpos }
