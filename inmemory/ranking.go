package inmemory

import (
	"math"
	"time"

	cache "github.com/champ-isaac/layer1-cache-connector"
)

const samples = 5

func (l *limiter) victim(now time.Time, keep *entry) *entry {
	if l.ev != nil {
		return l.ev.Victim(keep)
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
		case e.Expired(now):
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
		return a.Last.Load() < b.Last.Load()
	case cache.RankLFU:
		fa, fb := a.Freq.Load(), b.Freq.Load()
		return fa < fb || fa == fb && a.Last.Load() < b.Last.Load()
	case cache.RankTTL:
		return a.Expires.Before(b.Expires)
	}
	return false
}

func (c *Client) touch(e *entry) {
	switch c.lim.spec.Rank {
	case cache.RankLFU:
		if f := e.Freq.Load(); f < math.MaxUint32 {
			e.Freq.CompareAndSwap(f, f+1)
		}
		fallthrough
	case cache.RankLRU:
		c.stamp(e)
	case cache.RankLocal:
		c.lim.ev.Hit(e)
	}
}

// stamp gives e the current recency, which is the number of writes so far.
// Only a write advances c.tick, under the write lock. A read just copies it, so
// readers share no counter they must write to, and the reads that happen
// between two writes tie. That is approximate LRU: recency ties are broken per
// write interval.
func (c *Client) stamp(e *entry) {
	if t := c.tick.Load(); e.Last.Load() != t {
		e.Last.Store(t)
	}
}
