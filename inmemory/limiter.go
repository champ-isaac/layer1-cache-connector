package inmemory

import (
	"math/rand/v2"
	"time"

	cache "github.com/champ-isaac/layer1-cache-connector"
)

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

func (c *Client) limiter() *limiter {
	if c.lim == nil {
		c.lim = &limiter{spec: cache.NoEviction.Spec(), intn: rand.IntN} // #nosec G404 -- eviction sampling, not security
	}
	return c.lim
}

func (l *limiter) unlink(e *entry) {
	if e == nil {
		return
	}
	l.used -= e.Size
	if l.ev != nil {
		l.ev.Remove(e)
	}
	l.all = swapDelete(l.all, e.Pos, posOf)
	if !e.Expires.IsZero() {
		l.volatile = swapDelete(l.volatile, e.Vpos, vposOf)
	}
}

func swapDelete(s []*entry, i int, at func(*entry) *int) []*entry {
	last := len(s) - 1
	s[i] = s[last]
	*at(s[i]) = i
	s[last] = nil
	return s[:last]
}

func posOf(e *entry) *int { return &e.Pos }

func vposOf(e *entry) *int { return &e.Vpos }
