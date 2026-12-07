package inmemory

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	cache "github.com/champ-isaac/layer1-cache-connector"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/lfu"
)

// Two keys of two bytes each, and two value sizes. An entry costs
// len(key)+len(value)+entryOverhead, so a small entry costs flSmallSize, two of
// them fill the limit flMax, and a big one costs flMax and fills it alone. The
// limit and the big value are derived from entryOverhead, not written as
// numbers: a number goes stale when entryOverhead changes, and then every write
// is rejected for being larger than the limit and the check passes on nothing.
// TestFormalLimitedWrites also fails if a policy never accepts a write.
const (
	flKeys   = 2
	flKeyLen = 2
	flSmall  = 1
	flNOps   = 16
	flMaxLen = 5

	flSmallSize = flKeyLen + flSmall + entryOverhead
	flMax       = 2 * flSmallSize
	flBig       = flMax - flKeyLen - entryOverhead
)

var flPolicies = []cache.EvictionPolicy{cache.NoEviction, cache.AllKeysLRU, cache.VolatileLRU, cache.FIFO, cache.LRU, cache.Clock, cache.Sieve, cache.LFU, cache.LFUAging, cache.SLRU, cache.TwoQ, cache.S3FIFO, cache.ARC}

type flSlot struct {
	present  bool
	big      bool
	ttl      bool
	deadline int
}

type flRef struct {
	slots [flKeys]flSlot
	now   int
}

func (r *flRef) live(k int) bool {
	s := r.slots[k]
	return s.present && (!s.ttl || r.now < s.deadline)
}

func (r *flRef) size(k int) int {
	if r.slots[k].big {
		return flKeyLen + flBig + entryOverhead
	}
	return flKeyLen + flSmall + entryOverhead
}

func flOpName(op int) string {
	switch {
	case op < 12:
		k, ttl, big := op/6, (op/2)%3, op%2 == 1
		size := "small"
		if big {
			size = "big"
		}
		return fmt.Sprintf("set(k%d, %s, ttl=%ds)", k, size, ttl)
	case op < 14:
		return fmt.Sprintf("delete(k%d)", op-12)
	case op == 14:
		return "tick1s"
	}
	return "sweep"
}

// accepts is the spec of a write: it is taken when the entry fits once every
// key that the policy may evict is gone, and a live key it may not evict stays.
func (r *flRef) accepts(p cache.EvictionPolicy, k int, big bool) bool {
	size := flKeyLen + flSmall + entryOverhead
	if big {
		size = flKeyLen + flBig + entryOverhead
	}
	spec := p.Spec()
	kept := 0
	for o := 0; o < flKeys; o++ {
		if o == k || !r.live(o) {
			continue
		}
		if !spec.Evictable(r.slots[o].ttl) {
			kept += r.size(o)
		}
	}
	return kept+size <= flMax
}

func TestFormalLimitedWrites(t *testing.T) {
	for _, p := range flPolicies {
		t.Run(string(p), func(t *testing.T) {
			t.Parallel()
			flRun(t, p)
		})
	}
}

func flRun(t *testing.T, p cache.EvictionPolicy) {
	var clockSecs int
	var agingStart [3]*lfu.AgingEv
	if p == cache.LFUAging {
		for k := range agingStart {
			agingStart[k] = new(lfu.AgingEv)
			for i := 0; i < lfu.AgingInterval-1-k; i++ {
				agingStart[k].Resized(nil, 0)
			}
		}
	}
	c := New(WithCleanupInterval(time.Hour))
	defer func() { go func() { _ = c.Close() }() }()
	c.now = func() time.Time { return time.Unix(1000+int64(clockSecs), 0) }

	total, accepted, rejected := 0, 0, 0
	for length := 1; length <= flMaxLen; length++ {
		span := 1
		for i := 0; i < length; i++ {
			span *= flNOps
		}
		for n := 0; n < span; n++ {
			total++
			c.mu.Lock()
			clear(c.data)
			c.lim = nil
			WithMaxMemory(flMax)(c)
			WithEvictionPolicy(p)(c)
			// lfu-aging ages once per lfu.AgingInterval writes, far more than a
			// sequence holds. Start its write counter just below the interval so the
			// aging runs inside the sequence, at the 1st, 2nd or 3rd accepted write by
			// turns. By the 2nd write the Get after step 1 has given the first key a
			// higher count than the new one, so the aging then merges two lists.
			// The counter is unexported in package lfu, so the policy is replaced by a
			// copy of one whose counter was advanced through Resized. Each copy is
			// new: nothing but the counter has been touched.
			if a, ok := c.lim.ev.(*lfu.AgingEv); ok {
				*a = *agingStart[n%3]
			}
			c.mu.Unlock()
			clockSecs = 0
			var r flRef
			var trace []string
			rest := n
			for step := 0; step < length; step++ {
				op := rest % flNOps
				rest /= flNOps
				trace = append(trace, flOpName(op))
				fail := func(msg string) {
					t.Fatalf("%s: after %s: %s", p, strings.Join(trace, ", "), msg)
				}
				written := -1
				switch {
				case op < 12:
					k, ttl, big := op/6, (op/2)%3, op%2 == 1
					value := strings.Repeat("v", flSmall)
					if big {
						value = strings.Repeat("v", flBig)
					}
					want := r.accepts(p, k, big)
					err := c.TrySet(fmt.Sprintf("k%d", k), value, time.Duration(ttl)*time.Second)
					if err == nil {
						accepted++
					} else {
						rejected++
					}
					switch {
					case err == nil && !want:
						fail(fmt.Sprintf("TrySet(k%d) was accepted, but it does not fit next to the keys the policy may not evict", k))
					case err != nil && want:
						fail(fmt.Sprintf("TrySet(k%d) = %v, but it fits once the keys the policy may evict are gone", k, err))
					case err != nil && !errors.Is(err, cache.ErrOutOfMemory):
						fail(fmt.Sprintf("TrySet(k%d) = %v, want an error that wraps ErrOutOfMemory", k, err))
					case err == nil:
						r.slots[k] = flSlot{present: true, big: big, ttl: ttl > 0, deadline: r.now + ttl}
					}
					written = k
				case op < 14:
					c.Delete(fmt.Sprintf("k%d", op-12))
					r.slots[op-12] = flSlot{}
				case op == 14:
					clockSecs++
					r.now++
				default:
					c.sweep()
				}
				if msg := flCompare(c, &r, p, written, op < 12); msg != "" {
					fail(msg)
				}
				if msg := flInvariants(c, &r, op == 15); msg != "" {
					fail(msg)
				}
			}
		}
	}
	// A check that accepts no write, or that never rejects one under noeviction,
	// compares the code with a spec on a cache it never fills. That is a pass on
	// nothing, so it is a failure.
	if accepted == 0 || p == cache.NoEviction && rejected == 0 {
		t.Fatalf("%s: %d writes accepted and %d rejected in %d sequences, so the check does not exercise the limit. Re-derive flMax and flBig from entryOverhead", p, accepted, rejected, total)
	}
	t.Logf("%s: checked %d operation sequences of length 1 to %d over %d operations (%d writes accepted, %d rejected)", p, total, flMaxLen, flNOps, accepted, rejected)
}

// flCompare reads every key. A hit must be live and the value last stored. A
// live key may be missing only when a write evicted it, and then it is gone for
// good: the reference forgets it.
func flCompare(c *Client, r *flRef, p cache.EvictionPolicy, written int, wasSet bool) string {
	for k := 0; k < flKeys; k++ {
		key := fmt.Sprintf("k%d", k)
		got, ok := c.Get(key)
		s := r.slots[k]
		switch {
		case ok && !r.live(k):
			return fmt.Sprintf("Get(%s) = %d bytes, true but the entry should be gone", key, len(got))
		case ok && len(got) != flValueLen(s.big):
			return fmt.Sprintf("Get(%s) holds %d bytes, but the value stored there is %d bytes", key, len(got), flValueLen(s.big))
		case !ok && r.live(k):
			if !wasSet || k == written || !p.Spec().Evictable(s.ttl) {
				return fmt.Sprintf("Get(%s) is missing, but the live value was not evicted by this step and the policy may not evict it", key)
			}
			r.slots[k] = flSlot{}
		}
	}
	return ""
}

func flValueLen(big bool) int {
	if big {
		return flBig
	}
	return flSmall
}

func flInvariants(c *Client, r *flRef, swept bool) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	l := c.lim
	var used int64
	ttls := 0
	if len(l.all) != len(c.data) {
		return fmt.Sprintf("the limiter lists %d keys but the cache holds %d", len(l.all), len(c.data))
	}
	for key, e := range c.data {
		if e.Key != key || e.Pos >= len(l.all) || l.all[e.Pos] != e {
			return fmt.Sprintf("the entry %s is not at its place in the list of all keys", key)
		}
		if e.Size != int64(len(key)+len(e.Value))+entryOverhead {
			return fmt.Sprintf("the entry %s is accounted as %d bytes but holds %d", key, e.Size, len(key)+len(e.Value)+entryOverhead)
		}
		if !e.Expires.IsZero() {
			ttls++
			if e.Vpos >= len(l.volatile) || l.volatile[e.Vpos] != e {
				return fmt.Sprintf("the entry %s has a ttl but is not at its place in the list of keys with a ttl", key)
			}
		}
		used += e.Size
	}
	switch {
	case len(l.volatile) != ttls:
		return fmt.Sprintf("the list of keys with a ttl holds %d but %d entries have one", len(l.volatile), ttls)
	case used != l.used:
		return fmt.Sprintf("the entries add up to %d bytes but the limiter counts %d", used, l.used)
	case l.used > l.max:
		return fmt.Sprintf("the cache holds %d bytes over its limit of %d", l.used, l.max)
	}
	if swept {
		for k := 0; k < flKeys; k++ {
			if _, held := c.data[fmt.Sprintf("k%d", k)]; held && !r.live(k) {
				return fmt.Sprintf("sweep left the expired entry k%d in memory", k)
			}
		}
	}
	return ""
}
