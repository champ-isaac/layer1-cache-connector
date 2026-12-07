package inmemory

import (
	"errors"
	"fmt"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/core"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/arc"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/clock"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/fifo"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/ghost"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/lfu"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/lru"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/s3fifo"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/sieve"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/slru"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/twoQ"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	cache "github.com/champ-isaac/layer1-cache-connector"
)

var localPolicies = []cache.EvictionPolicy{
	cache.FIFO, cache.LRU, cache.Clock, cache.Sieve,
	cache.LFU, cache.LFUAging, cache.SLRU, cache.TwoQ, cache.S3FIFO, cache.ARC,
}

// resident lists the keys in the cache, sorted. It does not call Get, because a
// Get is a hit and would change what the policy does next.
func resident(c *Client) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	keys := make([]string, 0, len(c.data))
	for k := range c.data {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// put stores key with the value "v", then checks which keys are left. In a trace
// the key that is no longer there is the one the policy evicted.
func put(t *testing.T, c *Client, key string, want ...string) {
	t.Helper()
	set(t, c, key, "v", 0)
	assert.Equal(t, want, resident(c), "after set %s", key)
}

func hits(c *Client, keys ...string) {
	for _, k := range keys {
		c.Get(k)
	}
}

func walkList(q *core.List) ([]*entry, error) {
	var out []*entry
	var prev *entry
	for e := q.Front; e != nil; e = e.Next {
		if e.Prev != prev {
			return nil, fmt.Errorf("%q.prev is not the key in front of it", e.Key)
		}
		out = append(out, e)
		prev = e
		if len(out) > q.N {
			return nil, fmt.Errorf("the list holds more than its count of %d, it has a cycle", q.N)
		}
	}
	switch {
	case q.Back != prev:
		return nil, fmt.Errorf("back is not the last key of the list")
	case len(out) != q.N:
		return nil, fmt.Errorf("the list holds %d keys, its count is %d", len(out), q.N)
	}
	return out, nil
}

func walkRing(r *clock.Ev) ([]*entry, error) {
	if r.N == 0 {
		if r.Hand != nil {
			return nil, fmt.Errorf("an empty ring has a hand")
		}
		return nil, nil
	}
	var out []*entry
	e := r.Hand
	for range r.N {
		if e == nil || e.Next == nil || e.Next.Prev != e {
			return nil, fmt.Errorf("the ring is broken after %d keys", len(out))
		}
		out = append(out, e)
		e = e.Next
	}
	if e != r.Hand {
		return nil, fmt.Errorf("the ring does not close after %d keys", r.N)
	}
	return out, nil
}

// evictorBooks checks that the policy's own structure holds exactly the keys
// in the map, each once, and that its pointers are sound.
func evictorBooks(c *Client) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var got []*entry
	var err error
	switch ev := c.lim.ev.(type) {
	case *fifo.Ev:
		got, err = walkList(&ev.Q)
	case *lru.Ev:
		got, err = walkList(&ev.Q)
	case *clock.Ev:
		got, err = walkRing(ev)
	case *sieve.Ev:
		got, err = walkList(&ev.Q)
		if err == nil && ev.Hand != nil && !slices.Contains(got, ev.Hand) {
			err = fmt.Errorf("the sieve hand points at a key that is not in the queue")
		}
	case *lfu.Ev:
		got, err = walkLFU(ev)
	case *lfu.AgingEv:
		got, err = walkLFUAging(ev)
	case *slru.Ev:
		var prob, prot []*entry
		if prob, err = walkList(&ev.Prob); err == nil {
			prot, err = walkList(&ev.Prot)
		}
		err = errors.Join(err, segIs(prob, slru.SegProbation, "probation"), segIs(prot, slru.SegProtected, "protected"),
			sizeIs("protSize", ev.ProtSize, prot))
		if ev.ProtSize > ev.ProtCap() {
			err = errors.Join(err, fmt.Errorf("protected holds %d bytes, over its cap of %d", ev.ProtSize, ev.ProtCap()))
		}
		got = append(prob, prot...)
	case *twoQ.Ev:
		var in, am []*entry
		if in, err = walkList(&ev.In); err == nil {
			am, err = walkList(&ev.Am)
		}
		err = errors.Join(err, segIs(in, twoQ.SegIn, "A1in"), segIs(am, twoQ.SegAm, "Am"), sizeIs("inSize", ev.InSize, in),
			ghostOK(c, "A1out", &ev.Out))
		got = append(in, am...)
	case *s3fifo.Ev:
		var small, main []*entry
		if small, err = walkList(&ev.Small); err == nil {
			main, err = walkList(&ev.Main)
		}
		err = errors.Join(err, segIs(small, s3fifo.SegSmall, "small"), segIs(main, s3fifo.SegMain, "main"),
			sizeIs("smallSize", ev.SmallSize, small), ghostOK(c, "ghost", &ev.Ghost))
		for _, e := range append(small, main...) {
			if f := e.Freq.Load(); f > s3fifo.MaxFreq {
				err = errors.Join(err, fmt.Errorf("%q has count %d, over %d", e.Key, f, s3fifo.MaxFreq))
			}
		}
		got = append(small, main...)
	case *arc.Ev:
		var t1, t2 []*entry
		if t1, err = walkList(&ev.T1); err == nil {
			t2, err = walkList(&ev.T2)
		}
		err = errors.Join(err, segIs(t1, arc.SegT1, "T1"), segIs(t2, arc.SegT2, "T2"), sizeIs("t1Size", ev.T1Size, t1),
			ghostOK(c, "B1", &ev.B1), ghostOK(c, "B2", &ev.B2))
		if e := ev.B1.Check(func(k string) bool { return ghostHas(&ev.B2, k) }); e != nil {
			err = errors.Join(err, fmt.Errorf("a ghost in B1 is also in B2: %w", e))
		}
		if ev.P < 0 || ev.P > *ev.Limit {
			err = errors.Join(err, fmt.Errorf("p is %d, outside 0 to %d", ev.P, *ev.Limit))
		}
		got = append(t1, t2...)
	default:
		return fmt.Errorf("the limiter has no local evictor: %T", ev)
	}
	if err != nil {
		return err
	}
	seen := map[*entry]bool{}
	for _, e := range got {
		if seen[e] {
			return fmt.Errorf("%q is listed twice", e.Key)
		}
		seen[e] = true
		if c.data[e.Key] != e {
			return fmt.Errorf("%q is listed but is not in the map", e.Key)
		}
	}
	if len(got) != len(c.data) {
		return fmt.Errorf("the policy lists %d keys, the map holds %d", len(got), len(c.data))
	}
	return nil
}

func ghostHas(g *ghost.Queue, key string) bool {
	_, ok := g.Size(key)
	return ok
}

func segIs(es []*entry, seg uint8, name string) error {
	for _, e := range es {
		if e.Seg != seg {
			return fmt.Errorf("%q is on the %s list but is marked seg %d", e.Key, name, e.Seg)
		}
	}
	return nil
}

func sizeIs(name string, got int64, es []*entry) error {
	var sum int64
	for _, e := range es {
		sum += e.Size
	}
	if got != sum {
		return fmt.Errorf("%s is %d, the keys on the list add up to %d", name, got, sum)
	}
	return nil
}

// ghostOK checks a ghost list against itself and against the cache. A ghost is
// a key that left the cache, so it must not also be in the map.
func ghostOK(c *Client, name string, g *ghost.Queue) error {
	if err := g.Check(func(k string) bool { _, ok := c.data[k]; return ok }); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	return nil
}

func walkLFU(l *lfu.Ev) ([]*entry, error) {
	var out []*entry
	var prev *core.Bucket
	buckets := 0
	for b := l.Low; b != nil; b = b.Higher {
		switch {
		case b.Lower != prev:
			return nil, fmt.Errorf("bucket %d has the wrong lower link", b.Freq)
		case prev != nil && b.Freq <= prev.Freq:
			return nil, fmt.Errorf("bucket %d follows bucket %d", b.Freq, prev.Freq)
		case l.Buckets[b.Freq] != b:
			return nil, fmt.Errorf("bucket %d is not in the index", b.Freq)
		case b.Q.N == 0:
			return nil, fmt.Errorf("bucket %d is empty but still linked", b.Freq)
		}
		es, err := walkList(&b.Q)
		if err != nil {
			return nil, err
		}
		for _, e := range es {
			if e.Freq.Load() != b.Freq {
				return nil, fmt.Errorf("%q has count %d but sits in bucket %d", e.Key, e.Freq.Load(), b.Freq)
			}
		}
		out = append(out, es...)
		prev = b
		buckets++
	}
	if buckets != len(l.Buckets) {
		return nil, fmt.Errorf("the chain has %d buckets, the index %d", buckets, len(l.Buckets))
	}
	return out, nil
}

func ghostLen(ev evictor) int {
	switch ev := ev.(type) {
	case *twoQ.Ev:
		return ev.Out.Len()
	case *s3fifo.Ev:
		return ev.Ghost.Len()
	case *arc.Ev:
		return ev.B1.Len() + ev.B2.Len()
	}
	return 0
}

// A scan of keys that are never seen again must not make the ghost lists grow
// without a bound. A ghost holds no value, but it holds a key.
func TestGhostListsStayBounded(t *testing.T) {
	for _, p := range []cache.EvictionPolicy{cache.TwoQ, cache.S3FIFO, cache.ARC} {
		t.Run(string(p), func(t *testing.T) {
			c, _ := newLimited(t, 3*unit, p)
			for i := range 500 {
				set(t, c, fmt.Sprintf("s%d", i), "v", 0)
				if i%7 == 0 {
					hits(c, fmt.Sprintf("s%d", i-1))
				}
				require.LessOrEqual(t, ghostLen(c.lim.ev), 2*3, "after %d writes", i+1)
			}
			require.NoError(t, evictorBooks(c))
		})
	}
}

func TestLocalPoliciesAreLocalAndExact(t *testing.T) {
	for _, p := range localPolicies {
		c, _ := newLimited(t, 3*unit, p)
		assert.True(t, p.Local(), p)
		assert.NotNil(t, c.lim.ev, "%s runs through an evictor", p)
	}
	for _, p := range evicting {
		c, _ := newLimited(t, 3*unit, p)
		assert.Nil(t, c.lim.ev, "%s keeps the sampled path", p)
	}
}

// Every local policy keeps the same books under any mix of writes, reads,
// deletes, sweeps and clock steps: the policy lists the keys in the map and
// nothing else, the byte count is exact, and a write is refused only when it is
// bigger than the whole limit, since every key may be evicted.
func TestLocalPoliciesKeepTheirBooksUnderRandomOperations(t *testing.T) {
	ttls := []time.Duration{0, -time.Second, time.Second, 5 * time.Second, time.Hour}
	const max = 8 * unit
	for i, p := range localPolicies {
		t.Run(string(p), func(t *testing.T) {
			r := rand.New(rand.NewPCG(uint64(i), 11))
			c, clk := newLimited(t, max, p)
			for step := range 4000 {
				key := fmt.Sprintf("k%d", r.IntN(12))
				switch op := r.IntN(10); {
				case op < 5:
					value := strings.Repeat("v", r.IntN(3*unit))
					before, had := c.Get(key)
					err := c.TrySet(key, value, ttls[r.IntN(len(ttls))])
					if int64(len(key)+len(value))+entryOverhead > max {
						require.ErrorIs(t, err, cache.ErrOutOfMemory, "step %d: an entry over the limit", step)
						after, ok := c.Get(key)
						require.Equal(t, had, ok, "step %d: a refused write changed %s", step, key)
						require.Equal(t, before, after, "step %d: a refused write changed %s", step, key)
						break
					}
					require.NoError(t, err, "step %d: every key may be evicted, so an entry that fits alone is taken", step)
					got, ok := c.Get(key)
					require.True(t, ok, "step %d: %s missing after a TrySet", step, key)
					require.Equal(t, value, got)
				case op < 7:
					c.Get(key)
				case op < 8:
					c.Delete(key)
					_, ok := c.Get(key)
					require.False(t, ok)
				case op < 9:
					c.sweep()
				default:
					clk.t = clk.t.Add(time.Duration(r.IntN(3)) * time.Second)
				}
				require.NoError(t, invariants(c), "step %d", step)
				require.NoError(t, evictorBooks(c), "step %d", step)
			}
		})
	}
}

// A write that replaces a key needs room for the new value, and it may evict
// any other key. It must not evict the key it is replacing, even when that key
// is the one the policy would pick first. In all four policies a is the first
// pick here, so b is the one that goes.
func TestLocalPoliciesNeverEvictTheKeyBeingOverwritten(t *testing.T) {
	for _, p := range localPolicies {
		t.Run(string(p), func(t *testing.T) {
			c, _ := newLimited(t, 3*unit, p)
			put(t, c, "a", "a")
			put(t, c, "b", "a", "b")
			put(t, c, "c", "a", "b", "c")
			big := strings.Repeat("w", 2*unit-entryOverhead-4) // 1+len+entryOverhead = 2*unit-3 bytes, so one other key has to go
			set(t, c, "a", big, 0)
			assert.Equal(t, []string{"a", "c"}, resident(c), "b went, a stayed")
			v, ok := c.Get("a")
			assert.True(t, ok)
			assert.Equal(t, big, v)
			require.NoError(t, evictorBooks(c))
		})
	}
}

// An expired key is dead weight. A write that needs room takes it before it
// evicts a live key, whatever the policy would have picked.
func TestLocalPoliciesReclaimExpiredKeysBeforeEvictingLiveOnes(t *testing.T) {
	for _, p := range localPolicies {
		t.Run(string(p), func(t *testing.T) {
			c, clk := newLimited(t, 3*unit, p)
			set(t, c, "a", "v", 0)
			set(t, c, "b", "v", time.Second)
			set(t, c, "c", "v", 0)
			clk.t = clk.t.Add(2 * time.Second)
			put(t, c, "d", "a", "c", "d")
			require.NoError(t, evictorBooks(c))
		})
	}
}

// Every local policy accepts a Delete of a key at any position and goes on.
func TestLocalPoliciesSurviveDeletingAnyKey(t *testing.T) {
	keys := []string{"a", "b", "c"}
	for _, p := range localPolicies {
		for _, gone := range keys {
			t.Run(string(p)+"/delete-"+gone, func(t *testing.T) {
				c, _ := newLimited(t, 3*unit, p)
				for _, k := range keys {
					set(t, c, k, "v", 0)
				}
				hits(c, "a", "c")
				c.Delete(gone)
				require.NoError(t, evictorBooks(c))
				set(t, c, "x", "v", 0)
				set(t, c, "y", "v", 0)
				assert.Len(t, resident(c), 3)
				require.NoError(t, evictorBooks(c))
				require.NoError(t, invariants(c))
			})
		}
	}
}

// The race detector turns a data race on the policy's lists or marks into a
// failure, so this test is meant for go test -race. Readers, writers, deleters
// and the sweep run together, and the books must still balance at the end.
func TestLocalPoliciesConcurrentAccess(t *testing.T) {
	for _, p := range localPolicies {
		t.Run(string(p), func(t *testing.T) {
			c, _ := newLimited(t, 6*unit, p)
			var wg sync.WaitGroup
			for w := range 4 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					r := rand.New(rand.NewPCG(uint64(w), 3))
					for range 2000 {
						k := fmt.Sprintf("k%d", r.IntN(10))
						if r.IntN(4) == 0 {
							c.Delete(k)
							continue
						}
						ttl := time.Duration(r.IntN(2)) * time.Hour
						_ = c.TrySet(k, strings.Repeat("v", r.IntN(unit)), ttl)
					}
				}()
			}
			for rd := range 4 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					r := rand.New(rand.NewPCG(uint64(rd), 5))
					for range 4000 {
						c.Get(fmt.Sprintf("k%d", r.IntN(10)))
					}
				}()
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 200 {
					c.sweep()
				}
			}()
			wg.Wait()
			require.NoError(t, invariants(c))
			require.NoError(t, evictorBooks(c))
		})
	}
}
