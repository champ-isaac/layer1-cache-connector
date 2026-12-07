package inmemory

import (
	"fmt"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/core"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/lfu"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	cache "github.com/champ-isaac/layer1-cache-connector"
)

// Every key here is 7 bytes and every value "v", so an entry counts 72 bytes
// and a cache of n*agingSlot bytes holds n of them.
const agingSlot = 7 + 1 + entryOverhead

func newAgingCache(t *testing.T, n int, p cache.EvictionPolicy) (*Client, *fakeClock) {
	t.Helper()
	return newLimited(t, int64(n)*agingSlot, p)
}

func agingKey(i int) string { return fmt.Sprintf("k%06d", i) }

func agingHas(c *Client, key string) bool { return slices.Contains(resident(c), key) }

// writes stores "v" under each key. A Get is a use, so the callers check what is
// left with resident and has, which do not read.
func agingWrites(t *testing.T, c *Client, keys ...string) {
	t.Helper()
	for _, k := range keys {
		set(t, c, k, "v", 0)
	}
}

func TestLFUAgingKeepsAFrequentlyUsedKeyOverARarelyUsedOne(t *testing.T) {
	c, _ := newAgingCache(t, 3, cache.LFUAging)
	agingWrites(t, c, "hot0000", "rare000", "fill000")
	hits(c, "hot0000", "hot0000", "hot0000", "hot0000", "hot0000")

	agingWrites(t, c, agingKey(1))
	assert.Equal(t, []string{"fill000", "hot0000", agingKey(1)}, resident(c), "the key written first and never read is the one to go")
	for i := 2; i < 50; i++ {
		agingWrites(t, c, agingKey(i))
		require.True(t, agingHas(c, "hot0000"), "write %d: a key that is read often is not evicted for new keys", i)
	}
}

// The hot key is read four times, so its count is 5. Each aging halves it, 5 to
// 2 to 1, so it takes the second aging before the key stops leading the keys
// that were written once. Plain lfu never ages, and keeps the key.
func TestLFUAgingForgetsAKeyThatWasHotBeforeAFlood(t *testing.T) {
	// flood returns the number of writes, the hot key's own write included, after
	// which the hot key was gone, or 0 if it was never evicted in 3 intervals.
	flood := func(p cache.EvictionPolicy) int {
		c, _ := newAgingCache(t, 3, p)
		agingWrites(t, c, "hot0000")
		hits(c, "hot0000", "hot0000", "hot0000", "hot0000")
		for i := 1; i <= 3*lfu.AgingInterval; i++ {
			agingWrites(t, c, agingKey(i))
			if !agingHas(c, "hot0000") {
				return 1 + i
			}
		}
		return 0
	}

	gone := flood(cache.LFUAging)
	require.NotZero(t, gone, "the hot key was never aged out")
	assert.GreaterOrEqual(t, gone, 2*lfu.AgingInterval, "one aging leaves the key ahead of the new keys")
	assert.LessOrEqual(t, gone, 3*lfu.AgingInterval, "two agings are enough to fade it")
	assert.Zero(t, flood(cache.LFU), "without aging the same flood never evicts it")
}

// An overwrite is a write, so a cache that only sees overwrites still ages.
// Here the one key that is rewritten stays far ahead whatever its age, and the
// keys that fade are the ones that nothing touches.
func TestLFUAgingCountsOverwritesAsWrites(t *testing.T) {
	run := func(p cache.EvictionPolicy) *Client {
		c, _ := newAgingCache(t, 3, p)
		agingWrites(t, c, "hot0000")
		hits(c, "hot0000", "hot0000", "hot0000", "hot0000")
		agingWrites(t, c, "busy000", "idle000")
		for range 3 * lfu.AgingInterval {
			agingWrites(t, c, "busy000")
		}
		agingWrites(t, c, agingKey(1), agingKey(2))
		return c
	}

	aged := run(cache.LFUAging)
	assert.Equal(t, []string{"busy000", agingKey(1), agingKey(2)}, resident(aged), "idle went first, then the hot key, whose count had faded to 1")
	plain := run(cache.LFU)
	assert.Equal(t, []string{"busy000", "hot0000", agingKey(2)}, resident(plain), "without aging the hot key outlasts the new key")
}

func TestLFUAgingAtTheLimit(t *testing.T) {
	t.Run("a large entry evicts the lowest keys until it fits", func(t *testing.T) {
		c, _ := newAgingCache(t, 4, cache.LFUAging)
		agingWrites(t, c, "aaaaaaa", "bbbbbbb", "ccccccc", "ddddddd")
		hits(c, "aaaaaaa", "aaaaaaa", "bbbbbbb")
		two := strings.Repeat("v", 2*agingSlot-7-entryOverhead)
		require.NoError(t, c.TrySet("big0000", two, 0))
		assert.Equal(t, []string{"aaaaaaa", "bbbbbbb", "big0000"}, resident(c), "c and d, the keys used least, made room for two slots")
	})

	t.Run("an entry over the whole limit is refused and nothing is evicted", func(t *testing.T) {
		c, _ := newAgingCache(t, 3, cache.LFUAging)
		agingWrites(t, c, "aaaaaaa", "bbbbbbb", "ccccccc")
		err := c.TrySet("huge000", strings.Repeat("v", 3*agingSlot), 0)
		require.ErrorIs(t, err, cache.ErrOutOfMemory)
		assert.Equal(t, []string{"aaaaaaa", "bbbbbbb", "ccccccc"}, resident(c))
	})

	t.Run("a write that replaces a key never evicts that key", func(t *testing.T) {
		c, _ := newAgingCache(t, 2, cache.LFUAging)
		agingWrites(t, c, "aaaaaaa", "bbbbbbb")
		hits(c, "bbbbbbb", "bbbbbbb", "bbbbbbb")
		two := strings.Repeat("v", 2*agingSlot-7-entryOverhead)
		require.NoError(t, c.TrySet("aaaaaaa", two, 0), "a is the least used key, and still not the one to go")
		assert.Equal(t, []string{"aaaaaaa"}, resident(c), "b, the more used key, made room for the bigger a")
		v, ok := c.Get("aaaaaaa")
		require.True(t, ok)
		assert.Equal(t, two, v)
	})

	t.Run("an expired key goes before a live one, however often it was used", func(t *testing.T) {
		c, clk := newAgingCache(t, 3, cache.LFUAging)
		set(t, c, "stale00", "v", time.Second)
		hits(c, "stale00", "stale00", "stale00", "stale00", "stale00")
		agingWrites(t, c, "bbbbbbb", "ccccccc")
		clk.t = clk.t.Add(2 * time.Second)
		agingWrites(t, c, "ddddddd")
		assert.Equal(t, []string{"bbbbbbb", "ccccccc", "ddddddd"}, resident(c), "the expired key made room, so no live key was evicted")
	})

	t.Run("a full cache keeps taking writes and stays inside max_memory", func(t *testing.T) {
		c, _ := newAgingCache(t, 5, cache.LFUAging)
		for i := range 2*lfu.AgingInterval + 100 {
			agingWrites(t, c, agingKey(i%40))
			if i%1000 == 0 {
				require.LessOrEqual(t, len(resident(c)), 5, "write %d", i)
			}
		}
		assert.Len(t, resident(c), 5)
		require.NoError(t, invariants(c))
	})
}

// The policy keeps its books sound through many agings: one list per count in
// ascending order, every key in the list of its own count, and nothing lost or
// listed twice when lists are joined.
func TestLFUAgingKeepsItsBooksThroughManyAgings(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 13))
	c, _ := newAgingCache(t, 6, cache.LFUAging)
	written := 0
	for step := 0; written < 4*lfu.AgingInterval; step++ {
		key := agingKey(r.IntN(10))
		switch op := r.IntN(10); {
		case op < 5:
			require.NoError(t, c.TrySet(key, "v", 0), "step %d", step)
			written++
		case op < 9:
			c.Get(key)
		default:
			c.Delete(key)
		}
		if step%7 == 0 {
			require.NoError(t, evictorBooks(c), "step %d", step)
			require.NoError(t, invariants(c), "step %d", step)
		}
	}
}

// The aging fires on the lfu.AgingInterval-th write, counting new keys and
// overwrites alike, so it can be placed exactly. Three keys are written first
// (3 writes), then "busy" is overwritten n times, then two new keys, P and Q,
// are written. The cache holds 3 keys. "hot" has been used once, so its count
// is 2, and the filler's is 1.
//
// If the aging has fired before P, hot's count has dropped to 1 and it ties
// with the keys written after it. P evicts the filler, and Q then evicts hot,
// the oldest of the tied. If it has not, hot still outranks P, so Q evicts P.
// An aging that fires during P or Q itself is not seen, because a write picks
// its victim before it counts. So hot is gone exactly when the aging fired
// within the first 3+n writes, that is when n >= lfu.AgingInterval-3.
//
// A policy that counts an overwrite twice fires early. At n = interval-4 it has
// already aged hot, and the first case below fails. One that counts too few, or
// never, still holds hot at n = interval-3, and the second case fails.
func TestLFUAgingFiresAfterExactlyTheIntervalOfOverwrites(t *testing.T) {
	probe := func(n int) []string {
		c, _ := newAgingCache(t, 3, cache.LFUAging)
		agingWrites(t, c, "hot0000")
		hits(c, "hot0000")
		agingWrites(t, c, "busy000", "fill000")
		for range n {
			agingWrites(t, c, "busy000")
		}
		agingWrites(t, c, agingKey(1), agingKey(2))
		return resident(c)
	}

	t.Run("one write short of the interval, hot is still ahead", func(t *testing.T) {
		assert.Equal(t, []string{"busy000", "hot0000", agingKey(2)}, probe(lfu.AgingInterval-4))
	})
	t.Run("on the interval, hot has faded and is the one to go", func(t *testing.T) {
		assert.Equal(t, []string{"busy000", agingKey(1), agingKey(2)}, probe(lfu.AgingInterval-3))
	})
}

// walkLFUAging is walkLFU for the aging policy, whose keys keep no count of
// their own. A key must reach the bucket it sits in by following the links that
// joins leave behind, and a bucket in the chain must not itself have been joined
// into another.
func walkLFUAging(a *lfu.AgingEv) ([]*entry, error) {
	var out []*entry
	var prev *core.Bucket
	buckets := 0
	for b := a.Low; b != nil; b = b.Higher {
		switch {
		case b.Lower != prev:
			return nil, fmt.Errorf("bucket %d has the wrong lower link", b.Freq)
		case prev != nil && b.Freq <= prev.Freq:
			return nil, fmt.Errorf("bucket %d follows bucket %d", b.Freq, prev.Freq)
		case a.Buckets[b.Freq] != b:
			return nil, fmt.Errorf("bucket %d is not in the index", b.Freq)
		case b.Q.N == 0:
			return nil, fmt.Errorf("bucket %d is empty but still linked", b.Freq)
		case b.Into != nil:
			return nil, fmt.Errorf("bucket %d is linked in the chain and also joined into another", b.Freq)
		}
		es, err := walkList(&b.Q)
		if err != nil {
			return nil, err
		}
		for _, e := range es {
			root := e.Bucket
			for hops := 0; root != nil && root.Into != nil; hops++ {
				if hops > len(a.Buckets)+len(es)+1<<16 {
					return nil, fmt.Errorf("%q: the links of joined buckets form a loop", e.Key)
				}
				root = root.Into
			}
			if root != b {
				return nil, fmt.Errorf("%q sits in bucket %d but reaches another bucket", e.Key, b.Freq)
			}
		}
		out = append(out, es...)
		prev = b
		buckets++
	}
	if buckets != len(a.Buckets) {
		return nil, fmt.Errorf("the chain has %d buckets, the index %d", buckets, len(a.Buckets))
	}
	return out, nil
}

// Aging works on a bucket and not on its keys, so a key whose bucket was joined
// into another by an aging still points at the old bucket until it is used. Two
// keys are left alone through three agings, so each of their buckets has been
// joined. One is then read and the other deleted, and the books must hold.
// The count of the read key must be that of its new bucket: read once after the
// agings it is above the keys written next, which it would not be if the read
// had been counted from the wrong bucket.
func TestLFUAgingAKeyLeftAloneThroughAgingsCanStillBeReadAndDeleted(t *testing.T) {
	c, _ := newAgingCache(t, 4, cache.LFUAging)
	agingWrites(t, c, "hotA000", "hotB000")
	hits(c, "hotA000", "hotA000", "hotA000", "hotA000", "hotB000", "hotB000", "hotB000", "hotB000")
	agingWrites(t, c, "busy000", "fill000")
	for range 3 * lfu.AgingInterval {
		agingWrites(t, c, "busy000")
	}
	require.NoError(t, evictorBooks(c))

	hits(c, "hotA000")
	c.Delete("hotB000")
	require.NoError(t, evictorBooks(c))
	require.NoError(t, invariants(c))

	agingWrites(t, c, agingKey(1), agingKey(2), agingKey(3))
	assert.Equal(t, []string{"busy000", "hotA000", agingKey(2), agingKey(3)}, resident(c),
		"fill went first and then the first new key, and hotA, read once after the agings, stayed ahead of them")
	require.NoError(t, evictorBooks(c))
}
