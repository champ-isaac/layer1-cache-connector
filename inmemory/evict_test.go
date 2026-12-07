package inmemory

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	cache "github.com/champ-isaac/layer1-cache-connector"
)

const unit = 1 + 1 + entryOverhead

var evicting = []cache.EvictionPolicy{
	cache.AllKeysLRU, cache.AllKeysLFU, cache.AllKeysRandom,
	cache.VolatileLRU, cache.VolatileLFU, cache.VolatileRandom, cache.VolatileTTL,
}

var volatilePolicies = []cache.EvictionPolicy{cache.VolatileLRU, cache.VolatileLFU, cache.VolatileRandom, cache.VolatileTTL}

func newLimited(t *testing.T, max int64, p cache.EvictionPolicy) (*Client, *fakeClock) {
	t.Helper()
	clk := &fakeClock{t: time.Unix(1000, 0)}
	c := New(func(c *Client) { c.now = clk.now }, WithCleanupInterval(time.Hour), WithMaxMemory(max), WithEvictionPolicy(p))
	t.Cleanup(func() { _ = c.Close() })
	return c, clk
}

func set(t *testing.T, c *Client, key, value string, ttl time.Duration) {
	t.Helper()
	require.NoError(t, c.TrySet(key, value, ttl), "TrySet(%q)", key)
}

func values(c *Client, keys ...string) map[string]string {
	got := map[string]string{}
	for _, k := range keys {
		if v, ok := c.Get(k); ok {
			got[k] = v
		}
	}
	return got
}

func alive(c *Client, keys ...string) []string {
	var got []string
	for _, k := range keys {
		if _, ok := c.Get(k); ok {
			got = append(got, k)
		}
	}
	return got
}

func eachOffset(t *testing.T, p cache.EvictionPolicy, max int64, run func(t *testing.T, c *Client, clk *fakeClock)) {
	for off := range samples {
		t.Run(fmt.Sprintf("offset%d", off), func(t *testing.T) {
			c, clk := newLimited(t, max, p)
			c.lim.intn = func(n int) int { return off % n }
			run(t, c, clk)
		})
	}
}

func TestNoEvictionRejectsAndKeepsEveryKey(t *testing.T) {
	c, _ := newLimited(t, 3*unit+1, cache.NoEviction)
	set(t, c, "a", "xx", 0)
	set(t, c, "b", "x", time.Hour)
	set(t, c, "c", "x", 0)

	err := c.TrySet("d", "x", 0)
	require.ErrorIs(t, err, cache.ErrOutOfMemory)
	assert.Contains(t, err.Error(), "noeviction")
	assert.Equal(t, map[string]string{"a": "xx", "b": "x", "c": "x"}, values(c, "a", "b", "c", "d"))

	set(t, c, "a", "yy", 0)
	set(t, c, "a", "y", 0)
	set(t, c, "a", "zz", 0)
	require.ErrorIs(t, c.TrySet("a", "zzz", 0), cache.ErrOutOfMemory)
	assert.Equal(t, map[string]string{"a": "zz", "b": "x", "c": "x"}, values(c, "a", "b", "c", "d"))

	c.Delete("b")
	set(t, c, "d", "x", 0)
	assert.Equal(t, map[string]string{"a": "zz", "c": "x", "d": "x"}, values(c, "a", "b", "c", "d"))
}

// Recency is approximate: it is the number of writes before a key's last use,
// so keys used between the same two writes tie. These tests pin the order across
// writes exactly, and for a tie they only say which keys must survive.

func TestAllKeysLRUEvictsLeastRecentlyUsed(t *testing.T) {
	eachOffset(t, cache.AllKeysLRU, 5*unit, func(t *testing.T, c *Client, _ *fakeClock) {
		for _, k := range []string{"a", "b", "c", "d", "e"} {
			set(t, c, k, "x", 0)
		}
		c.Get("a")
		c.Get("c")
		set(t, c, "f", "x", 0)
		set(t, c, "g", "x", 0)
		set(t, c, "h", "x", 0)
		got := alive(c, "a", "b", "c", "d", "e", "f", "g", "h")
		assert.NotContains(t, got, "b", "never read, and written before e")
		assert.NotContains(t, got, "d", "never read, and written before e")
		assert.Subset(t, got, []string{"f", "g", "h"}, "written after every read")
		assert.Len(t, got, 5, "a, c and e tie as the most recent of the first five, so h evicts one of them")
	})
}

func TestReadsBetweenTwoWritesTieOnRecency(t *testing.T) {
	victim := func(readOrder ...string) string {
		c, _ := newLimited(t, 3*unit, cache.AllKeysLRU)
		c.lim.intn = func(int) int { return 0 }
		for _, k := range []string{"a", "b", "c"} {
			set(t, c, k, "x", 0)
		}
		for _, k := range readOrder {
			c.Get(k)
		}
		set(t, c, "d", "x", 0)
		gone := slices.DeleteFunc([]string{"a", "b", "c"}, func(k string) bool { _, ok := c.Get(k); return ok })
		require.Len(t, gone, 1)
		return gone[0]
	}
	assert.Equal(t, victim("a", "b", "c"), victim("c", "b", "a"), "the order of reads in one window does not pick the victim")
}

func TestAllKeysLFUEvictsLeastFrequentlyUsedThenOldest(t *testing.T) {
	eachOffset(t, cache.AllKeysLFU, 5*unit, func(t *testing.T, c *Client, _ *fakeClock) {
		for _, k := range []string{"a", "b", "c", "d"} {
			set(t, c, k, "x", 0)
			c.Get(k)
			c.Get(k)
		}
		set(t, c, "e", "x", 0)
		set(t, c, "f", "x", 0)
		c.Get("f")
		c.Get("f")
		set(t, c, "g", "x", 0)
		assert.Equal(t, []string{"b", "c", "d", "f", "g"}, alive(c, "a", "b", "c", "d", "e", "f", "g"))
	})
}

func TestVolatileLRUEvictsLeastRecentlyUsedKeyWithTTL(t *testing.T) {
	eachOffset(t, cache.VolatileLRU, 5*unit, func(t *testing.T, c *Client, _ *fakeClock) {
		set(t, c, "p", "x", 0)
		set(t, c, "a", "x", time.Hour)
		set(t, c, "b", "x", time.Hour)
		set(t, c, "c", "x", time.Hour)
		set(t, c, "q", "x", 0)
		c.Get("c")
		c.Get("a")
		set(t, c, "d", "x", time.Hour)
		set(t, c, "e", "x", 0)
		got := alive(c, "p", "q", "a", "b", "c", "d", "e")
		assert.NotContains(t, got, "b", "never read, so the oldest key with a ttl")
		assert.Subset(t, got, []string{"p", "q", "d", "e"}, "keys without a ttl are never evicted, and d is newer than every read")
		assert.Len(t, got, 5, "a and c tie, so e evicts one of them")
	})
}

func TestVolatileLFUEvictsLeastFrequentlyUsedKeyWithTTL(t *testing.T) {
	eachOffset(t, cache.VolatileLFU, 5*unit, func(t *testing.T, c *Client, _ *fakeClock) {
		set(t, c, "p", "x", 0)
		set(t, c, "a", "x", time.Hour)
		set(t, c, "b", "x", time.Hour)
		set(t, c, "c", "x", time.Hour)
		set(t, c, "q", "x", 0)
		for _, k := range []string{"a", "a", "b", "c", "c", "c"} {
			c.Get(k)
		}
		set(t, c, "d", "x", time.Hour)
		set(t, c, "e", "x", 0)
		assert.Equal(t, []string{"p", "q", "a", "c", "e"}, alive(c, "p", "q", "a", "b", "c", "d", "e"))
	})
}

func TestVolatileTTLEvictsEarliestExpiry(t *testing.T) {
	eachOffset(t, cache.VolatileTTL, 5*unit, func(t *testing.T, c *Client, _ *fakeClock) {
		set(t, c, "p", "x", 0)
		set(t, c, "a", "x", 3*time.Hour)
		set(t, c, "b", "x", time.Hour)
		set(t, c, "c", "x", 2*time.Hour)
		set(t, c, "d", "x", 4*time.Hour)
		set(t, c, "e", "x", 0)
		set(t, c, "f", "x", 0)
		assert.Equal(t, []string{"p", "a", "d", "e", "f"}, alive(c, "p", "a", "b", "c", "d", "e", "f"))
	})
}

func TestRandomEvictsExactlyWhatIsNeeded(t *testing.T) {
	big := strings.Repeat("x", 2*unit-entryOverhead-1)
	for _, tc := range []struct {
		policy    cache.EvictionPolicy
		persist   []string
		evictable []string
	}{
		{cache.AllKeysRandom, nil, []string{"a", "b", "c", "d", "e"}},
		{cache.VolatileRandom, []string{"p", "q"}, []string{"a", "b", "c"}},
	} {
		t.Run(string(tc.policy), func(t *testing.T) {
			r := rand.New(rand.NewPCG(1, 2))
			seen := map[string]int{}
			for range 64 {
				c, _ := newLimited(t, 5*unit, tc.policy)
				c.lim.intn = r.IntN
				for _, k := range tc.persist {
					set(t, c, k, "x", 0)
				}
				for _, k := range tc.evictable {
					set(t, c, k, "x", time.Hour)
				}
				set(t, c, "z", big, 0)
				assert.Equal(t, tc.persist, alive(c, tc.persist...))
				left := alive(c, tc.evictable...)
				require.Len(t, left, len(tc.evictable)-2)
				for _, k := range tc.evictable {
					if !slices.Contains(left, k) {
						seen[k]++
					}
				}
				assert.Equal(t, []string{"z"}, alive(c, "z"))
			}
			for _, k := range tc.evictable {
				assert.Positive(t, seen[k], "%s was never the random victim in 64 runs", k)
			}
		})
	}
}

func TestVolatileNeverEvictsKeysWithoutTTL(t *testing.T) {
	for _, p := range volatilePolicies {
		t.Run(string(p), func(t *testing.T) {
			c, _ := newLimited(t, 3*unit, p)
			for _, k := range []string{"p", "q", "r"} {
				set(t, c, k, "x", 0)
			}
			for _, ttl := range []time.Duration{0, time.Hour} {
				err := c.TrySet("n", "x", ttl)
				require.ErrorIs(t, err, cache.ErrOutOfMemory)
				assert.Contains(t, err.Error(), "no other key has a ttl")
			}
			assert.Equal(t, []string{"p", "q", "r"}, alive(c, "p", "q", "r", "n"))

			set(t, c, "q", "y", time.Hour)
			set(t, c, "n", "x", 0)
			assert.Equal(t, []string{"p", "r", "n"}, alive(c, "p", "q", "r", "n"))

			require.ErrorIs(t, c.TrySet("m", "x", time.Hour), cache.ErrOutOfMemory)
			assert.Equal(t, []string{"p", "r", "n"}, alive(c, "p", "q", "r", "n", "m"))
		})
	}
}

func TestExpiredKeyIsEvictedBeforeLiveOnes(t *testing.T) {
	for _, p := range evicting {
		t.Run(string(p), func(t *testing.T) {
			eachOffset(t, p, 3*unit, func(t *testing.T, c *Client, clk *fakeClock) {
				set(t, c, "b", "x", time.Hour)
				set(t, c, "c", "x", time.Hour)
				set(t, c, "a", "x", time.Second)
				for range 3 {
					c.Get("a")
				}
				clk.t = clk.t.Add(2 * time.Second)
				set(t, c, "d", "x", time.Hour)
				assert.Equal(t, []string{"b", "c", "d"}, alive(c, "a", "b", "c", "d"))
			})
		})
	}
}

func TestEvictableRuleEndToEnd(t *testing.T) {
	evictable := map[cache.EvictionPolicy]struct{ withTTL, withoutTTL bool }{
		cache.NoEviction:     {false, false},
		cache.AllKeysLRU:     {true, true},
		cache.AllKeysLFU:     {true, true},
		cache.AllKeysRandom:  {true, true},
		cache.VolatileLRU:    {true, false},
		cache.VolatileLFU:    {true, false},
		cache.VolatileRandom: {true, false},
		cache.VolatileTTL:    {true, false},
		cache.FIFO:           {true, true},
		cache.LRU:            {true, true},
		cache.Clock:          {true, true},
		cache.Sieve:          {true, true},
		cache.LFU:            {true, true},
		cache.LFUAging:       {true, true},
		cache.SLRU:           {true, true},
		cache.TwoQ:           {true, true},
		cache.S3FIFO:         {true, true},
		cache.ARC:            {true, true},
	}
	require.Len(t, evictable, len(cache.EvictionPolicies()))
	for p, want := range evictable {
		for _, ttl := range []time.Duration{0, time.Hour} {
			t.Run(fmt.Sprintf("%s/ttl=%v", p, ttl), func(t *testing.T) {
				c, _ := newLimited(t, 3*unit, p)
				for _, k := range []string{"a", "b", "c"} {
					set(t, c, k, "x", ttl)
				}
				err := c.TrySet("n", "x", 0)
				if ttl > 0 && want.withTTL || ttl == 0 && want.withoutTTL {
					require.NoError(t, err)
					assert.Len(t, alive(c, "a", "b", "c"), 2)
					assert.Equal(t, []string{"n"}, alive(c, "n"))
					return
				}
				require.ErrorIs(t, err, cache.ErrOutOfMemory)
				assert.Equal(t, []string{"a", "b", "c"}, alive(c, "a", "b", "c", "n"))
			})
		}
	}
}

func TestOversizedEntryEvictsNothing(t *testing.T) {
	for _, p := range cache.EvictionPolicies() {
		t.Run(string(p), func(t *testing.T) {
			c, _ := newLimited(t, 3*unit, p)
			set(t, c, "a", "x", 0)
			set(t, c, "b", "x", time.Hour)
			set(t, c, "c", "x", time.Hour)
			huge := strings.Repeat("x", 3*unit)
			for _, key := range []string{"big", "a"} {
				err := c.TrySet(key, huge, time.Hour)
				require.ErrorIs(t, err, cache.ErrOutOfMemory)
				assert.Contains(t, err.Error(), "larger than max_memory")
			}
			assert.Equal(t, map[string]string{"a": "x", "b": "x", "c": "x"}, values(c, "a", "b", "c", "big"))
		})
	}
}

func TestLimitOptions(t *testing.T) {
	huge := strings.Repeat("x", 1<<20)
	for name, opts := range map[string][]Option{
		"zero max":         {WithMaxMemory(0), WithEvictionPolicy(cache.NoEviction)},
		"negative max":     {WithMaxMemory(-1)},
		"policy, no limit": {WithEvictionPolicy(cache.AllKeysLRU)},
	} {
		t.Run(name, func(t *testing.T) {
			c := New(opts...)
			defer func() { _ = c.Close() }()
			require.NoError(t, c.TrySet("k", huge, 0))
			v, ok := c.Get("k")
			assert.True(t, ok)
			assert.Len(t, v, len(huge))
		})
	}

	t.Run("invalid policy stays noeviction", func(t *testing.T) {
		c := New(WithMaxMemory(2*unit), WithEvictionPolicy("lruu"))
		defer func() { _ = c.Close() }()
		set(t, c, "a", "x", 0)
		set(t, c, "b", "x", 0)
		require.ErrorIs(t, c.TrySet("c", "x", 0), cache.ErrOutOfMemory)
	})

	t.Run("policy before limit", func(t *testing.T) {
		c := New(WithEvictionPolicy(cache.AllKeysLRU), WithMaxMemory(2*unit))
		defer func() { _ = c.Close() }()
		set(t, c, "a", "x", 0)
		set(t, c, "b", "x", 0)
		set(t, c, "c", "x", 0)
		assert.Equal(t, []string{"b", "c"}, alive(c, "a", "b", "c"))
	})

	t.Run("Set drops what TrySet rejects", func(t *testing.T) {
		c := New(WithMaxMemory(unit))
		defer func() { _ = c.Close() }()
		c.Set("a", "x", 0)
		c.Set("b", "x", 0)
		c.Set("a", "xx", 0)
		assert.Equal(t, map[string]string{"a": "x"}, values(c, "a", "b"))
	})
}

func invariants(c *Client) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	l := c.lim
	var sum int64
	withTTL := 0
	for k, e := range c.data {
		hasTTL := !e.Expires.IsZero()
		switch {
		case e.Key != k:
			return fmt.Errorf("the entry under %q has key %q", k, e.Key)
		case e.Size != int64(len(k)+len(e.Value)+entryOverhead):
			return fmt.Errorf("%q has size %d, want len(key)+len(value)+entryOverhead = %d", k, e.Size, len(k)+len(e.Value)+entryOverhead)
		case e.Pos >= len(l.all) || l.all[e.Pos] != e:
			return fmt.Errorf("%q is not at all[%d]", k, e.Pos)
		case hasTTL && (e.Vpos >= len(l.volatile) || l.volatile[e.Vpos] != e):
			return fmt.Errorf("%q has a ttl and is not at volatile[%d]", k, e.Vpos)
		}
		sum += e.Size
		if hasTTL {
			withTTL++
		}
	}
	switch {
	case l.used != sum:
		return fmt.Errorf("used is %d, the entries sum to %d", l.used, sum)
	case l.used > l.max:
		return fmt.Errorf("used %d is over max %d", l.used, l.max)
	case len(l.all) != len(c.data):
		return fmt.Errorf("all holds %d entries, the map %d", len(l.all), len(c.data))
	case len(l.volatile) != withTTL:
		return fmt.Errorf("volatile holds %d entries, %d have a ttl", len(l.volatile), withTTL)
	}
	return nil
}

func TestLimiterInvariantsUnderRandomOperations(t *testing.T) {
	ttls := []time.Duration{0, -time.Second, time.Second, 5 * time.Second, time.Hour}
	for i, p := range cache.EvictionPolicies() {
		t.Run(string(p), func(t *testing.T) {
			r := rand.New(rand.NewPCG(uint64(i), 7))
			c, clk := newLimited(t, 8*unit, p)
			c.lim.intn = r.IntN
			for step := range 4000 {
				key := fmt.Sprintf("k%d", r.IntN(12))
				switch op := r.IntN(10); {
				case op < 5:
					value := strings.Repeat("v", r.IntN(3*unit))
					before, had := c.Get(key)
					err := c.TrySet(key, value, ttls[r.IntN(len(ttls))])
					after, ok := c.Get(key)
					if err == nil {
						require.True(t, ok, "step %d: %s missing after a successful TrySet", step, key)
						require.Equal(t, value, after)
						break
					}
					require.ErrorIs(t, err, cache.ErrOutOfMemory, "step %d", step)
					require.Equal(t, had, ok, "step %d: a failed TrySet changed %s", step, key)
					require.Equal(t, before, after, "step %d: a failed TrySet changed %s", step, key)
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
			}
		})
	}
}

func TestLimiterConcurrentAccess(t *testing.T) {
	for _, p := range cache.EvictionPolicies() {
		t.Run(string(p), func(t *testing.T) {
			t.Parallel()
			var secs atomic.Int64
			c := New(func(c *Client) { c.now = func() time.Time { return time.Unix(1000+secs.Load(), 0) } },
				WithCleanupInterval(time.Hour), WithMaxMemory(16*unit), WithEvictionPolicy(p))
			defer func() { _ = c.Close() }()

			var bad atomic.Value
			fail := func(format string, args ...any) { bad.CompareAndSwap(nil, fmt.Sprintf(format, args...)) }
			var wg sync.WaitGroup
			for w := range 8 {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := range 2000 {
						key := fmt.Sprintf("k%d", (i*7+w)%40)
						switch w % 4 {
						case 0, 1:
							ttl := time.Duration(i%3) * time.Second
							if err := c.TrySet(key, key+strings.Repeat("v", i%unit), ttl); err != nil && !errors.Is(err, cache.ErrOutOfMemory) {
								fail("TrySet(%q): %v, want nil or ErrOutOfMemory", key, err)
							}
						case 2:
							if v, ok := c.Get(key); ok && !strings.HasPrefix(v, key+"v") && v != key {
								fail("Get(%q) = %q, a value never stored under it", key, v)
							}
						case 3:
							if i%4 == 0 {
								c.Delete(key)
							} else {
								c.sweep()
							}
							if i%50 == 0 {
								secs.Add(1)
							}
						}
					}
				}()
			}
			wg.Wait()
			if msg, _ := bad.Load().(string); msg != "" {
				t.Fatal(msg)
			}
			require.NoError(t, invariants(c))
		})
	}
}

func stored(c *Client) []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	keys := make([]string, 0, len(c.data))
	for k := range c.data {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func TestNoEvictionReclaimsExpiredKeysBeforeRejecting(t *testing.T) {
	const n = 12
	c, clk := newLimited(t, n*unit, cache.NoEviction)
	var expired []string
	for i := range n {
		k := fmt.Sprintf("%c", 'a'+i)
		expired = append(expired, k)
		set(t, c, k, "x", time.Second)
	}
	require.ErrorIs(t, c.TrySet("z", "x", 0), cache.ErrOutOfMemory, "nothing has expired yet, so the cache is full")
	assert.Equal(t, expired, stored(c))

	clk.t = clk.t.Add(2 * time.Second)
	assert.Equal(t, expired, stored(c), "the janitor has not run, so the expired keys are still stored")

	set(t, c, "z", "xx", 0)
	assert.Equal(t, []string{"z"}, stored(c), "every expired key is reclaimed, not only enough to fit the write")
	assert.Equal(t, map[string]string{"z": "xx"}, values(c, append(expired, "z")...))
	require.NoError(t, invariants(c))
	assert.EqualValues(t, unit+1, c.lim.used)
}

func TestNoEvictionReclaimKeepsLiveKeysAndStillRejectsWhenFull(t *testing.T) {
	c, clk := newLimited(t, 4*unit, cache.NoEviction)
	set(t, c, "l", "x", time.Hour)
	set(t, c, "p", "x", 0)
	set(t, c, "o", "x", time.Second)
	set(t, c, "q", "x", time.Second)
	clk.t = clk.t.Add(2 * time.Second)

	set(t, c, "n", "x", 0)
	assert.Equal(t, []string{"l", "n", "p"}, stored(c))
	require.NoError(t, invariants(c))

	set(t, c, "m", "x", 0)
	err := c.TrySet("k", "x", 0)
	require.ErrorIs(t, err, cache.ErrOutOfMemory, "with nothing expired left, a full noeviction cache rejects")
	assert.Contains(t, err.Error(), "noeviction")
	assert.Equal(t, []string{"l", "m", "n", "p"}, stored(c))
	require.NoError(t, invariants(c))
}

func TestNoEvictionReclaimNeverDropsTheKeyBeingOverwritten(t *testing.T) {
	c, clk := newLimited(t, 2*unit, cache.NoEviction)
	set(t, c, "a", "x", time.Second)
	set(t, c, "b", "x", time.Second)
	clk.t = clk.t.Add(2 * time.Second)

	set(t, c, "a", "xx", 0)
	assert.Equal(t, map[string]string{"a": "xx"}, values(c, "a", "b"))
	assert.Equal(t, []string{"a"}, stored(c))
	require.NoError(t, invariants(c))

	require.ErrorIs(t, c.TrySet("a", strings.Repeat("v", 2*unit), 0), cache.ErrOutOfMemory)
	assert.Equal(t, map[string]string{"a": "xx"}, values(c, "a"), "a failed overwrite keeps the old value")
}

func TestVolatilePoliciesReclaimExpiredKeysBeforeRejecting(t *testing.T) {
	for _, p := range volatilePolicies {
		t.Run(string(p), func(t *testing.T) {
			eachOffset(t, p, 3*unit, func(t *testing.T, c *Client, clk *fakeClock) {
				set(t, c, "p", "x", 0)
				set(t, c, "q", "x", 0)
				set(t, c, "o", "x", time.Second)
				clk.t = clk.t.Add(2 * time.Second)

				set(t, c, "n", "x", 0)
				assert.Equal(t, []string{"n", "p", "q"}, stored(c))
				require.NoError(t, invariants(c))

				err := c.TrySet("m", "x", time.Hour)
				require.ErrorIs(t, err, cache.ErrOutOfMemory)
				assert.Equal(t, []string{"n", "p", "q"}, stored(c), "persistent keys are never evicted")
			})
		})
	}
}

func TestReclaimOnlyHappensWhenNothingIsEvictable(t *testing.T) {
	c, clk := newLimited(t, 4*unit, cache.AllKeysLRU)
	set(t, c, "o", "x", time.Second)
	set(t, c, "a", "x", 0)
	set(t, c, "b", "x", 0)
	set(t, c, "c", "x", 0)
	clk.t = clk.t.Add(2 * time.Second)
	set(t, c, "n", "x", 0)
	assert.Equal(t, []string{"a", "b", "c", "n"}, stored(c), "an allkeys policy still takes the expired key first through its sample")
	require.NoError(t, invariants(c))
}

func TestReclaimSeesKeysThatExpireAfterARejectedScan(t *testing.T) {
	c, clk := newLimited(t, 3*unit, cache.NoEviction)
	set(t, c, "a", "x", time.Hour)
	set(t, c, "b", "x", time.Minute)
	set(t, c, "c", "x", time.Hour)
	require.ErrorIs(t, c.TrySet("z", "x", 0), cache.ErrOutOfMemory)
	require.ErrorIs(t, c.TrySet("z", "x", 0), cache.ErrOutOfMemory, "a second rejection with nothing expired")

	clk.t = clk.t.Add(2 * time.Minute)
	set(t, c, "z", "x", 0)
	assert.Equal(t, []string{"a", "c", "z"}, stored(c))
	require.NoError(t, invariants(c))
}

func TestReclaimSeesAnEarlierTTLWrittenAfterARejectedScan(t *testing.T) {
	c, clk := newLimited(t, 3*unit, cache.NoEviction)
	set(t, c, "a", "x", time.Hour)
	set(t, c, "b", "x", time.Hour)
	set(t, c, "c", "x", time.Hour)
	require.ErrorIs(t, c.TrySet("z", "x", 0), cache.ErrOutOfMemory)

	c.Delete("c")
	set(t, c, "d", "x", time.Second)
	require.ErrorIs(t, c.TrySet("z", "x", 0), cache.ErrOutOfMemory)

	clk.t = clk.t.Add(2 * time.Second)
	set(t, c, "z", "x", 0)
	assert.Equal(t, []string{"a", "b", "z"}, stored(c))
	require.NoError(t, invariants(c))
}

func failOnSampling(t *testing.T, c *Client) {
	t.Helper()
	c.lim.intn = func(int) int {
		t.Fatal("the eviction sampler ran, but the policy has no candidates")
		return 0
	}
}

func TestRejectedWriteSamplesNothingWhenThePolicyHasNoCandidates(t *testing.T) {
	t.Run("noeviction", func(t *testing.T) {
		c, _ := newLimited(t, 4*unit, cache.NoEviction)
		set(t, c, "a", "x", 0)
		set(t, c, "b", "x", time.Hour)
		set(t, c, "c", "x", 0)
		set(t, c, "d", "x", time.Hour)
		failOnSampling(t, c)

		before := c.lim.used
		err := c.TrySet("e", "x", 0)
		require.ErrorIs(t, err, cache.ErrOutOfMemory)
		assert.Contains(t, err.Error(), "noeviction")
		assert.Equal(t, []string{"a", "b", "c", "d"}, stored(c), "no key was evicted")
		assert.Equal(t, before, c.lim.used)
		require.NoError(t, invariants(c))
	})
	for _, p := range volatilePolicies {
		t.Run(string(p)+" with no ttl on any key", func(t *testing.T) {
			c, _ := newLimited(t, 3*unit, p)
			set(t, c, "a", "x", 0)
			set(t, c, "b", "x", 0)
			set(t, c, "c", "x", 0)
			failOnSampling(t, c)

			err := c.TrySet("d", "x", time.Hour)
			require.ErrorIs(t, err, cache.ErrOutOfMemory)
			assert.Equal(t, []string{"a", "b", "c"}, stored(c))
		})
	}
}

func TestRejectedWriteDoesNotScanKeysWhileNothingCanHaveExpired(t *testing.T) {
	c, clk := newLimited(t, 3*unit, cache.NoEviction)
	set(t, c, "a", "x", time.Hour)
	set(t, c, "b", "x", 2*time.Hour)
	set(t, c, "c", "x", 3*time.Hour)
	failOnSampling(t, c)

	require.ErrorIs(t, c.TrySet("z", "x", 0), cache.ErrOutOfMemory)
	assert.Equal(t, clk.t.Add(time.Hour), c.lim.nextExpiry, "the first rejection records the earliest expiry")

	c.data["b"].Expires = clk.t.Add(-time.Second)
	require.ErrorIs(t, c.TrySet("z", "x", 0), cache.ErrOutOfMemory,
		"a second rejection trusts the recorded bound and reads no entry, so it cannot see the tampered one")
	assert.Equal(t, []string{"a", "b", "c"}, stored(c))

	clk.t = clk.t.Add(time.Hour)
	set(t, c, "z", "x", 0)
	assert.Equal(t, []string{"c", "z"}, stored(c), "once the clock reaches the bound the scan runs and reclaims")
}

func TestRejectedOverwriteOfAnExpiredKeyDoesNotPinTheScan(t *testing.T) {
	c, clk := newLimited(t, 4*unit, cache.NoEviction)
	set(t, c, "a", "x", time.Hour)
	set(t, c, "b", "x", time.Hour)
	set(t, c, "c", "x", time.Hour)
	set(t, c, "k", "x", time.Second)
	clk.t = clk.t.Add(2 * time.Second)

	big := strings.Repeat("v", 2*unit)
	require.ErrorIs(t, c.TrySet("k", big, time.Hour), cache.ErrOutOfMemory)
	assert.Equal(t, []string{"a", "b", "c"}, stored(c), "the expired old value of k is dropped, not kept")
	assert.Equal(t, clk.t.Add(time.Hour-2*time.Second), c.lim.nextExpiry,
		"the bound is the earliest live expiry, so the next rejection reads no entry")
	require.NoError(t, invariants(c))

	require.ErrorIs(t, c.TrySet("k", big, time.Hour), cache.ErrOutOfMemory)
	assert.Equal(t, []string{"a", "b", "c"}, stored(c))

	set(t, c, "k", "x", time.Hour)
	assert.Equal(t, []string{"a", "b", "c", "k"}, stored(c), "a write that fits after the drop succeeds")
	require.NoError(t, invariants(c))
}
