package inmemory

import (
	"fmt"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/arc"
	"testing"

	"github.com/stretchr/testify/require"

	cache "github.com/champ-isaac/layer1-cache-connector"
)

// The cache holds three entries, 198 bytes. The target p starts at 0 and moves
// in steps of one entry, 66 bytes. T1 and T2 are shown newest first.
//
//	set a b c      T1 [c b a]    T2 []     B1 []   B2 []    p 0
//	get a          a was seen twice. T1 [c b]   T2 [a]
//	set d          T1 is 132 bytes, over p, so its oldest key b goes to B1
//	               T1 [d c]      T2 [a]    B1 [b]
//	set b          b is in B1, so T1 was too small: p grows to 66. T1 is 132, over p,
//	               so c goes to B1. b comes back into T2
//	               T1 [d]        T2 [b a]  B1 [c]           p 66
//	set e          T1 is 66, not over p, so the oldest key of T2 goes: a, to B2
//	               T1 [e d]      T2 [b]    B1 [c]  B2 [a]
//	set a          a is in B2, so T2 was too small: p falls to 0. T1 is 132, over p,
//	               so d goes to B1. a comes back into T2
//	               T1 [e]        T2 [a b]  B1 [d c] B2 []   p 0
//	set c          c is in B1: p grows to 66. T1 is 66, not over p, so the oldest key
//	               of T2 goes: b, to B2. c comes back into T2
//	               T1 [e]        T2 [c a]  B1 [d]   B2 [b]  p 66
//
// The evicted keys are b, c, a, d and b.
func TestARCMovesItsTargetWhenAGhostComesBack(t *testing.T) {
	c, _ := newLimited(t, 3*unit, cache.ARC)
	a := c.lim.ev.(*arc.Ev)
	put(t, c, "a", "a")
	put(t, c, "b", "a", "b")
	put(t, c, "c", "a", "b", "c")
	hits(c, "a")
	put(t, c, "d", "a", "c", "d")
	require.True(t, ghostHas(&a.B1, "b"))
	require.EqualValues(t, 0, a.P)
	put(t, c, "b", "a", "b", "d")
	require.EqualValues(t, unit, a.P, "a ghost in B1 grows p by one entry")
	require.True(t, ghostHas(&a.B1, "c"))
	put(t, c, "e", "b", "d", "e")
	require.True(t, ghostHas(&a.B2, "a"))
	put(t, c, "a", "a", "b", "e")
	require.EqualValues(t, 0, a.P, "a ghost in B2 shrinks p by one entry")
	require.True(t, ghostHas(&a.B1, "d"))
	put(t, c, "c", "a", "c", "e")
	require.EqualValues(t, unit, a.P)
	require.True(t, ghostHas(&a.B2, "b"))
	require.NoError(t, evictorBooks(c))
}

// ARC resists a scan. Keys that were read twice sit in T2, and a stream of keys
// seen once passes through T1 without evicting them.
func TestARCKeepsKeysSeenTwiceThroughAScan(t *testing.T) {
	c, _ := newLimited(t, 4*unit, cache.ARC)
	for _, k := range []string{"h", "i"} {
		set(t, c, k, "v", 0)
		hits(c, k)
	}
	for _, k := range []string{"1", "2", "3", "4", "5", "6", "7", "8"} {
		set(t, c, k, "v", 0)
	}
	got := resident(c)
	require.Contains(t, got, "h")
	require.Contains(t, got, "i")
	require.NoError(t, evictorBooks(c))
}

// REPLACE has a tie rule. When the key being written is a ghost in B2 and T1 is
// exactly at its target, T1 is evicted from, not T2. The setup moves p by hand,
// because reaching it by writes alone takes a long trace.
//
//	set a b c      T1 [c b a]
//	get a, get b   T1 [c]    T2 [b a]
//	p = 66         T1 is at p
//	set d          T1 is not over p, so T2's oldest key a goes to B2
//	               T1 [d c]  T2 [b]    B2 [a]
//	get d          T1 [c]    T2 [d b]
//	p = 132
//	set a          a is in B2, so p falls by one entry to 66, and T1 (66) is exactly at p.
//	               Because a is a ghost in B2, T1 is evicted from: c goes, not b.
func TestARCEvictsT1OnATieWhenTheKeyIsAGhostInB2(t *testing.T) {
	c, _ := newLimited(t, 3*unit, cache.ARC)
	a := c.lim.ev.(*arc.Ev)
	put(t, c, "a", "a")
	put(t, c, "b", "a", "b")
	put(t, c, "c", "a", "b", "c")
	hits(c, "a", "b")
	a.P = unit
	put(t, c, "d", "b", "c", "d")
	require.True(t, ghostHas(&a.B2, "a"))
	hits(c, "d")
	a.P = 2 * unit
	put(t, c, "a", "a", "b", "d")
	require.EqualValues(t, unit, a.P)
	require.True(t, ghostHas(&a.B1, "c"), "c came from T1, so it is a ghost in B1")
	require.NoError(t, evictorBooks(c))
}

// T1 and B1 together never hold more keys than the cache. A scan fills T1, so it
// leaves no room for a ghost in B1, and the keys it pushes out are forgotten.
func TestARCKeepsNoGhostsAfterAPureScan(t *testing.T) {
	c, _ := newLimited(t, 3*unit, cache.ARC)
	a := c.lim.ev.(*arc.Ev)
	for i := range 20 {
		set(t, c, fmt.Sprintf("s%d", i), "v", 0)
		require.Zero(t, a.B1.Len()+a.B2.Len(), "after %d writes of keys seen once", i+1)
	}
}
