package inmemory

import (
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/clock"
	"testing"

	"github.com/stretchr/testify/require"

	cache "github.com/champ-isaac/layer1-cache-connector"
)

// The cache holds three entries. The ring is shown from the hand, a star marks
// a key that was read since the hand last passed. A new key goes in just behind
// the hand.
//
//	set a b c        hand a: a b c
//	get a            a* b c
//	set d            the hand clears a and moves on, b has no mark and goes
//	                 hand c: c a d
//	set e            c has no mark and goes
//	                 hand a: a d e
//	get a, get d     a* d* e
//	set f            the hand clears a, clears d, e has no mark and goes
//	                 hand a: a d f
//	get a, d, f      a* d* f*
//	set g            the hand clears a, d and f, comes round to a and a goes
//	                 hand d: d f g
func TestClockGivesAReadKeyASecondChance(t *testing.T) {
	c, _ := newLimited(t, 3*unit, cache.Clock)
	put(t, c, "a", "a")
	put(t, c, "b", "a", "b")
	put(t, c, "c", "a", "b", "c")
	hits(c, "a")
	put(t, c, "d", "a", "c", "d")
	put(t, c, "e", "a", "d", "e")
	hits(c, "a", "d")
	put(t, c, "f", "a", "d", "f")
	hits(c, "a", "d", "f")
	put(t, c, "g", "d", "f", "g")
	require.NoError(t, evictorBooks(c))
	require.Equal(t, "d", c.lim.ev.(*clock.Ev).Hand.Key, "the hand rests on the key after the one evicted")
}

// With no key read, the hand takes the keys in the order they were stored, as
// FIFO does.
func TestClockWithoutReadsIsFIFO(t *testing.T) {
	c, _ := newLimited(t, 3*unit, cache.Clock)
	put(t, c, "a", "a")
	put(t, c, "b", "a", "b")
	put(t, c, "c", "a", "b", "c")
	put(t, c, "d", "b", "c", "d")
	put(t, c, "e", "c", "d", "e")
	put(t, c, "f", "d", "e", "f")
	require.NoError(t, evictorBooks(c))
}
