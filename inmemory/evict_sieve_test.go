package inmemory

import (
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/sieve"
	"testing"

	"github.com/stretchr/testify/require"

	cache "github.com/champ-isaac/layer1-cache-connector"
)

// The cache holds three entries. The queue is shown from the front, where new
// keys go, to the back. The hand starts at the back and walks to the front. A
// star marks a key that was read since the hand last passed.
//
//	set a b c        c b a      hand at the back
//	get a            c b a*
//	set d            the hand clears a, which stays where it is, and moves on.
//	                 b has no mark and goes. The hand rests on c.
//	                 d c a
//	set e            c has no mark and goes. The hand rests on d.
//	                 e d a
//	get d            e d* a
//	set f            the hand clears d and moves on. e was never read and goes.
//	                 The hand ran off the front, so it is back at the back.
//	                 f d a
//	set g            a has no mark and goes
//	                 g f d
//
// The keys that were never read, b, c and e, went first. The oldest key a
// lasted until its mark was gone. That is the difference from FIFO and CLOCK.
func TestSieveEvictsUnreadKeysAndLeavesReadKeysWhereTheyAre(t *testing.T) {
	c, _ := newLimited(t, 3*unit, cache.Sieve)
	put(t, c, "a", "a")
	put(t, c, "b", "a", "b")
	put(t, c, "c", "a", "b", "c")
	hits(c, "a")
	put(t, c, "d", "a", "c", "d")
	require.Equal(t, "c", c.lim.ev.(*sieve.Ev).Hand.Key, "the hand rests on the key in front of the one evicted")
	put(t, c, "e", "a", "d", "e")
	hits(c, "d")
	put(t, c, "f", "a", "d", "f")
	require.Nil(t, c.lim.ev.(*sieve.Ev).Hand, "the hand ran off the front")
	put(t, c, "g", "d", "f", "g")
	require.NoError(t, evictorBooks(c))
}

// A scan of keys that are read once must not push out the keys that are read
// often. The two hot keys are read between the writes and survive a long scan.
func TestSieveKeepsHotKeysThroughAScan(t *testing.T) {
	c, _ := newLimited(t, 4*unit, cache.Sieve)
	set(t, c, "h", "v", 0)
	set(t, c, "i", "v", 0)
	for _, k := range []string{"1", "2", "3", "4", "5", "6", "7", "8"} {
		hits(c, "h", "i")
		set(t, c, k, "v", 0)
	}
	got := resident(c)
	require.Contains(t, got, "h")
	require.Contains(t, got, "i")
	require.Len(t, got, 4)
	require.NoError(t, evictorBooks(c))
}
