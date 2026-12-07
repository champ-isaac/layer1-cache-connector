package inmemory

import (
	"testing"

	"github.com/stretchr/testify/require"

	cache "github.com/champ-isaac/layer1-cache-connector"
)

// The cache holds three entries. A key's count is one for the write, and one
// more for every read or overwrite. Keys of equal count are ordered oldest first.
//
//	set a b c          counts a1 b1 c1
//	get a, get a       a3
//	get b              b2
//	set d              c has the lowest count and goes. d1
//	set e              d is the only key with count 1 and goes. e1
//	get e              e2. Count 2 now holds b, which arrived first, then e
//	set f              nothing has count 1, so the oldest key with count 2 goes: b. f1
//	set g              f goes. g1
//
// The evicted keys are c, d, b and f. Key a is the oldest and is never
// evicted, because nothing ages its count. That is the cost of exact LFU.
func TestLFUEvictsTheLeastUsedThenTheOldest(t *testing.T) {
	c, _ := newLimited(t, 3*unit, cache.LFU)
	put(t, c, "a", "a")
	put(t, c, "b", "a", "b")
	put(t, c, "c", "a", "b", "c")
	hits(c, "a", "a", "b")
	put(t, c, "d", "a", "b", "d")
	put(t, c, "e", "a", "b", "e")
	hits(c, "e")
	put(t, c, "f", "a", "e", "f")
	put(t, c, "g", "a", "e", "g")
	require.NoError(t, evictorBooks(c))
	require.EqualValues(t, 3, c.data["a"].Freq.Load(), "a was written once and read twice")
}

// An overwrite counts as a use, so a key that is rewritten often is not evicted
// for a key that is read once.
func TestLFUCountsAnOverwriteAsAUse(t *testing.T) {
	c, _ := newLimited(t, 3*unit, cache.LFU)
	put(t, c, "a", "a")
	put(t, c, "b", "a", "b")
	put(t, c, "c", "a", "b", "c")
	hits(c, "b", "c")
	put(t, c, "a", "a", "b", "c") // a is now count 2, and ties with b and c, but is the oldest of the three
	hits(c, "b", "c")             // b3 c3
	put(t, c, "d", "b", "c", "d") // a is count 2, the lowest, and goes
	require.NoError(t, evictorBooks(c))
}
