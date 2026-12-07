package inmemory

import (
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/slru"
	"testing"

	"github.com/stretchr/testify/require"

	cache "github.com/champ-isaac/layer1-cache-connector"
)

// The cache holds three entries, 198 bytes. Protected may hold four fifths of
// that, 158 bytes, so two entries. Lists are shown newest first.
//
//	set a b c        prob [c b a]   prot []
//	get a            prob [c b]     prot [a]
//	get b            prob [c]       prot [b a]
//	set d            c is the oldest key in probation and goes
//	                 prob [d]       prot [b a]
//	get d            d moves up, protected is over 158 bytes, so its oldest key a falls back
//	                 prob [a]       prot [d b]
//	set e            a goes. prob [e]
//	set f            e goes. prob [f]
//	get b            a read in protected only moves b to the front: prot [b d]
//	set g            f goes. prob [g]
//	get g            g moves up and d falls back: prob [d]   prot [g b]
//	set h            d goes. prob [h]
//
// The evicted keys are c, a, e, f and d. Key b, which was read twice, is never
// evicted, and the keys that were written once go in the order they came.
func TestSLRUProtectsKeysThatWereReadAndEvictsProbationFirst(t *testing.T) {
	c, _ := newLimited(t, 3*unit, cache.SLRU)
	put(t, c, "a", "a")
	put(t, c, "b", "a", "b")
	put(t, c, "c", "a", "b", "c")
	hits(c, "a", "b")
	put(t, c, "d", "a", "b", "d")
	hits(c, "d")
	require.EqualValues(t, 2*unit, c.lim.ev.(*slru.Ev).ProtSize, "a fell back, so two entries are protected")
	put(t, c, "e", "b", "d", "e")
	put(t, c, "f", "b", "d", "f")
	hits(c, "b")
	put(t, c, "g", "b", "d", "g")
	hits(c, "g")
	put(t, c, "h", "b", "g", "h")
	require.NoError(t, evictorBooks(c))
}

// When probation holds only the key being replaced, a protected key is evicted.
func TestSLRUEvictsProtectedWhenProbationIsEmpty(t *testing.T) {
	c, _ := newLimited(t, 2*unit, cache.SLRU) // protected may hold 158 of 132 bytes: both entries
	put(t, c, "a", "a")
	put(t, c, "b", "a", "b")
	hits(c, "a", "b") // both are protected, probation is empty. prot [b a]
	put(t, c, "c", "b", "c")
	require.NoError(t, evictorBooks(c))
}
