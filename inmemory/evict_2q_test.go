package inmemory

import (
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/twoQ"
	"testing"

	"github.com/stretchr/testify/require"

	cache "github.com/champ-isaac/layer1-cache-connector"
)

// The cache holds three entries, 198 bytes. A1in may hold a quarter, 49 bytes,
// which is less than one entry, so A1in is evicted from whenever it holds two
// keys or more. A1out keeps at most one name, half of three rounded down, and
// at least one. Lists are shown newest first.
//
//	set a b c      in [c b a]   am []      out []
//	set d          in is over its share, its oldest key a goes and becomes a ghost
//	               in [d c b]   am []      out [a]
//	set a          a is a ghost, so it comes back into Am. b goes and becomes a ghost
//	               in [d c]     am [a]     out [b]
//	get c          a read in A1in changes nothing
//	set e          c goes although it was read. out [c], and b, the older ghost, is dropped
//	               in [e d]     am [a]     out [c]
//	set b          b was forgotten, so it is new. d goes. out [d]
//	               in [b e]     am [a]     out [d]
//	set d          d is a ghost: into Am. e goes. out [e]
//	               in [b]       am [d a]   out [e]
//	set f          A1in holds one key, so Am is evicted from: its oldest key a goes, with no ghost
//	               in [f b]     am [d]     out [e]
//
// The evicted keys are a, b, c, d, e and a.
func TestTwoQKeepsKeysThatComeBackAndForgetsOneTimeKeys(t *testing.T) {
	c, _ := newLimited(t, 3*unit, cache.TwoQ)
	q := c.lim.ev.(*twoQ.Ev)
	put(t, c, "a", "a")
	put(t, c, "b", "a", "b")
	put(t, c, "c", "a", "b", "c")
	put(t, c, "d", "b", "c", "d")
	put(t, c, "a", "a", "c", "d")
	require.Equal(t, "a", q.Am.Front.Key, "a came back, so it is in Am")
	hits(c, "c")
	put(t, c, "e", "a", "d", "e")
	require.True(t, ghostHas(&q.Out, "c"), "c was read in A1in and was evicted anyway")
	put(t, c, "b", "a", "b", "e")
	put(t, c, "d", "a", "b", "d")
	require.Equal(t, "d", q.Am.Front.Key, "d was a ghost, so it went to Am")
	put(t, c, "f", "b", "d", "f")
	require.False(t, ghostHas(&q.Out, "a"), "a was evicted from Am and left no ghost")
	require.NoError(t, evictorBooks(c))
}
