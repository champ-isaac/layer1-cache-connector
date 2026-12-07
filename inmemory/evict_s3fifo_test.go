package inmemory

import (
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/s3fifo"
	"testing"

	"github.com/stretchr/testify/require"

	cache "github.com/champ-isaac/layer1-cache-connector"
)

// The cache holds four entries, 264 bytes. Small may hold a tenth, 26 bytes,
// which is less than one entry, so small is evicted from whenever it holds two
// keys or more, and main is evicted from otherwise. The ghost queue keeps up to
// four names. Queues are shown newest first, and a key's count follows it.
//
//	set a b c d    small [d c b a]   main []
//	get a, get a   a has count 2
//	get b          b has count 1
//	set e          the oldest key in small is a, count 2 is over 1, so it moves to main
//	               and keeps its count. The next oldest is b, count 1 is not over 1,
//	               so b is evicted and becomes a ghost.
//	               small [e d c]     main [a]        ghost [b]
//	set f          c has count 0 and goes
//	               small [f e d]     main [a]        ghost [c b]
//	set b          b is a ghost, so it enters main. d goes
//	               small [f e]       main [b a]      ghost [d c]
//	set c          c is a ghost, so it enters main. e goes
//	               small [f]         main [c b a]    ghost [e d]
//	set x          small holds one key, so main is evicted from. Its oldest key a has
//	               count 2, so it goes back to the front with count 1. The next, b,
//	               has count 0 and is evicted. A key evicted from main is not a ghost.
//	               small [x f]       main [a c]      ghost [e d]
//
// The evicted keys are b, c, d, e and b.
func TestS3FIFOPromotesKeysReadTwiceAndGivesGhostsAShortcut(t *testing.T) {
	c, _ := newLimited(t, 4*unit, cache.S3FIFO)
	s := c.lim.ev.(*s3fifo.Ev)
	for _, k := range []string{"a", "b", "c", "d"} {
		set(t, c, k, "v", 0)
	}
	hits(c, "a", "a", "b")
	put(t, c, "e", "a", "c", "d", "e")
	require.Equal(t, "a", s.Main.Front.Key, "a was read twice and moved to main")
	require.True(t, ghostHas(&s.Ghost, "b"))
	put(t, c, "f", "a", "d", "e", "f")
	put(t, c, "b", "a", "b", "e", "f")
	require.Equal(t, "b", s.Main.Front.Key, "b was a ghost, so it entered main")
	put(t, c, "c", "a", "b", "c", "f")
	put(t, c, "x", "a", "c", "f", "x")
	require.EqualValues(t, 1, c.data["a"].Freq.Load(), "a went back in main with one less")
	require.False(t, ghostHas(&s.Ghost, "b"), "b was evicted from main and left no ghost")
	require.NoError(t, evictorBooks(c))
}

// A key that is read once is not promoted, so a stream of such keys never
// reaches main and never pushes the main keys out.
func TestS3FIFOKeepsMainKeysThroughAScan(t *testing.T) {
	c, _ := newLimited(t, 4*unit, cache.S3FIFO)
	for _, k := range []string{"h", "i"} {
		set(t, c, k, "v", 0)
		hits(c, k, k) // count 2, so each moves to main when it reaches the end of small
	}
	for _, k := range []string{"1", "2", "3", "4", "5", "6", "7", "8"} {
		set(t, c, k, "v", 0)
		hits(c, k) // count 1: not enough
	}
	got := resident(c)
	require.Contains(t, got, "h")
	require.Contains(t, got, "i")
	require.NoError(t, evictorBooks(c))
}
