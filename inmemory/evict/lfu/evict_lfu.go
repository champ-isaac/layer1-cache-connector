package lfu

import (
	"math"
	"sync"

	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/core"
)

// Ev evicts the key that was used the fewest times, and among those the one
// that was used longest ago. It is exact, unlike the sampled allkeys-lfu. Every
// Get and every write of a key counts as one use, and the count is never aged,
// so a key that was hot long ago stays ahead of newer keys.
//
// The keys sit in one list per count, and the counts that are in use are
// chained from the lowest up, so every step is constant time. A read moves its
// key to the next count, and reads share Client.mu, so a hit takes the
// evictor's own lock, as lru.Ev does.
type Ev struct {
	mu      sync.Mutex // guards the buckets against two hits at once
	Buckets map[uint32]*core.Bucket
	Low     *core.Bucket // the lowest count in use, nil when empty
}

func (l *Ev) Add(e *core.Entry) {
	e.Freq.Store(1)
	b := l.Buckets[1]
	if b == nil {
		b = l.insertAfter(nil, 1)
	}
	b.Q.PushFront(e)
}

// insertAfter links a new empty bucket for freq just above lower, or as the
// lowest when lower is nil.
func (l *Ev) insertAfter(lower *core.Bucket, freq uint32) *core.Bucket {
	if l.Buckets == nil {
		l.Buckets = map[uint32]*core.Bucket{}
	}
	b := &core.Bucket{Freq: freq, Lower: lower}
	if lower == nil {
		b.Higher, l.Low = l.Low, b
	} else {
		b.Higher, lower.Higher = lower.Higher, b
	}
	if b.Higher != nil {
		b.Higher.Lower = b
	}
	l.Buckets[freq] = b
	return b
}

func (l *Ev) drop(b *core.Bucket) {
	if b.Lower != nil {
		b.Lower.Higher = b.Higher
	} else {
		l.Low = b.Higher
	}
	if b.Higher != nil {
		b.Higher.Lower = b.Lower
	}
	delete(l.Buckets, b.Freq)
}

func (l *Ev) Hit(e *core.Entry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	f := e.Freq.Load()
	b := l.Buckets[f]
	if f == math.MaxUint32 {
		b.Q.MoveToFront(e)
		return
	}
	nb := l.Buckets[f+1]
	if nb == nil {
		nb = l.insertAfter(b, f+1)
	}
	b.Q.Remove(e)
	nb.Q.PushFront(e)
	e.Freq.Store(f + 1)
	if b.Q.N == 0 {
		l.drop(b)
	}
}

func (l *Ev) Remove(e *core.Entry) {
	b := l.Buckets[e.Freq.Load()]
	b.Q.Remove(e)
	if b.Q.N == 0 {
		l.drop(b)
	}
}

func (l *Ev) Victim(keep *core.Entry) *core.Entry {
	for b := l.Low; b != nil; b = b.Higher {
		if v := b.Q.OldestExcept(keep); v != nil {
			return v
		}
	}
	return nil
}
