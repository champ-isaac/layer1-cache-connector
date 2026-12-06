package inmemory

import (
	"math"
	"sync"
)

// lfuEv evicts the key that was used the fewest times, and among those the one
// that was used longest ago. It is exact, unlike the sampled allkeys-lfu. Every
// Get and every write of a key counts as one use, and the count is never aged,
// so a key that was hot long ago stays ahead of newer keys.
//
// The keys sit in one list per count, and the counts that are in use are
// chained from the lowest up, so every step is constant time. A read moves its
// key to the next count, and reads share Client.mu, so a hit takes the
// evictor's own lock, as lruEv does.
type lfuEv struct {
	mu      sync.Mutex // guards the buckets against two hits at once
	buckets map[uint32]*lfuBucket
	low     *lfuBucket // the lowest count in use, nil when empty
}

type lfuBucket struct {
	freq          uint32
	q             list
	lower, higher *lfuBucket
	into          *lfuBucket // lfuAgingEv only: the bucket this one was merged into
}

func (l *lfuEv) add(e *entry) {
	e.freq.Store(1)
	b := l.buckets[1]
	if b == nil {
		b = l.insertAfter(nil, 1)
	}
	b.q.pushFront(e)
}

// insertAfter links a new empty bucket for freq just above lower, or as the
// lowest when lower is nil.
func (l *lfuEv) insertAfter(lower *lfuBucket, freq uint32) *lfuBucket {
	if l.buckets == nil {
		l.buckets = map[uint32]*lfuBucket{}
	}
	b := &lfuBucket{freq: freq, lower: lower}
	if lower == nil {
		b.higher, l.low = l.low, b
	} else {
		b.higher, lower.higher = lower.higher, b
	}
	if b.higher != nil {
		b.higher.lower = b
	}
	l.buckets[freq] = b
	return b
}

func (l *lfuEv) drop(b *lfuBucket) {
	if b.lower != nil {
		b.lower.higher = b.higher
	} else {
		l.low = b.higher
	}
	if b.higher != nil {
		b.higher.lower = b.lower
	}
	delete(l.buckets, b.freq)
}

func (l *lfuEv) hit(e *entry) {
	l.mu.Lock()
	defer l.mu.Unlock()
	f := e.freq.Load()
	b := l.buckets[f]
	if f == math.MaxUint32 {
		b.q.moveToFront(e)
		return
	}
	nb := l.buckets[f+1]
	if nb == nil {
		nb = l.insertAfter(b, f+1)
	}
	b.q.remove(e)
	nb.q.pushFront(e)
	e.freq.Store(f + 1)
	if b.q.n == 0 {
		l.drop(b)
	}
}

func (l *lfuEv) remove(e *entry) {
	b := l.buckets[e.freq.Load()]
	b.q.remove(e)
	if b.q.n == 0 {
		l.drop(b)
	}
}

func (l *lfuEv) victim(keep *entry) *entry {
	for b := l.low; b != nil; b = b.higher {
		if v := b.q.oldestExcept(keep); v != nil {
			return v
		}
	}
	return nil
}
