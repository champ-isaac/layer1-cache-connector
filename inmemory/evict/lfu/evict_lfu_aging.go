package lfu

import (
	"math"

	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/core"
)

// AgingInterval is the number of writes between two agings of AgingEv. A
// write is a new key or an overwrite. A write that is rejected is not counted.
// The same number applies to every cache, whatever its size.
const AgingInterval = 1 << 14

// AgingEv is Ev with its counts aged. Every AgingInterval writes it
// halves the count of every key, never below 1, so a key that was hot long ago
// fades and a key must keep being used to stay ahead. Between two agings it
// behaves as Ev: the lowest count goes, and among equals the oldest.
//
// The count of a key is the count of the bucket it is in, so the aging halves
// one number per bucket and not one per key. Buckets whose counts become equal
// are joined, and the keys that had the higher count go in front, so they count
// as the newer of the tied and are evicted last. The pass costs as much as the
// number of distinct counts in use, which is the number of buckets, and not the
// number of keys. It runs inside a write, which holds Client.mu, so no hit runs
// during it.
//
// A key finds its bucket through Entry.Bucket, which is not updated when its
// bucket is joined into another. The joined bucket keeps a link to the one it
// went into, and a key that is used or removed follows the links and keeps the
// shortcut. Entry.Freq is not used. A bucket that no key points at is left to
// the garbage collector.
type AgingEv struct {
	Ev
	writes uint64
}

func (a *AgingEv) Add(e *core.Entry) {
	b := a.Buckets[1]
	if b == nil {
		b = a.insertAfter(nil, 1)
	}
	b.Q.PushFront(e)
	e.Bucket = b
	a.wrote()
}

// hit is Ev.hit with the count taken from the bucket.
func (a *AgingEv) Hit(e *core.Entry) {
	a.mu.Lock()
	defer a.mu.Unlock()
	b := a.bucketOf(e)
	if b.Freq == math.MaxUint32 {
		b.Q.MoveToFront(e)
		return
	}
	nb := a.Buckets[b.Freq+1]
	if nb == nil {
		nb = a.insertAfter(b, b.Freq+1)
	}
	b.Q.Remove(e)
	nb.Q.PushFront(e)
	e.Bucket = nb
	if b.Q.N == 0 {
		a.drop(b)
	}
}

func (a *AgingEv) Remove(e *core.Entry) {
	b := a.bucketOf(e)
	b.Q.Remove(e)
	if b.Q.N == 0 {
		a.drop(b)
	}
	e.Bucket = nil
}

// bucketOf is the bucket e is in now. It follows the links left by joins, and
// points e and every bucket on the way at the end of them.
func (a *AgingEv) bucketOf(e *core.Entry) *core.Bucket {
	root := e.Bucket
	for root.Into != nil {
		root = root.Into
	}
	for b := e.Bucket; b != root; {
		next := b.Into
		b.Into = root
		b = next
	}
	e.Bucket = root
	return root
}

// resized is called for every overwrite, and the aging does not care by how many
// bytes the value changed.
func (a *AgingEv) Resized(*core.Entry, int64) { a.wrote() }

func (a *AgingEv) wrote() {
	if a.writes++; a.writes%AgingInterval == 0 {
		a.age()
	}
}

func (a *AgingEv) age() {
	var kept *core.Bucket // the last bucket of the aged chain
	for b := a.Low; b != nil; {
		next := b.Higher
		delete(a.Buckets, b.Freq)
		freq := max(1, b.Freq/2)
		if kept != nil && kept.Freq == freq {
			kept.Q.Prepend(&b.Q)
			b.Into = kept
			kept.Higher = next
			if next != nil {
				next.Lower = kept
			}
		} else {
			b.Freq = freq
			a.Buckets[freq] = b
			kept = b
		}
		b = next
	}
}
