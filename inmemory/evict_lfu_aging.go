package inmemory

import "math"

// lfuAgingInterval is the number of writes between two agings of lfuAgingEv. A
// write is a new key or an overwrite. A write that is rejected is not counted.
// The same number applies to every cache, whatever its size.
const lfuAgingInterval = 1 << 14

// lfuAgingEv is lfuEv with its counts aged. Every lfuAgingInterval writes it
// halves the count of every key, never below 1, so a key that was hot long ago
// fades and a key must keep being used to stay ahead. Between two agings it
// behaves as lfuEv: the lowest count goes, and among equals the oldest.
//
// The count of a key is the count of the bucket it is in, so the aging halves
// one number per bucket and not one per key. Buckets whose counts become equal
// are joined, and the keys that had the higher count go in front, so they count
// as the newer of the tied and are evicted last. The pass costs as much as the
// number of distinct counts in use, which is the number of buckets, and not the
// number of keys. It runs inside a write, which holds Client.mu, so no hit runs
// during it.
//
// A key finds its bucket through entry.bucket, which is not updated when its
// bucket is joined into another. The joined bucket keeps a link to the one it
// went into, and a key that is used or removed follows the links and keeps the
// shortcut. entry.freq is not used. A bucket that no key points at is left to
// the garbage collector.
type lfuAgingEv struct {
	lfuEv
	writes uint64
}

func (a *lfuAgingEv) add(e *entry) {
	b := a.buckets[1]
	if b == nil {
		b = a.insertAfter(nil, 1)
	}
	b.q.pushFront(e)
	e.bucket = b
	a.wrote()
}

// hit is lfuEv.hit with the count taken from the bucket.
func (a *lfuAgingEv) hit(e *entry) {
	a.mu.Lock()
	defer a.mu.Unlock()
	b := a.bucketOf(e)
	if b.freq == math.MaxUint32 {
		b.q.moveToFront(e)
		return
	}
	nb := a.buckets[b.freq+1]
	if nb == nil {
		nb = a.insertAfter(b, b.freq+1)
	}
	b.q.remove(e)
	nb.q.pushFront(e)
	e.bucket = nb
	if b.q.n == 0 {
		a.drop(b)
	}
}

func (a *lfuAgingEv) remove(e *entry) {
	b := a.bucketOf(e)
	b.q.remove(e)
	if b.q.n == 0 {
		a.drop(b)
	}
	e.bucket = nil
}

// bucketOf is the bucket e is in now. It follows the links left by joins, and
// points e and every bucket on the way at the end of them.
func (a *lfuAgingEv) bucketOf(e *entry) *lfuBucket {
	root := e.bucket
	for root.into != nil {
		root = root.into
	}
	for b := e.bucket; b != root; {
		next := b.into
		b.into = root
		b = next
	}
	e.bucket = root
	return root
}

// resized is called for every overwrite, and the aging does not care by how many
// bytes the value changed.
func (a *lfuAgingEv) resized(*entry, int64) { a.wrote() }

func (a *lfuAgingEv) wrote() {
	if a.writes++; a.writes%lfuAgingInterval == 0 {
		a.age()
	}
}

func (a *lfuAgingEv) age() {
	var kept *lfuBucket // the last bucket of the aged chain
	for b := a.low; b != nil; {
		next := b.higher
		delete(a.buckets, b.freq)
		freq := max(1, b.freq/2)
		if kept != nil && kept.freq == freq {
			kept.q.prepend(&b.q)
			b.into = kept
			kept.higher = next
			if next != nil {
				next.lower = kept
			}
		} else {
			b.freq = freq
			a.buckets[freq] = b
			kept = b
		}
		b = next
	}
}
