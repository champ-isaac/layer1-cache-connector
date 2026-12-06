package inmemory

// lfuAgingInterval is the number of writes between two agings of lfuAgingEv. A
// write is a new key or an overwrite. A write that is rejected is not counted.
// The same number applies to every cache, whatever its size.
const lfuAgingInterval = 1 << 14

// lfuAgingEv is lfuEv with its counts aged. Every lfuAgingInterval writes it
// halves the count of every key, never below 1, so a key that was hot long ago
// fades and a key must keep being used to stay ahead. Between two agings it
// behaves as lfuEv: the lowest count goes, and among equals the oldest.
//
// Keys whose counts become equal share one list. The keys that had the higher
// count go in front, so they count as the newer of the tied and are evicted
// last. The aging walks the keys once to set their counts and joins the lists
// in constant time, so it costs as much as the number of keys in the cache,
// once per lfuAgingInterval writes. It runs inside a write, which holds
// Client.mu, so no hit runs during it.
type lfuAgingEv struct {
	lfuEv
	writes uint64
}

func (a *lfuAgingEv) add(e *entry) {
	a.lfuEv.add(e)
	a.wrote()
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
		for e := b.q.front; e != nil; e = e.next {
			e.freq.Store(freq)
		}
		if kept != nil && kept.freq == freq {
			kept.q.prepend(&b.q)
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
