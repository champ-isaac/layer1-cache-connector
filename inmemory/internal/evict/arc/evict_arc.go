package arc

import (
	"sync"

	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/core"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/ghost"
)

const (
	SegT1 uint8 = iota // keys used once
	SegT2              // keys used at least twice
)

// Ev is ARC (Megiddo and Modha). Two LRU lists hold the keys, T1 for keys
// seen once and T2 for keys seen at least twice. Two ghost lists, B1 and B2,
// remember the names of keys evicted from each. A target p, in bytes, says how
// much of the cache T1 should use.
//
// A write of a key that is a ghost in B1 shows that T1 was too small, so p
// grows. A write of a ghost in B2 shows that T2 was too small, so p shrinks.
// Either way the key re-enters in T2. A new key enters T1.
//
// Eviction takes the least recent key of T1 when T1 is over p, or is exactly at
// p while the key being written is a ghost in B2. Otherwise it takes the least
// recent key of T2. An evicted key becomes a ghost in the matching list. The
// ghosts are trimmed so that T1 and B1 together never hold more keys than the
// cache, and all four lists never hold more than twice as many.
//
// A read moves a key from T1 to T2 or to the front of T2, so a hit takes the
// evictor's own lock.
type Ev struct {
	mu      sync.Mutex // guards the lists against two hits at once
	Limit   *int64     // the cache limit, max_memory. A pointer, because WithMaxMemory may come after the policy is made
	T1, T2  core.List
	T1Size  int64
	B1, B2  ghost.Queue
	P       int64
	inB2    bool        // the key being written is a ghost in B2, set by announce
	pending *core.Entry // the key victim chose, so remove knows it is an eviction
}

func (a *Ev) Announce(key string) {
	a.inB2 = false
	if sz, ok := a.B1.Size(key); ok {
		a.P = min(*a.Limit, a.P+int64(max(a.B2.Len()/a.B1.Len(), 1))*sz)
	} else if sz, ok := a.B2.Size(key); ok {
		a.P = max(0, a.P-int64(max(a.B1.Len()/a.B2.Len(), 1))*sz)
		a.inB2 = true
	}
}

func (a *Ev) Add(e *core.Entry) {
	a.inB2 = false
	_, g1 := a.B1.Take(e.Key)
	_, g2 := a.B2.Take(e.Key)
	if g1 || g2 {
		e.Seg = SegT2
		a.T2.PushFront(e)
	} else {
		e.Seg = SegT1
		a.T1.PushFront(e)
		a.T1Size += e.Size
	}
	n := a.T1.N + a.T2.N
	a.B1.Trim(n - a.T1.N)
	for n+a.B1.Len()+a.B2.Len() > 2*n {
		if a.B2.Len() > 0 {
			a.B2.DropOldest()
		} else {
			a.B1.DropOldest()
		}
	}
}

func (a *Ev) Hit(e *core.Entry) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if e.Seg == SegT1 {
		a.T1.Remove(e)
		a.T1Size -= e.Size
		e.Seg = SegT2
		a.T2.PushFront(e)
		return
	}
	a.T2.MoveToFront(e)
}

func (a *Ev) Resized(e *core.Entry, delta int64) {
	if e.Seg == SegT1 {
		a.T1Size += delta
	}
}

func (a *Ev) Remove(e *core.Entry) {
	if e.Seg == SegT1 {
		a.T1.Remove(e)
		a.T1Size -= e.Size
	} else {
		a.T2.Remove(e)
	}
	if e == a.pending {
		a.pending = nil
		if e.Seg == SegT1 {
			a.B1.Push(e.Key, e.Size)
		} else {
			a.B2.Push(e.Key, e.Size)
		}
	}
}

func (a *Ev) Victim(keep *core.Entry) *core.Entry {
	var v *core.Entry
	if a.T1.N >= 1 && (a.inB2 && a.T1Size == a.P || a.T1Size > a.P) {
		if v = a.T1.OldestExcept(keep); v == nil {
			v = a.T2.OldestExcept(keep)
		}
	} else {
		if v = a.T2.OldestExcept(keep); v == nil {
			v = a.T1.OldestExcept(keep)
		}
	}
	a.pending = v
	return v
}
