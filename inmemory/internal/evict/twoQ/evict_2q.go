package twoQ

import (
	"sync"

	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/core"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/ghost"
)

const (
	segIn uint8 = iota // A1in, the FIFO a new key enters
	segAm              // Am, the LRU of keys that came back
)

// Ev is 2Q (Johnson and Shasha). A new key enters A1in, a FIFO, and a read
// there changes nothing, so a burst of reads right after a write does not make
// a key popular. A key evicted from A1in leaves its name in A1out, a short list
// of ghosts. A key that is written again while it is a ghost has come back after
// a gap, so it enters Am, an LRU, and is kept longer.
//
// A1in holds a quarter of max_memory, and at least one key. While it is over
// that, eviction takes its oldest key and records a ghost. Otherwise eviction
// takes the least recent key of Am, and records none. A1out holds up to half
// as many names as there are keys in the cache.
//
// A read of a key in Am moves it, so a hit takes the evictor's own lock.
type Ev struct {
	mu      sync.Mutex // guards Am against two hits at once
	Limit   *int64     // the cache limit, max_memory. A pointer, because WithMaxMemory may come after the policy is made
	in, Am  core.List
	inSize  int64
	Out     ghost.Queue
	pending *core.Entry // the key victim chose, so remove knows it is an eviction
}

func (q *Ev) Add(e *core.Entry) {
	if _, ghost := q.Out.Take(e.Key); ghost {
		e.Seg = segAm
		q.Am.PushFront(e)
	} else {
		e.Seg = segIn
		q.in.PushFront(e)
		q.inSize += e.Size
	}
	q.Out.Trim(max(1, (q.in.N+q.Am.N)/2))
}

func (q *Ev) Hit(e *core.Entry) {
	if e.Seg != segAm {
		return
	}
	q.mu.Lock()
	q.Am.MoveToFront(e)
	q.mu.Unlock()
}

func (q *Ev) Resized(e *core.Entry, delta int64) {
	if e.Seg == segIn {
		q.inSize += delta
	}
}

func (q *Ev) Remove(e *core.Entry) {
	if e.Seg == segIn {
		q.in.Remove(e)
		q.inSize -= e.Size
	} else {
		q.Am.Remove(e)
	}
	if e == q.pending {
		q.pending = nil
		if e.Seg == segIn {
			q.Out.Push(e.Key, e.Size)
		}
	}
}

func (q *Ev) Victim(keep *core.Entry) *core.Entry {
	fromIn := q.in.N > 1 && q.inSize > *q.Limit/4 || q.Am.N == 0
	var v *core.Entry
	if fromIn {
		if v = q.in.OldestExcept(keep); v == nil {
			v = q.Am.OldestExcept(keep)
		}
	} else {
		if v = q.Am.OldestExcept(keep); v == nil {
			v = q.in.OldestExcept(keep)
		}
	}
	q.pending = v
	return v
}
