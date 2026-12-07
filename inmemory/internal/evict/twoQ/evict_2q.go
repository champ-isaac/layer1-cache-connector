package twoQ

import (
	"sync"

	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/core"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/ghost"
)

const (
	SegIn uint8 = iota // A1in, the FIFO a new key enters
	SegAm              // Am, the LRU of keys that came back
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
	In, Am  core.List
	InSize  int64
	Out     ghost.Queue
	pending *core.Entry // the key victim chose, so remove knows it is an eviction
}

func (q *Ev) Add(e *core.Entry) {
	if _, ghost := q.Out.Take(e.Key); ghost {
		e.Seg = SegAm
		q.Am.PushFront(e)
	} else {
		e.Seg = SegIn
		q.In.PushFront(e)
		q.InSize += e.Size
	}
	q.Out.Trim(max(1, (q.In.N+q.Am.N)/2))
}

func (q *Ev) Hit(e *core.Entry) {
	if e.Seg != SegAm {
		return
	}
	q.mu.Lock()
	q.Am.MoveToFront(e)
	q.mu.Unlock()
}

func (q *Ev) Resized(e *core.Entry, delta int64) {
	if e.Seg == SegIn {
		q.InSize += delta
	}
}

func (q *Ev) Remove(e *core.Entry) {
	if e.Seg == SegIn {
		q.In.Remove(e)
		q.InSize -= e.Size
	} else {
		q.Am.Remove(e)
	}
	if e == q.pending {
		q.pending = nil
		if e.Seg == SegIn {
			q.Out.Push(e.Key, e.Size)
		}
	}
}

func (q *Ev) Victim(keep *core.Entry) *core.Entry {
	fromIn := q.In.N > 1 && q.InSize > *q.Limit/4 || q.Am.N == 0
	var v *core.Entry
	if fromIn {
		if v = q.In.OldestExcept(keep); v == nil {
			v = q.Am.OldestExcept(keep)
		}
	} else {
		if v = q.Am.OldestExcept(keep); v == nil {
			v = q.In.OldestExcept(keep)
		}
	}
	q.pending = v
	return v
}
