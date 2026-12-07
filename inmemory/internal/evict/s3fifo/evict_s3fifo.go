package s3fifo

import (
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/core"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/ghost"
)

// Ev is S3-FIFO (Yang et al., SOSP 2023). It is three FIFO queues and no
// lock on a read. A new key enters the small queue, a tenth of max_memory. A
// key evicted from small leaves its name in a ghost queue. A key written again
// while it is a ghost enters the main queue directly.
//
// Every key has a count from 0 to 3 that a read raises with one atomic
// operation. Eviction works on the small queue while it is over its share, and
// otherwise on main.
//
//	small, oldest key: a count over 1 moves the key to main and it keeps its
//	  count. Otherwise the key is evicted and becomes a ghost.
//	main, oldest key: a count over 0 puts the key back at the front of main with
//	  one less. Otherwise the key is evicted, and no ghost is kept.
//
// The small queue holds at least one key even when a tenth of max_memory is
// less than that. The ghost queue holds up to as many names as the cache has keys.
type Ev struct {
	Limit       *int64 // the cache limit, max_memory. A pointer, because WithMaxMemory may come after the policy is made
	Small, Main core.List
	SmallSize   int64
	Ghost       ghost.Queue
	pending     *core.Entry // the key victim chose, so remove knows it is an eviction
}

const (
	SegSmall uint8 = iota
	SegMain
)

const MaxFreq = 3

func (s *Ev) Add(e *core.Entry) {
	e.Freq.Store(0)
	if _, ghost := s.Ghost.Take(e.Key); ghost {
		e.Seg = SegMain
		s.Main.PushFront(e)
	} else {
		e.Seg = SegSmall
		s.Small.PushFront(e)
		s.SmallSize += e.Size
	}
	s.Ghost.Trim(max(1, s.Small.N+s.Main.N))
}

func (s *Ev) Hit(e *core.Entry) {
	for {
		f := e.Freq.Load()
		if f >= MaxFreq || e.Freq.CompareAndSwap(f, f+1) {
			return
		}
	}
}

func (s *Ev) Resized(e *core.Entry, delta int64) {
	if e.Seg == SegSmall {
		s.SmallSize += delta
	}
}

func (s *Ev) Remove(e *core.Entry) {
	if e.Seg == SegSmall {
		s.Small.Remove(e)
		s.SmallSize -= e.Size
	} else {
		s.Main.Remove(e)
	}
	if e == s.pending {
		s.pending = nil
		if e.Seg == SegSmall {
			s.Ghost.Push(e.Key, e.Size)
		}
	}
}

func (s *Ev) Victim(keep *core.Entry) *core.Entry {
	n := s.Small.N + s.Main.N
	if n == 0 || n == 1 && keep != nil {
		return nil
	}
	// Each step moves a key or finds the victim. A key moves at most three
	// times in main and once from small, so this bound is never reached.
	for range 8*n + 8 {
		small := s.Small.N > 1 && s.SmallSize > *s.Limit/10 || s.Main.N == 0
		v, moved := s.step(small, keep)
		if v == nil && !moved {
			v, moved = s.step(!small, keep)
		}
		if v != nil {
			s.pending = v
			return v
		}
		if !moved {
			return nil
		}
	}
	return nil
}

// step looks at the oldest key of small or main. It returns the victim, or
// moved when it only moved a key, or neither when that queue holds nothing but keep.
func (s *Ev) step(small bool, keep *core.Entry) (victim *core.Entry, moved bool) {
	if small {
		t := s.Small.OldestExcept(keep)
		switch {
		case t == nil:
			return nil, false
		case t.Freq.Load() > 1:
			s.Small.Remove(t)
			s.SmallSize -= t.Size
			t.Seg = SegMain
			s.Main.PushFront(t)
			return nil, true
		}
		return t, false
	}
	t := s.Main.OldestExcept(keep)
	switch {
	case t == nil:
		return nil, false
	case t.Freq.Load() > 0:
		s.Main.Remove(t)
		t.Freq.Store(t.Freq.Load() - 1)
		s.Main.PushFront(t)
		return nil, true
	}
	return t, false
}
