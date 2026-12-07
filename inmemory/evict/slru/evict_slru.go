package slru

import (
	"sync"

	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/core"
)

const (
	SegProbation uint8 = iota
	SegProtected
)

// Ev is segmented LRU (Karedla et al.). A new key enters the probationary
// segment. A key that is read there moves to the protected segment, so only a
// key that was used twice is protected. Protected keys are kept to four fifths
// of max_memory. When that is passed, the least recent protected key falls back
// to the front of probation. Eviction takes the least recent probationary key
// and touches a protected key only when probation is empty.
//
// A read moves a key between lists, so a hit takes the evictor's own lock.
type Ev struct {
	mu       sync.Mutex // guards the lists against two hits at once
	Limit    *int64     // the cache limit, max_memory. A pointer, because WithMaxMemory may come after the policy is made
	Prob     core.List
	Prot     core.List
	ProtSize int64
}

func (s *Ev) ProtCap() int64 { return *s.Limit / 5 * 4 }

func (s *Ev) Add(e *core.Entry) {
	e.Seg = SegProbation
	s.Prob.PushFront(e)
}

func (s *Ev) Hit(e *core.Entry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e.Seg == SegProtected {
		s.Prot.MoveToFront(e)
		return
	}
	s.Prob.Remove(e)
	e.Seg = SegProtected
	s.Prot.PushFront(e)
	s.ProtSize += e.Size
	s.demote()
}

func (s *Ev) demote() {
	for s.ProtSize > s.ProtCap() {
		v := s.Prot.Back
		if v == nil {
			return
		}
		s.Prot.Remove(v)
		s.ProtSize -= v.Size
		v.Seg = SegProbation
		s.Prob.PushFront(v)
	}
}

func (s *Ev) Resized(e *core.Entry, delta int64) {
	if e.Seg == SegProtected {
		s.ProtSize += delta
		s.demote()
	}
}

func (s *Ev) Remove(e *core.Entry) {
	if e.Seg == SegProtected {
		s.Prot.Remove(e)
		s.ProtSize -= e.Size
		return
	}
	s.Prob.Remove(e)
}

func (s *Ev) Victim(keep *core.Entry) *core.Entry {
	if v := s.Prob.OldestExcept(keep); v != nil {
		return v
	}
	return s.Prot.OldestExcept(keep)
}
