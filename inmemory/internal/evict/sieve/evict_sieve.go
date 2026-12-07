package sieve

import "github.com/champ-isaac/layer1-cache-connector/inmemory/internal/core"

// Ev is SIEVE (Zhang et al., NSDI 2024). New keys go to the front of a
// queue. A hand starts at the back and walks toward the front. A key that was
// read since the hand last passed has its mark cleared and stays where it is.
// The first key without a mark is evicted, and the hand rests on the key in
// front of it. When the hand runs off the front it starts again at the back.
//
// A kept key is never moved, so one pass does not push the new keys behind the
// old ones, and a key that is read once and never again is gone after one lap.
// A read only sets an atomic mark, so it needs no lock.
type Ev struct {
	Q    core.List
	Hand *core.Entry // nil means the back of the queue
}

func (s *Ev) Add(e *core.Entry) { s.Q.PushFront(e) }

func (s *Ev) Hit(e *core.Entry) { e.Visited.Store(true) }

func (s *Ev) Remove(e *core.Entry) {
	if s.Hand == e {
		s.Hand = e.Prev
	}
	s.Q.Remove(e)
}

func (s *Ev) Victim(keep *core.Entry) *core.Entry {
	if s.Q.N == 0 || s.Q.N == 1 && keep != nil {
		return nil
	}
	e := s.Hand
	// One lap clears every mark, so the second lap ends at a key without one.
	for range 2*s.Q.N + 1 {
		if e == nil {
			e = s.Q.Back
		}
		if e != keep {
			if !e.Visited.Load() {
				s.Hand = e
				return e
			}
			e.Visited.Store(false)
		}
		e = e.Prev
	}
	return nil
}
