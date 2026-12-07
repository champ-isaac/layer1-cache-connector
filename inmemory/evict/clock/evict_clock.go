package clock

import "github.com/champ-isaac/layer1-cache-connector/inmemory/internal/core"

// Ev is the second-chance algorithm. The keys sit on a ring in the order
// they were stored, and a hand points at the next one to judge. A key that was
// read since the hand last passed gets its mark cleared and is skipped. The
// first key without a mark is the victim. A read only sets an atomic mark, so
// it needs no lock.
//
// A new key goes in just behind the hand, so it is the last one the hand
// reaches.
type Ev struct {
	Hand *core.Entry
	N    int
}

func (c *Ev) Add(e *core.Entry) {
	c.N++
	if c.Hand == nil {
		e.Prev, e.Next, c.Hand = e, e, e
		return
	}
	e.Prev, e.Next = c.Hand.Prev, c.Hand
	c.Hand.Prev.Next = e
	c.Hand.Prev = e
}

func (c *Ev) Hit(e *core.Entry) { e.Visited.Store(true) }

func (c *Ev) Remove(e *core.Entry) {
	c.N--
	if c.N == 0 {
		c.Hand = nil
	} else {
		e.Prev.Next, e.Next.Prev = e.Next, e.Prev
		if c.Hand == e {
			c.Hand = e.Next
		}
	}
	e.Prev, e.Next = nil, nil
}

func (c *Ev) Victim(keep *core.Entry) *core.Entry {
	if c.N == 0 || c.N == 1 && keep != nil {
		return nil
	}
	// One lap clears every mark, so the second lap ends at a key without one.
	for range 2*c.N + 1 {
		e := c.Hand
		if e != keep {
			if !e.Visited.Load() {
				return e
			}
			e.Visited.Store(false)
		}
		c.Hand = e.Next
	}
	return nil
}
