package ghost

import (
	"fmt"

	clist "container/list"
)

type ghostEnt struct {
	key  string
	size int64
}

// Queue remembers keys a policy evicted, newest first, with the size they had
// and nothing else. A ghost holds no value, so it is not counted against
// max_memory, and each policy bounds how many it keeps. The zero value is ready.
type Queue struct {
	l clist.List
	m map[string]*clist.Element
}

func (g *Queue) Len() int { return g.l.Len() }

func (g *Queue) Push(key string, size int64) {
	if g.m == nil {
		g.m = map[string]*clist.Element{}
	}
	if el, ok := g.m[key]; ok {
		g.l.Remove(el)
	}
	g.m[key] = g.l.PushFront(ghostEnt{key, size})
}

// size reports whether key is a ghost, and the size it had, without removing it.
func (g *Queue) Size(key string) (int64, bool) {
	el, ok := g.m[key]
	if !ok {
		return 0, false
	}
	return el.Value.(ghostEnt).size, true
}

func (g *Queue) Take(key string) (int64, bool) {
	sz, ok := g.Size(key)
	if ok {
		g.l.Remove(g.m[key])
		delete(g.m, key)
	}
	return sz, ok
}

func (g *Queue) DropOldest() {
	if el := g.l.Back(); el != nil {
		delete(g.m, el.Value.(ghostEnt).key)
		g.l.Remove(el)
	}
}

// trim drops the oldest ghosts until at most max are left.
func (g *Queue) Trim(max int) {
	for g.Len() > max {
		g.DropOldest()
	}
}

// Check reports an inconsistency between the list and the index, or a ghost
// that live says is in the cache, for the tests of the policies that keep a
// Queue. A ghost is a key that left the cache, so it must be in both the list
// and the index, under its own key, and not in the cache.
func (g *Queue) Check(live func(key string) bool) error {
	if g.l.Len() != len(g.m) {
		return fmt.Errorf("%d in the list and %d in the index", g.l.Len(), len(g.m))
	}
	for k, el := range g.m {
		if el.Value.(ghostEnt).key != k {
			return fmt.Errorf("the index has %q at another key", k)
		}
		if live(k) {
			return fmt.Errorf("%q is a ghost and is also live", k)
		}
	}
	return nil
}
