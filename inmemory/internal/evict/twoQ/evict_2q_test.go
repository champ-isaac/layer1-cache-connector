package twoQ

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/core"
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/evict/ghost"
)

// sim drives an Ev the way inmemory's limiter does, so the books can be checked
// after every call. The calls follow setLimited and limiter.unlink in
// inmemory/limited_set.go and limiter.go: a write makes room with Victim(keep)
// and Remove until the entry fits, then Add (a new key) or Resized and Hit (an
// overwrite, with the new size already in place). A read is Hit, and a delete or
// an expiry is Remove.
type sim struct {
	ev    *Ev
	limit int64
	used  int64
	live  map[string]*core.Entry
}

func newSim(limit int64) *sim {
	s := &sim{limit: limit, live: map[string]*core.Entry{}}
	s.ev = &Ev{Limit: &s.limit}
	return s
}

func (s *sim) set(t *testing.T, key string, size int64) {
	e := s.live[key]
	var old int64
	if e != nil {
		old = e.Size
	}
	for s.used-old+size > s.limit {
		v := s.ev.Victim(e)
		require.NotNil(t, v, "no victim for %s, though every other key may go", key)
		s.drop(v)
	}
	if e == nil {
		e = &core.Entry{Key: key, Size: size}
		s.live[key] = e
		s.used += size
		s.ev.Add(e)
		return
	}
	s.used += size - old
	e.Size = size
	s.ev.Resized(e, size-old)
	s.ev.Hit(e)
}

func (s *sim) get(key string) {
	if e := s.live[key]; e != nil {
		s.ev.Hit(e)
	}
}

func (s *sim) drop(e *core.Entry) {
	delete(s.live, e.Key)
	s.used -= e.Size
	s.ev.Remove(e)
}

func walkList(q *core.List) ([]*core.Entry, error) {
	var out []*core.Entry
	var prev *core.Entry
	for e := q.Front; e != nil; e = e.Next {
		if e.Prev != prev {
			return nil, fmt.Errorf("%q.prev is not the key in front of it", e.Key)
		}
		out = append(out, e)
		prev = e
		if len(out) > q.N {
			return nil, fmt.Errorf("the list holds more than its count of %d, it has a cycle", q.N)
		}
	}
	switch {
	case q.Back != prev:
		return nil, fmt.Errorf("back is not the last key of the list")
	case len(out) != q.N:
		return nil, fmt.Errorf("the list holds %d keys, its count is %d", len(out), q.N)
	}
	return out, nil
}

// ghostLive reports a ghost that is also a live key. A ghost is a key that left
// the cache, so it must not be live.
func (s *sim) ghostLive(name string, g *ghost.Queue) error {
	for k := range s.live {
		if _, ok := g.Size(k); ok {
			return fmt.Errorf("%s: %q is a ghost and is also live", name, k)
		}
	}
	return nil
}

func segIs(es []*core.Entry, seg uint8, name string) error {
	for _, e := range es {
		if e.Seg != seg {
			return fmt.Errorf("%q is on the %s list but is marked seg %d", e.Key, name, e.Seg)
		}
	}
	return nil
}

func sizeIs(name string, got int64, es []*core.Entry) error {
	var sum int64
	for _, e := range es {
		sum += e.Size
	}
	if got != sum {
		return fmt.Errorf("%s is %d, the keys on the list add up to %d", name, got, sum)
	}
	return nil
}

// books checks that A1in and Am hold exactly the live keys, each once, that every
// key carries the mark of its list, that inSize is exact, and that no ghost in
// A1out is live.
func (s *sim) books() error {
	q := s.ev
	in, err := walkList(&q.in)
	var am []*core.Entry
	if err == nil {
		am, err = walkList(&q.Am)
	}
	err = errors.Join(err, segIs(in, segIn, "A1in"), segIs(am, segAm, "Am"), sizeIs("inSize", q.inSize, in),
		s.ghostLive("A1out", &q.Out))
	if err != nil {
		return err
	}
	return s.listsHoldExactlyTheLiveKeys(append(in, am...))
}

// listsHoldExactlyTheLiveKeys checks that the keys on the policy's lists are
// exactly the live keys, each once.
func (s *sim) listsHoldExactlyTheLiveKeys(got []*core.Entry) error {
	seen := map[*core.Entry]bool{}
	for _, e := range got {
		if seen[e] {
			return fmt.Errorf("%q is listed twice", e.Key)
		}
		seen[e] = true
		if s.live[e.Key] != e {
			return fmt.Errorf("%q is listed but is not live", e.Key)
		}
	}
	if len(got) != len(s.live) {
		return fmt.Errorf("the policy lists %d keys, %d are live", len(got), len(s.live))
	}
	return nil
}

// Under any mix of writes, overwrites that change the size, reads and deletes, 2q
// lists the live keys and nothing else, its A1in byte count stays exact, and a
// ghost never is a live key.
func TestBooksUnderRandomOperations(t *testing.T) {
	const unit, limit = 10, 80
	for seed := range uint64(3) {
		r := rand.New(rand.NewPCG(seed, 7))
		s := newSim(limit)
		for step := range 3000 {
			key := fmt.Sprintf("k%d", r.IntN(12))
			switch op := r.IntN(10); {
			case op < 5:
				s.set(t, key, int64(r.IntN(3)+1)*unit)
			case op < 8:
				s.get(key)
			default:
				if e := s.live[key]; e != nil {
					s.drop(e)
				}
			}
			require.NoError(t, s.books(), "seed %d step %d", seed, step)
		}
	}
}
