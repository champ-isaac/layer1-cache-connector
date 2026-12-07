package slru

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/core"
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

// books checks that the policy lists exactly the live keys, each once, that
// every key carries the mark of its list, and that protSize is exact and within
// its cap.
func (s *sim) books() error {
	ev := s.ev
	prob, err := walkList(&ev.prob)
	var prot []*core.Entry
	if err == nil {
		prot, err = walkList(&ev.prot)
	}
	err = errors.Join(err, segIs(prob, segProbation, "probation"), segIs(prot, segProtected, "protected"),
		sizeIs("protSize", ev.ProtSize, prot))
	if ev.ProtSize > ev.protCap() {
		err = errors.Join(err, fmt.Errorf("protected holds %d bytes, over its cap of %d", ev.ProtSize, ev.protCap()))
	}
	if err != nil {
		return err
	}
	got := append(prob, prot...)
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

// Under any mix of writes, overwrites that change the size, reads and deletes,
// slru lists the live keys and nothing else, and its protected byte count stays
// exact and under its cap.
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
