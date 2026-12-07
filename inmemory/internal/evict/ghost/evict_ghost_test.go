package ghost

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

// consistent checks the list against the index: both hold the same keys, each
// once, and each element of the list is the one the index names for its key.
func (g *Queue) consistent() error {
	if g.l.Len() != len(g.m) {
		return fmt.Errorf("%d in the list and %d in the index", g.l.Len(), len(g.m))
	}
	for k, el := range g.m {
		if el.Value.(ghostEnt).key != k {
			return fmt.Errorf("the index has %q at another key", k)
		}
	}
	for el := g.l.Front(); el != nil; el = el.Next() {
		if g.m[el.Value.(ghostEnt).key] != el {
			return fmt.Errorf("%q is in the list but the index names another element", el.Value.(ghostEnt).key)
		}
	}
	return nil
}

// Whatever mix of Push, Take, DropOldest and Trim a policy applies, the list and
// the index stay the same set, and Len, Size and Take agree with them.
func TestQueueKeepsItsListAndIndexInStep(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	var q Queue
	want := map[string]int64{}
	for step := range 5000 {
		key := fmt.Sprintf("k%d", r.IntN(10))
		switch op := r.IntN(5); op {
		case 0, 1:
			size := int64(r.IntN(100) + 1)
			q.Push(key, size)
			want[key] = size
		case 2:
			got, ok := q.Take(key)
			w, wok := want[key]
			require.Equal(t, wok, ok, "step %d: Take(%s)", step, key)
			require.Equal(t, w, got, "step %d: Take(%s)", step, key)
			delete(want, key)
		case 3:
			q.DropOldest()
			// the oldest key is gone, so the model drops whichever key the queue no longer has
			for k := range want {
				if _, ok := q.Size(k); !ok {
					delete(want, k)
				}
			}
		default:
			q.Trim(r.IntN(6))
			for k := range want {
				if _, ok := q.Size(k); !ok {
					delete(want, k)
				}
			}
		}
		require.NoError(t, q.consistent(), "step %d", step)
		require.Equal(t, len(want), q.Len(), "step %d", step)
		for k, w := range want {
			got, ok := q.Size(k)
			require.True(t, ok, "step %d: %s", step, k)
			require.Equal(t, w, got, "step %d: %s", step, k)
		}
	}
}
