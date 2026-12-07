package lru

import (
	"sync"

	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/core"
)

// Ev evicts the key that was read or written longest ago. It is exact,
// unlike the sampled allkeys-lru. A read moves its key to the front of the list,
// and reads share Client.mu, so the move takes the evictor's own lock. Two
// readers of a limited cache with this policy therefore wait for each other for
// the length of one pointer swap.
type Ev struct {
	mu sync.Mutex // guards q against two hits at once. add, remove and victim hold Client.mu for writing.
	Q  core.List
}

func (l *Ev) Add(e *core.Entry) { l.Q.PushFront(e) }

func (l *Ev) Hit(e *core.Entry) {
	l.mu.Lock()
	l.Q.MoveToFront(e)
	l.mu.Unlock()
}

func (l *Ev) Remove(e *core.Entry)                { l.Q.Remove(e) }
func (l *Ev) Victim(keep *core.Entry) *core.Entry { return l.Q.OldestExcept(keep) }
