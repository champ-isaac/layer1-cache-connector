package fifo

import "github.com/champ-isaac/layer1-cache-connector/inmemory/internal/core"

// Ev evicts the key that was stored first. A read or an overwrite does not
// change its place, so it costs no bookkeeping at all.
type Ev struct{ Q core.List }

func (f *Ev) Add(e *core.Entry)                   { f.Q.PushFront(e) }
func (f *Ev) Hit(*core.Entry)                     {}
func (f *Ev) Remove(e *core.Entry)                { f.Q.Remove(e) }
func (f *Ev) Victim(keep *core.Entry) *core.Entry { return f.Q.OldestExcept(keep) }
