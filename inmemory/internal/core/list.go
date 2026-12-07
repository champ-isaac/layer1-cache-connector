package core

// List is a doubly linked list threaded through Entry.Prev and Entry.Next. The
// front is the newest end and the back the oldest. Moving a key costs no
// allocation. The caller holds Client.mu, or its own lock for a hit.
type List struct {
	Front, Back *Entry
	N           int
}

func (l *List) PushFront(e *Entry) {
	e.Prev, e.Next = nil, l.Front
	if l.Front != nil {
		l.Front.Prev = e
	} else {
		l.Back = e
	}
	l.Front = e
	l.N++
}

func (l *List) Remove(e *Entry) {
	if e.Prev != nil {
		e.Prev.Next = e.Next
	} else {
		l.Front = e.Next
	}
	if e.Next != nil {
		e.Next.Prev = e.Prev
	} else {
		l.Back = e.Prev
	}
	e.Prev, e.Next = nil, nil
	l.N--
}

// Prepend puts every key of o in front of l, in the order they had, and leaves o
// empty. It costs the same however long the lists are.
func (l *List) Prepend(o *List) {
	switch {
	case o.N == 0:
		return
	case l.N == 0:
		*l = *o
	default:
		o.Back.Next = l.Front
		l.Front.Prev = o.Back
		l.Front = o.Front
		l.N += o.N
	}
	*o = List{}
}

func (l *List) MoveToFront(e *Entry) {
	if l.Front != e {
		l.Remove(e)
		l.PushFront(e)
	}
}

// OldestExcept returns the back of the list, or the one before it when the
// back is keep, the key a write is replacing. It is nil when nothing else is left.
func (l *List) OldestExcept(keep *Entry) *Entry {
	if v := l.Back; v != nil && v == keep {
		return v.Prev
	}
	return l.Back
}
