package inmemory

// list is a doubly linked list threaded through entry.prev and entry.next. The
// front is the newest end and the back the oldest. Moving a key costs no
// allocation. The caller holds Client.mu, or its own lock for a hit.
type list struct {
	front, back *entry
	n           int
}

func (l *list) pushFront(e *entry) {
	e.prev, e.next = nil, l.front
	if l.front != nil {
		l.front.prev = e
	} else {
		l.back = e
	}
	l.front = e
	l.n++
}

func (l *list) remove(e *entry) {
	if e.prev != nil {
		e.prev.next = e.next
	} else {
		l.front = e.next
	}
	if e.next != nil {
		e.next.prev = e.prev
	} else {
		l.back = e.prev
	}
	e.prev, e.next = nil, nil
	l.n--
}

// prepend puts every key of o in front of l, in the order they had, and leaves o
// empty. It costs the same however long the lists are.
func (l *list) prepend(o *list) {
	switch {
	case o.n == 0:
		return
	case l.n == 0:
		*l = *o
	default:
		o.back.next = l.front
		l.front.prev = o.back
		l.front = o.front
		l.n += o.n
	}
	*o = list{}
}

func (l *list) moveToFront(e *entry) {
	if l.front != e {
		l.remove(e)
		l.pushFront(e)
	}
}

// oldestExcept returns the back of the list, or the one before it when the
// back is keep, the key a write is replacing. It is nil when nothing else is left.
func (l *list) oldestExcept(keep *entry) *entry {
	if v := l.back; v != nil && v == keep {
		return v.prev
	}
	return l.back
}
