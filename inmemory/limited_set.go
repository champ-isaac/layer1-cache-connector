package inmemory

import (
	"fmt"
	"time"

	cache "github.com/champ-isaac/layer1-cache-connector"
)

var never = time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)

func (c *Client) setLimited(key, value string, expires time.Time) error {
	l := c.lim
	size := int64(len(key)+len(value)) + entryOverhead
	if size > l.max {
		return fmt.Errorf("inmemory: an entry of %d bytes is larger than max_memory of %d bytes: %w", size, l.max, cache.ErrOutOfMemory)
	}
	e := c.data[key]
	var old int64
	if e != nil {
		old = e.Size
	}
	fresh := e == nil
	if fresh && l.an != nil {
		l.an.Announce(key)
	}
	for l.used-old+size > l.max {
		now := c.now()
		if l.ev != nil && c.reclaimExpired(now, e) {
			continue
		}
		v := l.victim(now, e)
		if v == nil && e != nil && e.Expired(now) {
			delete(c.data, key)
			l.unlink(e)
			e, old = nil, 0
			continue
		}
		if v == nil && c.reclaimExpired(now, e) {
			continue
		}
		if v == nil {
			why := "no other key has a ttl, which a volatile policy needs to evict"
			if !l.spec.Evictable(true) {
				why = "the policy is noeviction"
			}
			return fmt.Errorf("inmemory: max_memory of %d bytes is full and %s: %w", l.max, why, cache.ErrOutOfMemory)
		}
		delete(c.data, v.Key)
		l.unlink(v)
	}
	if e == nil {
		e = &entry{Key: key, Pos: len(l.all)}
		l.all = append(l.all, e)
		c.data[key] = e
		fresh = true
	}
	had, has := !e.Expires.IsZero(), !expires.IsZero()
	switch {
	case has && !had:
		e.Vpos = len(l.volatile)
		l.volatile = append(l.volatile, e)
	case had && !has:
		l.volatile = swapDelete(l.volatile, e.Vpos, vposOf)
	}
	l.used += size - old
	e.Value, e.Expires, e.Size = value, expires, size
	if !fresh && l.rs != nil {
		l.rs.Resized(e, size-old)
	}
	if has && expires.Before(l.nextExpiry) {
		l.nextExpiry = expires
	}
	switch {
	case l.ev == nil:
		c.tick.Add(1)
		c.touch(e)
	case fresh:
		l.ev.Add(e)
	default:
		l.ev.Hit(e)
	}
	return nil
}

func (c *Client) reclaimExpired(now time.Time, keep *entry) bool {
	l := c.lim
	if now.Before(l.nextExpiry) {
		return false
	}
	freed := false
	next := never
	for i := len(l.volatile) - 1; i >= 0; i-- {
		e := l.volatile[i]
		if e != keep && e.Expired(now) {
			delete(c.data, e.Key)
			l.unlink(e)
			freed = true
		} else if e.Expires.Before(next) {
			next = e.Expires
		}
	}
	l.nextExpiry = next
	return freed
}
