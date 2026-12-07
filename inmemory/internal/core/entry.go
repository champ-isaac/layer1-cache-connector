// Package core holds the types that package inmemory and the eviction policies
// under inmemory/internal/evict share: the entry a key lives in and the lists threaded
// through it. They live here, in a package of their own, because inmemory
// imports every policy and a policy cannot import inmemory back. The package is
// internal, so nothing outside inmemory can use it, and the exported names are
// only exported so the policy packages can reach them.
package core

import (
	"sync/atomic"
	"time"
)

// Entry is one key of the cache. The size of this struct is accounted for in
// inmemory.entryStructBytes, and a test there fails when it grows past the
// allocator size class that number stands for.
type Entry struct {
	Key     string
	Value   string
	Expires time.Time
	Size    int64
	Last    atomic.Uint64
	Freq    atomic.Uint32
	Pos     int
	Vpos    int

	// Used by the local eviction policies only (see inmemory.evictor). Prev and
	// Next thread the entry onto one list. Visited is set by a read and cleared
	// by the clock hand or the sieve hand.
	Prev, Next *Entry
	Visited    atomic.Bool
	Seg        uint8 // which of its policy's lists the entry is on

	// Used by lfu.AgingEv only, which leaves its count in the bucket and not in
	// Freq, so that aging a bucket ages all its entries at once. It may name a
	// bucket that has since been merged into another (see Bucket.Into).
	Bucket *Bucket
}

// Expired reports whether the entry has a ttl that is over at now.
func (e *Entry) Expired(now time.Time) bool {
	return !e.Expires.IsZero() && !now.Before(e.Expires)
}

// Bucket is the list of the keys of one use count, for the two LFU policies. It
// sits here and not in package lfu because Entry points at it.
type Bucket struct {
	Freq          uint32
	Q             List
	Lower, Higher *Bucket
	Into          *Bucket // lfu.AgingEv only: the bucket this one was merged into
}
