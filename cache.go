// Package cache puts one small interface, Cache, in front of a key-value cache.
// A backend registers itself by name when its package is imported, and Open,
// FromFile, FromConfig and FromEnv pick one at run time.
package cache

import (
	"context"
	"errors"
	"time"
)

// ErrNotFound is what Get returns for a key that is not in the cache: never
// set, deleted or expired. Test for it with errors.Is.
var ErrNotFound = errors.New("cache: key not found")

// Cache is a key-value store with a lifetime per key. Every backend behaves the
// same way, and the cachetest package checks it:
//
//   - Set with a ttl of zero or less never expires. A positive ttl expires after
//     that long, and a later Set replaces the old ttl.
//   - Get returns ErrNotFound for a missing or expired key. The slice it returns
//     is the caller's to change, and so is the one passed to Set.
//   - Delete of a missing key is not an error.
//   - A call with a canceled context returns an error and changes nothing.
//   - All methods are safe for concurrent use.
type Cache interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Set(ctx context.Context, key string, value []byte, ttl time.Duration) error
	Delete(ctx context.Context, key string) error
	Ping(ctx context.Context) error
	Close() error
}
