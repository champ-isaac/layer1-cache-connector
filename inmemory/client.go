package inmemory

import (
	"sync"
	"sync/atomic"
	"time"
)

type Client struct {
	mu       sync.RWMutex
	data     map[string]*entry
	now      func() time.Time
	interval time.Duration
	lim      *limiter
	tick     atomic.Uint64 // counts writes. An entry's recency is the tick of its last use

	stop     chan struct{}
	stopOnce sync.Once
	done     chan struct{}
}

func New(opts ...Option) *Client {
	c := &Client{
		data:     make(map[string]*entry),
		now:      time.Now,
		interval: time.Minute,
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
	}
	for _, opt := range opts {
		opt(c)
	}
	if c.lim != nil && c.lim.max <= 0 {
		c.lim = nil
	}
	go c.janitor()
	return c
}

func (c *Client) Get(key string) (string, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	e, ok := c.data[key]
	// expired already treats a zero deadline as never, so the first test only
	// spares the clock read for a key with no ttl.
	if !ok || (!e.Expires.IsZero() && e.Expired(c.now())) {
		return "", false
	}
	if c.lim != nil {
		c.touch(e)
	}
	return e.Value, true
}

// Set stores value under key, as TrySet does, and discards its error. With
// WithMaxMemory a write that does not fit is dropped and the old value stays.
// Use TrySet to see that error.
func (c *Client) Set(key, value string, ttl time.Duration) {
	_ = c.TrySet(key, value, ttl)
}

// TrySet stores value under key. A ttl of zero or less never expires. With
// WithMaxMemory it first evicts keys by the eviction policy until the entry
// fits, and returns an error that wraps cache.ErrOutOfMemory when it cannot.
// The old value of key then stays in place.
func (c *Client) TrySet(key, value string, ttl time.Duration) error {
	var expires time.Time
	if ttl > 0 {
		expires = c.now().Add(ttl)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lim != nil {
		return c.setLimited(key, value, expires)
	}
	e, ok := c.data[key]
	if !ok {
		e = &entry{Key: key}
		c.data[key] = e
	}
	e.Value, e.Expires = value, expires
	return nil
}

func (c *Client) Delete(key string) {
	c.mu.Lock()
	if c.lim != nil {
		c.lim.unlink(c.data[key])
	}
	delete(c.data, key)
	c.mu.Unlock()
}

func (c *Client) Close() error {
	c.stopOnce.Do(func() { close(c.stop) })
	<-c.done
	return nil
}
