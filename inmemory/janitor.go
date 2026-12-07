package inmemory

import (
	"time"
)

func (c *Client) janitor() {
	defer close(c.done)
	t := time.NewTicker(c.interval)
	defer t.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-t.C:
			c.sweep()
		}
	}
}

func (c *Client) sweep() {
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, e := range c.data {
		if e.Expired(now) {
			delete(c.data, k)
			if c.lim != nil {
				c.lim.unlink(e)
			}
		}
	}
}
