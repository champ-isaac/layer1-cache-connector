package inmemory

import (
	"context"
	"fmt"
	"net/url"
	"time"

	cache "github.com/champ-isaac/layer1-cache-connector"
)

func init() { cache.Register("inmemory", factory) }

func factory(_ context.Context, u *url.URL) (cache.Cache, error) {
	var opts []Option
	if s := u.Query().Get("cleanup_interval"); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("inmemory: bad cleanup_interval %q", s)
		}
		opts = append(opts, WithCleanupInterval(d))
	}
	l, err := cache.LimitsWithDefault(u.Query())
	if err != nil {
		return nil, err
	}
	opts = append(opts, WithMaxMemory(l.MaxMemory), WithEvictionPolicy(l.Policy))
	return NewCache(New(opts...)), nil
}
