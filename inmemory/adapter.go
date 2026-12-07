package inmemory

import (
	"context"
	"time"

	cache "github.com/champ-isaac/layer1-cache-connector"
)

func NewCache(c *Client) cache.Cache { return adapter{c} }

type adapter struct{ client *Client }

func (a adapter) Get(ctx context.Context, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	v, ok := a.client.Get(key)
	if !ok {
		return nil, cache.ErrNotFound
	}
	return []byte(v), nil
}

func (a adapter) Set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return a.client.TrySet(key, string(value), ttl)
}

func (a adapter) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	a.client.Delete(key)
	return nil
}

func (a adapter) Ping(ctx context.Context) error { return ctx.Err() }
func (a adapter) Close() error                   { return a.client.Close() }
