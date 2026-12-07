package tests

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	cache "github.com/champ-isaac/layer1-cache-connector"
	"github.com/champ-isaac/layer1-cache-connector/cachetest"
	"github.com/champ-isaac/layer1-cache-connector/inmemory"
)

func TestCacheContract(t *testing.T) {
	cachetest.Run(t, func(t *testing.T) cache.Cache {
		return inmemory.NewCache(inmemory.New(inmemory.WithCleanupInterval(time.Hour)))
	}, nil)
}

func TestFactory(t *testing.T) {
	ctx := context.Background()

	c, err := cache.Open(ctx, "inmemory:")
	require.NoError(t, err)
	require.NoError(t, c.Set(ctx, "k", []byte("v"), 0))
	require.NoError(t, c.Close())

	c, err = cache.Open(ctx, "inmemory:?cleanup_interval=5s")
	require.NoError(t, err)
	require.NoError(t, c.Close())

	for _, bad := range []string{"inmemory:?cleanup_interval=soon", "inmemory:?cleanup_interval=-1s"} {
		_, err = cache.Open(ctx, bad)
		assert.Error(t, err, bad)
	}
}

func TestCacheCanceledContext(t *testing.T) {
	c := inmemory.NewCache(inmemory.New())
	defer func() { assert.NoError(t, c.Close()) }()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	assert.ErrorIs(t, c.Set(ctx, "k", []byte("v"), 0), context.Canceled)
	assert.ErrorIs(t, c.Delete(ctx, "k"), context.Canceled)
	assert.ErrorIs(t, c.Ping(ctx), context.Canceled)
}
