package inmemory

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	cache "github.com/champ-isaac/layer1-cache-connector"
	"github.com/champ-isaac/layer1-cache-connector/cachetest"
)

// twoSmall is the limit that holds exactly two entries with a 2 byte key and a
// 1 byte value, whatever entryOverhead is.
const twoSmall = 2 * (2 + 1 + entryOverhead)

func TestCacheContract(t *testing.T) {
	cachetest.Run(t, func(t *testing.T) cache.Cache {
		return NewCache(New(WithCleanupInterval(time.Hour)))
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

func TestFactoryLimits(t *testing.T) {
	ctx := context.Background()

	c, err := cache.Open(ctx, "inmemory:?max_memory=64mb&eviction_policy=allkeys-lru")
	require.NoError(t, err)
	require.NoError(t, c.Close())

	c, err = cache.Open(ctx, "inmemory:?max_memory=201&eviction_policy=allkeys-lru")
	require.NoError(t, err)
	for i := range 4 {
		require.NoError(t, c.Set(ctx, fmt.Sprintf("k%d", i), []byte("x"), 0))
	}
	_, err = c.Get(ctx, "k0")
	assert.ErrorIs(t, err, cache.ErrNotFound)
	v, err := c.Get(ctx, "k3")
	require.NoError(t, err)
	assert.Equal(t, []byte("x"), v)
	require.NoError(t, c.Close())

	c, err = cache.Open(ctx, fmt.Sprintf("inmemory:?max_memory=%d", twoSmall))
	require.NoError(t, err)
	require.NoError(t, c.Set(ctx, "k0", []byte("x"), 0))
	require.NoError(t, c.Set(ctx, "k1", []byte("x"), 0))
	err = c.Set(ctx, "k2", []byte("x"), 0)
	assert.True(t, errors.Is(err, cache.ErrOutOfMemory), "Set over the limit returned %v, want ErrOutOfMemory", err)
	assert.ErrorIs(t, c.Set(ctx, "k0", make([]byte, 200), 0), cache.ErrOutOfMemory)
	v, err = c.Get(ctx, "k0")
	require.NoError(t, err)
	assert.Equal(t, []byte("x"), v)
	require.NoError(t, c.Close())

	for _, bad := range []string{
		"inmemory:?max_memory=lots",
		"inmemory:?max_memory=-1",
		"inmemory:?max_memory=64mb&eviction_policy=lruu",
		"inmemory:?eviction_policy=sometimes",
	} {
		_, err = cache.Open(ctx, bad)
		assert.Error(t, err, bad)
	}
}

func TestCacheCanceledContext(t *testing.T) {
	c := NewCache(New())
	defer func() { assert.NoError(t, c.Close()) }()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	assert.ErrorIs(t, c.Set(ctx, "k", []byte("v"), 0), context.Canceled)
	assert.ErrorIs(t, c.Delete(ctx, "k"), context.Canceled)
	assert.ErrorIs(t, c.Ping(ctx), context.Canceled)
}

func openClient(t *testing.T, dsn string) (cache.Cache, *Client) {
	t.Helper()
	c, err := cache.Open(context.Background(), dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c, c.(adapter).client
}

func restoreDefaultMaxMemory(t *testing.T) {
	t.Helper()
	prev := cache.DefaultMaxMemory()
	t.Cleanup(func() { cache.SetDefaultMaxMemory(prev) })
}

func TestCacheWithNoConfigurationEnforcesTheDefaultLimit(t *testing.T) {
	restoreDefaultMaxMemory(t)
	ctx := context.Background()
	c, client := openClient(t, "inmemory:")
	require.NotNil(t, client.lim, "no configuration still means a limit")
	assert.Equal(t, int64(256*1024*1024), client.lim.max)
	assert.Equal(t, cache.AllKeysLRU.Spec(), client.lim.spec)

	big := make([]byte, 64<<20)
	for i := range 3 {
		require.NoError(t, c.Set(ctx, fmt.Sprintf("k%d", i), big, 0))
	}
	_, err := c.Get(ctx, "k0")
	require.NoError(t, err, "k0 is now the most recently used, k1 the least")

	require.NoError(t, c.Set(ctx, "k3", big, 0), "a fourth 64 MiB value does not fit in 256 MiB, so the cache evicts and accepts it")
	_, err = c.Get(ctx, "k1")
	assert.ErrorIs(t, err, cache.ErrNotFound, "the least recently used key was evicted")
	for _, k := range []string{"k0", "k2", "k3"} {
		_, err = c.Get(ctx, k)
		assert.NoError(t, err, k)
	}
	assert.LessOrEqual(t, client.lim.used, client.lim.max)
}

func TestExplicitPolicyIsRespectedUnderTheDefaultLimit(t *testing.T) {
	restoreDefaultMaxMemory(t)
	cache.SetDefaultMaxMemory(twoSmall)
	ctx := context.Background()

	fill := func(c cache.Cache) error {
		for i := range 3 {
			if err := c.Set(ctx, fmt.Sprintf("k%d", i), []byte("x"), 0); err != nil {
				return err
			}
		}
		return nil
	}

	c, client := openClient(t, "inmemory:")
	assert.Equal(t, cache.AllKeysLRU.Spec(), client.lim.spec)
	require.NoError(t, fill(c), "with the default policy a full cache keeps accepting writes")
	_, err := c.Get(ctx, "k0")
	assert.ErrorIs(t, err, cache.ErrNotFound)

	c, client = openClient(t, "inmemory:?eviction_policy=noeviction")
	assert.Equal(t, int64(twoSmall), client.lim.max, "the default limit still applies")
	assert.Equal(t, cache.NoEviction.Spec(), client.lim.spec)
	require.ErrorIs(t, fill(c), cache.ErrOutOfMemory, "an explicit noeviction is not replaced")

	c, client = openClient(t, "inmemory:?eviction_policy=allkeys-random")
	assert.Equal(t, cache.AllKeysRandom.Spec(), client.lim.spec)
	require.NoError(t, fill(c))

	c, client = openClient(t, "inmemory:?eviction_policy=volatile-lru")
	assert.Equal(t, cache.VolatileLRU.Spec(), client.lim.spec)
	err = fill(c)
	require.ErrorIs(t, err, cache.ErrOutOfMemory, "volatile-lru with no ttl on any key rejects, as before")

	c, client = openClient(t, fmt.Sprintf("inmemory:?max_memory=%d", twoSmall))
	assert.Equal(t, cache.NoEviction.Spec(), client.lim.spec, "a limit you set yourself keeps noeviction")
	require.ErrorIs(t, fill(c), cache.ErrOutOfMemory)
}

func TestUserLimitAndOverrideReachTheInmemoryCache(t *testing.T) {
	restoreDefaultMaxMemory(t)

	_, client := openClient(t, "inmemory:?max_memory=1mb")
	assert.Equal(t, int64(1<<20), client.lim.max, "the user's limit replaces the default")

	_, client = openClient(t, "inmemory:?max_memory=1gb")
	assert.Equal(t, int64(1<<30), client.lim.max)

	_, client = openClient(t, "inmemory:?max_memory=0")
	assert.Nil(t, client.lim, "an explicit 0 is still unlimited")

	_, client = openClient(t, "inmemory:?eviction_policy=allkeys-lru")
	assert.Equal(t, int64(256<<20), client.lim.max, "a policy alone acts on the default limit")
	assert.Equal(t, cache.AllKeysLRU.Spec(), client.lim.spec)

	cache.SetDefaultMaxMemory(2 << 20)
	_, client = openClient(t, "inmemory:")
	assert.Equal(t, int64(2<<20), client.lim.max, "the import-time override applies")
	_, client = openClient(t, "inmemory:?max_memory=1mb")
	assert.Equal(t, int64(1<<20), client.lim.max)

	cache.SetDefaultMaxMemory(0)
	_, client = openClient(t, "inmemory:")
	assert.Nil(t, client.lim, "an app can turn the default off")
}

func TestNewStaysUnlimitedWithoutOptions(t *testing.T) {
	c := New(WithCleanupInterval(time.Hour))
	t.Cleanup(func() { _ = c.Close() })
	assert.Nil(t, c.lim)
}
