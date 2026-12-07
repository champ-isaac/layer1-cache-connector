package tests

import (
	"testing"
	"time"

	cache "github.com/champ-isaac/layer1-cache-connector"
	"github.com/champ-isaac/layer1-cache-connector/cachetest"
	"github.com/champ-isaac/layer1-cache-connector/inmemory"
)

func TestJSONHelpers(t *testing.T) {
	cachetest.RunJSON(t, func(t *testing.T) cache.Cache {
		return inmemory.NewCache(inmemory.New(inmemory.WithCleanupInterval(time.Hour)))
	}, nil)
}
