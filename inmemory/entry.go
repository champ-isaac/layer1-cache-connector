package inmemory

import (
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/core"
)

// entry is core.Entry under its short name. It is in core so the eviction
// policies in inmemory/internal/evict can use it without importing this package.
type entry = core.Entry
