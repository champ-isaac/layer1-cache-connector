package inmemory

import (
	"github.com/champ-isaac/layer1-cache-connector/inmemory/internal/core"
)

// entry and list are the types of package core, under their short names. They
// are in core so the eviction policies in inmemory/internal/evict can use them without
// importing this package.
type (
	entry = core.Entry
	list  = core.List
)
