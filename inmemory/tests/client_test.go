package tests

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/champ-isaac/layer1-cache-connector/inmemory"
)

func TestClientCloseTwice(t *testing.T) {
	c := inmemory.New()
	assert.NoError(t, c.Close())
	assert.NoError(t, c.Close())
}
