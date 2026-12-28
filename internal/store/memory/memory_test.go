package memory

import (
	"testing"

	"github.com/paradisehuman/relayq/internal/store"
	"github.com/paradisehuman/relayq/internal/store/storetest"
)

func TestContract(t *testing.T) {
	storetest.Run(t, func(*testing.T) store.Store { return New() })
}
