package memory_test

import (
	"testing"

	"github.com/Joaquinkabdot/hookrelay/internal/store/memory"
	"github.com/Joaquinkabdot/hookrelay/internal/store/storetest"
)

func TestContract(t *testing.T) {
	storetest.Run(t, func(*testing.T) storetest.Store { return memory.New() })
}
