package sqlite_test

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/Joaquinkabdot/hookrelay/internal/store/sqlite"
	"github.com/Joaquinkabdot/hookrelay/internal/store/storetest"
)

func open(t *testing.T, path string) *sqlite.Store {
	t.Helper()
	s, err := sqlite.Open(context.Background(), path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func TestContract(t *testing.T) {
	storetest.Run(t, func(t *testing.T) storetest.Store {
		return open(t, filepath.Join(t.TempDir(), "hookrelay.db"))
	})
}

func TestMigrationsAreIdempotent(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hookrelay.db")
	first, err := sqlite.Open(context.Background(), path)
	if err != nil {
		t.Fatalf("first Open: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Reopening an already-migrated database must not re-apply migrations.
	open(t, path)
}
