package postgres

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"
)

// TestOpenInvalidConfiguration verifies that malformed DSNs do not expose
// credentials and that cancelled startup contexts are respected.
func TestOpenInvalidConfiguration(t *testing.T) {
	r, err := Open(context.Background(), "postgres://user:secret@localhost:bad/db", "")
	if r != nil || err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatal("expected sanitized configuration error")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	r, err = Open(ctx, "", "")
	if r != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("expected cancelled startup")
	}
}

// TestOpenOwnedPool verifies that Open establishes connectivity and Close
// releases the owned pool, including when Close is called repeatedly.
func TestOpenOwnedPool(t *testing.T) {
	dsn := os.Getenv("PANDECTRUN_POSTGRES_TEST_DSN")
	if dsn == "" {
		t.Skip("PANDECTRUN_POSTGRES_TEST_DSN is not configured")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := Open(ctx, dsn, os.Getenv("PANDECTRUN_POSTGRES_TEST_PASSWORD_FILE"))
	requireSuccess(t, err)
	t.Cleanup(r.Close)
	requireSuccess(t, r.pool.Ping(ctx))
	r.Close()
	r.Close()
	if err := r.pool.Ping(ctx); err == nil {
		t.Fatal("owned pool remained open")
	}
}

// TestCloseBorrowedPool verifies that closing a repository constructed with
// NewExecutionRepository does not close the caller-owned connection pool.
func TestCloseBorrowedPool(t *testing.T) {
	r := migratedRepository(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r.Close()
	r.Close()
	requireSuccess(t, r.pool.Ping(ctx))
}
