package postgres

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestCredentialPolicy rejects inline credentials, implicit password/service
// environment variables, insecure remote connections and ambiguous options.
func TestCredentialPolicy(t *testing.T) {
	t.Setenv("PGPASSWORD", "")
	t.Setenv("PGSERVICE", "")
	for _, dsn := range []string{
		"postgres://user:secret@localhost/db?sslmode=disable",
		"postgres://user@localhost/db?password=secret&sslmode=disable",
		"host=localhost password=secret",
		"postgres://user@remote/db?sslmode=disable",
		"postgres://user@localhost/db",
		"postgres://user@localhost/db?sslmode=disable&host=remote",
		"postgres://user@localhost/db?sslmode=disable&sslmode=verify-full",
		"postgres://user@localhost/db?sslmode=disable&service=example",
	} {
		if _, err := parsePoolConfig(dsn, ""); err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatal("expected sanitized credential policy error")
		}
	}
	dsn := "postgres://user@localhost/db?sslmode=disable"
	t.Setenv("PGPASSWORD", "secret")
	if _, err := parsePoolConfig(dsn, ""); err == nil {
		t.Fatal("accepted PGPASSWORD")
	}
	t.Setenv("PGPASSWORD", "")
	t.Setenv("PGSERVICE", "example")
	if _, err := parsePoolConfig(dsn, ""); err == nil {
		t.Fatal("accepted PGSERVICE")
	}
}

// TestPasswordFile verifies file loading, whitespace preservation, rejection
// of missing or malformed files, and conflicting native credential sources.
func TestPasswordFile(t *testing.T) {
	t.Setenv("PGPASSWORD", "")
	t.Setenv("PGSERVICE", "")
	t.Setenv("PGPASSFILE", "")
	t.Setenv("HOME", t.TempDir())
	t.Setenv("APPDATA", t.TempDir())
	dsn := "postgres://user@localhost/db?sslmode=disable"
	path := filepath.Join(t.TempDir(), "password")
	requireSuccess(t, os.WriteFile(path, []byte(" secret \r\n"), 0600))
	cfg, err := parsePoolConfig(dsn, path)
	requireSuccess(t, err)
	if cfg.ConnConfig.Password != " secret " {
		t.Fatal("password whitespace changed")
	}
	for _, value := range []string{"", "a\nb", "a\x00b"} {
		requireSuccess(t, os.WriteFile(path, []byte(value), 0600))
		if _, err := parsePoolConfig(dsn, path); err == nil {
			t.Fatal("accepted malformed password file")
		}
	}
	if _, err := parsePoolConfig(dsn, path+".missing"); err == nil {
		t.Fatal("accepted missing password file")
	}
	t.Setenv("PGPASSFILE", path)
	if _, err := parsePoolConfig(dsn, path); err == nil {
		t.Fatal("accepted conflicting password files")
	}
}

// TestNativePasswordFile verifies native pgpass support and passwordless
// configuration without opening a database connection.
func TestNativePasswordFile(t *testing.T) {
	t.Setenv("PGPASSWORD", "")
	t.Setenv("PGSERVICE", "")
	path := filepath.Join(t.TempDir(), "pgpass")
	requireSuccess(t, os.WriteFile(path, []byte("localhost:5432:db:user:example\n"), 0600))
	t.Setenv("PGPASSFILE", path)
	cfg, err := parsePoolConfig("postgres://user@localhost:5432/db?sslmode=disable", "")
	requireSuccess(t, err)
	if cfg.ConnConfig.Password != "example" {
		t.Fatal("native password file not loaded")
	}
	cfg, err = parsePoolConfig("postgres://user@localhost:5432/other?sslmode=disable", "")
	requireSuccess(t, err)
	if cfg.ConnConfig.Password != "" {
		t.Fatal("unexpected password for unmatched database")
	}
}
