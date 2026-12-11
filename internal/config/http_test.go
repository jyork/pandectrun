package config

import (
	"testing"
	"time"
)

// TestLoadHTTP verifies safe defaults and rejection of invalid transport settings.
func TestLoadHTTP(t *testing.T) {
	cfg, err := loadHTTP(func(string) (string, bool) {
		return "", false
	})
	if err != nil || cfg.Address != "127.0.0.1:8080" || cfg.ReadTimeout != 10*time.Second || cfg.MaxBodyBytes != 1048576 {
		t.Fatalf("unexpected defaults: %+v, %v", cfg, err)
	}
	for key, value := range map[string]string{
		"PANDECTRUN_HTTP_ADDRESS":        "0.0.0.0:8080",
		"PANDECTRUN_HTTP_READ_TIMEOUT":   "0s",
		"PANDECTRUN_HTTP_MAX_BODY_BYTES": "-1",
	} {
		_, err := loadHTTP(func(name string) (string, bool) {
			return value, name == key
		})
		if err == nil {
			t.Fatalf("expected rejection of %s", key)
		}
	}
}
