package config

import (
	"errors"
	"net"
	"os"
	"strconv"
	"time"
)

// HTTPConfig contains transport settings independent of repository configuration.
type HTTPConfig struct {
	Address         string
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	IdleTimeout     time.Duration
	ShutdownTimeout time.Duration
	MaxBodyBytes    int64
}

// LoadHTTP reads HTTP settings from the environment and returns validated defaults
// or an error identifying the invalid setting without exposing its value.
func LoadHTTP() (HTTPConfig, error) {
	return loadHTTP(os.LookupEnv)
}

func loadHTTP(lookup func(string) (string, bool)) (HTTPConfig, error) {
	cfg := HTTPConfig{
		Address: "127.0.0.1:8080", ReadTimeout: 10 * time.Second,
		WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second,
		ShutdownTimeout: 30 * time.Second, MaxBodyBytes: 1048576,
	}
	if value, ok := lookup("PANDECTRUN_HTTP_ADDRESS"); ok {
		cfg.Address = value
	}
	host, port, err := net.SplitHostPort(cfg.Address)
	ip := net.ParseIP(host)
	p, portErr := strconv.Atoi(port)
	if err != nil || ip == nil || !ip.IsLoopback() || portErr != nil || p < 1 || p > 65535 {
		return HTTPConfig{}, errors.New("PANDECTRUN_HTTP_ADDRESS must specify a loopback IP and valid port")
	}
	for _, setting := range []struct {
		key    string
		target *time.Duration
	}{
		{"PANDECTRUN_HTTP_READ_TIMEOUT", &cfg.ReadTimeout},
		{"PANDECTRUN_HTTP_WRITE_TIMEOUT", &cfg.WriteTimeout},
		{"PANDECTRUN_HTTP_IDLE_TIMEOUT", &cfg.IdleTimeout},
		{"PANDECTRUN_SHUTDOWN_TIMEOUT", &cfg.ShutdownTimeout},
	} {
		if value, ok := lookup(setting.key); ok {
			d, err := time.ParseDuration(value)
			if err != nil || d <= 0 {
				return HTTPConfig{}, errors.New(setting.key + " must be a positive duration")
			}
			*setting.target = d
		}
	}
	if value, ok := lookup("PANDECTRUN_HTTP_MAX_BODY_BYTES"); ok {
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil || n <= 0 {
			return HTTPConfig{}, errors.New("PANDECTRUN_HTTP_MAX_BODY_BYTES must be positive")
		}
		cfg.MaxBodyBytes = n
	}
	return cfg, nil
}
