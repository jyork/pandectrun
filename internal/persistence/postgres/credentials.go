package postgres

import (
	"errors"
	"net/url"
	"os"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

// parsePoolConfig restricts connection strings to password-free PostgreSQL URLs,
// then delegates native password-file and certificate handling to pgx.
// An explicit password file cannot override a matching native password entry.
func parsePoolConfig(dsn, passwordFile string) (*pgxpool.Config, error) {
	if os.Getenv("PGPASSWORD") != "" || os.Getenv("PGSERVICE") != "" {
		return nil, errors.New("PGPASSWORD and PGSERVICE are not supported")
	}
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") ||
		u.User == nil || u.User.Username() == "" || u.Hostname() == "" || u.Fragment != "" {
		return nil, errors.New("PostgreSQL requires a password-free connection URL")
	}
	if _, present := u.User.Password(); present {
		return nil, errors.New("passwords in PostgreSQL connection URLs are prohibited")
	}
	query, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, errors.New("invalid PostgreSQL connection options")
	}
	// Allow only known non-secret options. In particular, service files,
	// password parameters and host overrides must not bypass URL validation.
	for key, values := range query {
		switch key {
		case "sslmode", "sslrootcert", "sslcert", "sslkey", "passfile", "connect_timeout", "application_name":
			if len(values) != 1 {
				return nil, errors.New("duplicate PostgreSQL connection option")
			}
		default:
			return nil, errors.New("unsupported PostgreSQL connection option")
		}
	}
	mode := query.Get("sslmode")
	if mode != "verify-full" {
		// Only explicit loopback development connections may disable TLS.
		host := u.Hostname()
		if mode != "disable" || (host != "localhost" && host != "127.0.0.1" && host != "::1") ||
			strings.Contains(u.Host, ",") {
			return nil, errors.New("PostgreSQL requires sslmode=verify-full except for explicit loopback development connections")
		}
	}
	if strings.Contains(u.Host, ",") {
		return nil, errors.New("multiple PostgreSQL hosts are not supported")
	}
	if passwordFile != "" && (query.Has("passfile") || os.Getenv("PGPASSFILE") != "") {
		return nil, errors.New("conflicting PostgreSQL password file sources")
	}
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("invalid PostgreSQL connection configuration")
	}
	if passwordFile != "" {
		if config.ConnConfig.Password != "" {
			return nil, errors.New("conflicting PostgreSQL password sources")
		}
		password, err := os.ReadFile(passwordFile)
		if err != nil {
			return nil, errors.New("could not read PostgreSQL password file")
		}
		// Remove one optional LF or CRLF terminator, preserving other whitespace.
		value := strings.TrimSuffix(string(password), "\n")
		value = strings.TrimSuffix(value, "\r")
		if value == "" || strings.ContainsAny(value, "\r\n\x00") {
			return nil, errors.New("invalid PostgreSQL password file contents")
		}
		config.ConnConfig.Password = value
	}
	return config, nil
}
