# Database credential policy

PandectRun accepts password-free PostgreSQL URLs only. Keyword DSNs, service
selection, multiple hosts, inline passwords, PGPASSWORD and unrecognized URL
options are rejected. The application does not mutate process environment.
Use sslmode=verify-full for remote connections; sslmode=disable is allowed
only for explicit loopback development connections. Configure a trusted CA
with sslrootcert when needed. Do not use development settings in production.

Set PANDECTRUN_POSTGRES_PASSWORD_FILE to a protected file containing a single
password, optionally terminated by LF or CRLF. Other whitespace is preserved.
The file is read at startup; restart after credential rotation. Native pgpass
files (PGPASSFILE, passfile URL option, or pgx default location) remain supported.
Do not combine an explicit password file with a native password source.
Passwordless authentication is supported when the server is configured for it;
client certificate paths can be provided using sslcert and sslkey.

Restrict file access to the application identity using filesystem permissions
or platform ACLs. Docker Compose mounts a local file as a secret and initializes
PostgreSQL using POSTGRES_PASSWORD_FILE. Kubernetes or external secret delivery
systems can mount a file without application SDKs. Files and process memory
still contain plaintext credentials; this is not protection against privileged
host inspection. Native pgx password-file permission enforcement is not assumed.
Do not log connection configurations, credentials or secret file contents.

Integration tests use PANDECTRUN_POSTGRES_TEST_DSN and optionally
PANDECTRUN_POSTGRES_TEST_PASSWORD_FILE (absolute path recommended because Go
tests run in package directories). CI creates a random disposable password file
and removes its database and secret after testing. Existing Compose volumes
retain their original database password; rotate the role separately before
changing the file. Never use a production database for integration tests.

The existing externally managed pool constructor is a trusted programmatic
injection boundary; the startup policy applies to Open and test configuration,
not pools created by external callers. No new Go dependencies are required.
