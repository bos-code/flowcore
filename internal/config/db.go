package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// DefaultDBMaxConns is the default maximum number of pooled PostgreSQL connections.
	DefaultDBMaxConns int32 = 10
	// DefaultDBMinConns is the default minimum number of pooled PostgreSQL connections.
	DefaultDBMinConns int32 = 0
	// DefaultDBConnectTimeout is the default TCP/TLS/startup dial timeout for PostgreSQL.
	DefaultDBConnectTimeout = 5 * time.Second
	// DefaultDBQueryTimeout is the default per-query deadline applied by the store.
	DefaultDBQueryTimeout = 5 * time.Second
	// DefaultDBHealthTimeout is the default readiness/health-check deadline.
	// It is intentionally <= DefaultDBQueryTimeout so health probes never outlive
	// the default query deadline.
	DefaultDBHealthTimeout = 2 * time.Second
	// DefaultDBMaxConnLifetime is the default maximum lifetime of a pooled connection.
	DefaultDBMaxConnLifetime = 30 * time.Minute
	// DefaultDBMaxConnIdleTime is the default maximum idle duration before a connection is closed.
	DefaultDBMaxConnIdleTime = 5 * time.Minute
	// DefaultDBHealthCheckPeriod is the default interval between background idle connection checks.
	DefaultDBHealthCheckPeriod = 30 * time.Second

	// MaxDBConns is the upper bound for FLOWCORE_DB_MAX_CONNS.
	MaxDBConns int32 = 256
	// MaxDBConnectTimeout is the upper bound for FLOWCORE_DB_CONNECT_TIMEOUT.
	MaxDBConnectTimeout = 5 * time.Minute
	// MaxDBQueryTimeout is the upper bound for FLOWCORE_DB_QUERY_TIMEOUT.
	MaxDBQueryTimeout = 5 * time.Minute
	// MaxDBHealthTimeout is the upper bound for FLOWCORE_DB_HEALTH_TIMEOUT.
	MaxDBHealthTimeout = 1 * time.Minute
	// MaxDBMaxConnLifetime is the upper bound for FLOWCORE_DB_MAX_CONN_LIFETIME.
	MaxDBMaxConnLifetime = 24 * time.Hour
	// MaxDBHealthCheckPeriod is the upper bound for FLOWCORE_DB_HEALTH_CHECK_PERIOD.
	MaxDBHealthCheckPeriod = 1 * time.Hour
)

const redactedInvalidURL = "<redacted-invalid-url>"

// DatabaseConfig holds validated PostgreSQL connection pool and timeout settings.
//
// DatabaseURL is excluded from JSON encoding and redacted in String, LogValue,
// LogAttrs, SanitizedSummary, and all validation errors.
type DatabaseConfig struct {
	DatabaseURL       string `json:"-"`
	MaxConns          int32
	MinConns          int32
	ConnectTimeout    time.Duration
	QueryTimeout      time.Duration
	HealthTimeout     time.Duration
	MaxConnLifetime   time.Duration
	MaxConnIdleTime   time.Duration
	HealthCheckPeriod time.Duration
}

// DefaultDatabaseConfig returns a DatabaseConfig populated with the default pool
// bounds and timeouts for the supplied connection URL. Call Validate before use.
func DefaultDatabaseConfig(databaseURL string) DatabaseConfig {
	return DatabaseConfig{
		DatabaseURL:       databaseURL,
		MaxConns:          DefaultDBMaxConns,
		MinConns:          DefaultDBMinConns,
		ConnectTimeout:    DefaultDBConnectTimeout,
		QueryTimeout:      DefaultDBQueryTimeout,
		HealthTimeout:     DefaultDBHealthTimeout,
		MaxConnLifetime:   DefaultDBMaxConnLifetime,
		MaxConnIdleTime:   DefaultDBMaxConnIdleTime,
		HealthCheckPeriod: DefaultDBHealthCheckPeriod,
	}
}

// LoadDatabaseConfig reads and validates PostgreSQL pool configuration from process
// environment variables.
func LoadDatabaseConfig() (DatabaseConfig, error) {
	return LoadDatabaseConfigFrom(os.LookupEnv)
}

// LoadDatabaseConfigFrom reads and validates PostgreSQL pool configuration using
// the provided environment lookup function.
func LoadDatabaseConfigFrom(lookup func(string) (string, bool)) (DatabaseConfig, error) {
	if lookup == nil {
		return DatabaseConfig{}, errors.New("database config lookup function is required")
	}

	rawURL, ok := lookup("FLOWCORE_DATABASE_URL")
	if !ok || strings.TrimSpace(rawURL) == "" {
		return DatabaseConfig{}, errors.New("FLOWCORE_DATABASE_URL is required")
	}

	cfg := DefaultDatabaseConfig(rawURL)

	var err error
	if cfg.MaxConns, err = parseInt32Env(lookup, "FLOWCORE_DB_MAX_CONNS", DefaultDBMaxConns); err != nil {
		return DatabaseConfig{}, err
	}
	if cfg.MinConns, err = parseInt32Env(lookup, "FLOWCORE_DB_MIN_CONNS", DefaultDBMinConns); err != nil {
		return DatabaseConfig{}, err
	}
	if cfg.ConnectTimeout, err = parseDurationEnv(lookup, "FLOWCORE_DB_CONNECT_TIMEOUT", DefaultDBConnectTimeout); err != nil {
		return DatabaseConfig{}, err
	}
	if cfg.QueryTimeout, err = parseDurationEnv(lookup, "FLOWCORE_DB_QUERY_TIMEOUT", DefaultDBQueryTimeout); err != nil {
		return DatabaseConfig{}, err
	}
	if cfg.HealthTimeout, err = parseDurationEnv(lookup, "FLOWCORE_DB_HEALTH_TIMEOUT", DefaultDBHealthTimeout); err != nil {
		return DatabaseConfig{}, err
	}
	if cfg.MaxConnLifetime, err = parseDurationEnv(lookup, "FLOWCORE_DB_MAX_CONN_LIFETIME", DefaultDBMaxConnLifetime); err != nil {
		return DatabaseConfig{}, err
	}
	if cfg.MaxConnIdleTime, err = parseDurationEnv(lookup, "FLOWCORE_DB_MAX_CONN_IDLE_TIME", DefaultDBMaxConnIdleTime); err != nil {
		return DatabaseConfig{}, err
	}
	if cfg.HealthCheckPeriod, err = parseDurationEnv(lookup, "FLOWCORE_DB_HEALTH_CHECK_PERIOD", DefaultDBHealthCheckPeriod); err != nil {
		return DatabaseConfig{}, err
	}

	if err := cfg.Validate(); err != nil {
		return DatabaseConfig{}, err
	}
	return cfg, nil
}

// Validate enforces all URL, pool size, and timeout invariants on DatabaseConfig
// without ever embedding raw credentials or query tokens in returned errors.
func (c DatabaseConfig) Validate() error {
	if err := validateDatabaseURL(c.DatabaseURL); err != nil {
		return err
	}
	if c.MaxConns < 1 || c.MaxConns > MaxDBConns {
		return fmt.Errorf("FLOWCORE_DB_MAX_CONNS must be between 1 and %d (got %d)", MaxDBConns, c.MaxConns)
	}
	if c.MinConns < 0 || c.MinConns > c.MaxConns {
		return fmt.Errorf("FLOWCORE_DB_MIN_CONNS must be between 0 and FLOWCORE_DB_MAX_CONNS (%d) (got %d)", c.MaxConns, c.MinConns)
	}
	if c.ConnectTimeout <= 0 || c.ConnectTimeout > MaxDBConnectTimeout {
		return fmt.Errorf("FLOWCORE_DB_CONNECT_TIMEOUT must be > 0 and <= %s (got %s)", MaxDBConnectTimeout, c.ConnectTimeout)
	}
	if c.QueryTimeout <= 0 || c.QueryTimeout > MaxDBQueryTimeout {
		return fmt.Errorf("FLOWCORE_DB_QUERY_TIMEOUT must be > 0 and <= %s (got %s)", MaxDBQueryTimeout, c.QueryTimeout)
	}
	if c.HealthTimeout <= 0 || c.HealthTimeout > MaxDBHealthTimeout {
		return fmt.Errorf("FLOWCORE_DB_HEALTH_TIMEOUT must be > 0 and <= %s (got %s)", MaxDBHealthTimeout, c.HealthTimeout)
	}
	// Health probes must complete within the default query deadline so readiness
	// checks never block longer than normal queries.
	if c.HealthTimeout > c.QueryTimeout {
		return fmt.Errorf("FLOWCORE_DB_HEALTH_TIMEOUT (%s) must be <= FLOWCORE_DB_QUERY_TIMEOUT (%s)", c.HealthTimeout, c.QueryTimeout)
	}
	if c.MaxConnLifetime <= 0 || c.MaxConnLifetime > MaxDBMaxConnLifetime {
		return fmt.Errorf("FLOWCORE_DB_MAX_CONN_LIFETIME must be > 0 and <= %s (got %s)", MaxDBMaxConnLifetime, c.MaxConnLifetime)
	}
	if c.MaxConnIdleTime <= 0 || c.MaxConnIdleTime > c.MaxConnLifetime {
		return fmt.Errorf("FLOWCORE_DB_MAX_CONN_IDLE_TIME must be > 0 and <= FLOWCORE_DB_MAX_CONN_LIFETIME (%s) (got %s)", c.MaxConnLifetime, c.MaxConnIdleTime)
	}
	if c.HealthCheckPeriod <= 0 || c.HealthCheckPeriod > MaxDBHealthCheckPeriod {
		return fmt.Errorf("FLOWCORE_DB_HEALTH_CHECK_PERIOD must be > 0 and <= %s (got %s)", MaxDBHealthCheckPeriod, c.HealthCheckPeriod)
	}
	return nil
}

// String returns a credential-free summary suitable for diagnostics.
func (c DatabaseConfig) String() string {
	return c.SanitizedSummary()
}

// SanitizedSummary returns a credential-free summary containing only the redacted
// connection target and pool/timeout bounds.
func (c DatabaseConfig) SanitizedSummary() string {
	return fmt.Sprintf(
		"DatabaseConfig{url=%s max_conns=%d min_conns=%d connect_timeout=%s query_timeout=%s health_timeout=%s max_conn_lifetime=%s max_conn_idle_time=%s health_check_period=%s}",
		RedactDatabaseURL(c.DatabaseURL),
		c.MaxConns,
		c.MinConns,
		c.ConnectTimeout,
		c.QueryTimeout,
		c.HealthTimeout,
		c.MaxConnLifetime,
		c.MaxConnIdleTime,
		c.HealthCheckPeriod,
	)
}

// LogValue implements slog.LogValuer so structured logs never expose credentials.
func (c DatabaseConfig) LogValue() slog.Value {
	return slog.GroupValue(c.LogAttrs()...)
}

// LogAttrs returns structured slog attributes exposing only redacted target
// metadata (host, port, database, sslmode) and pool bounds.
func (c DatabaseConfig) LogAttrs() []slog.Attr {
	redactedURL, host, port, database, sslmode := redactURLParts(c.DatabaseURL)
	return []slog.Attr{
		slog.String("url", redactedURL),
		slog.String("host", host),
		slog.String("port", port),
		slog.String("database", database),
		slog.String("sslmode", sslmode),
		slog.Int("max_conns", int(c.MaxConns)),
		slog.Int("min_conns", int(c.MinConns)),
		slog.Duration("connect_timeout", c.ConnectTimeout),
		slog.Duration("query_timeout", c.QueryTimeout),
		slog.Duration("health_timeout", c.HealthTimeout),
		slog.Duration("max_conn_lifetime", c.MaxConnLifetime),
		slog.Duration("max_conn_idle_time", c.MaxConnIdleTime),
		slog.Duration("health_check_period", c.HealthCheckPeriod),
	}
}

// RedactDatabaseURL strips userinfo, passwords, fragments, and non-sslmode query
// parameters from a PostgreSQL connection URL. If the URL cannot be parsed safely,
// a fixed placeholder is returned without echoing any portion of the input.
func RedactDatabaseURL(raw string) string {
	redacted, _, _, _, _ := redactURLParts(raw)
	return redacted
}

func redactURLParts(raw string) (redactedURL, host, port, database, sslmode string) {
	if strings.TrimSpace(raw) == "" {
		return "", "", "", "", ""
	}
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" {
		return redactedInvalidURL, "", "", "", ""
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "postgres" && scheme != "postgresql" {
		return redactedInvalidURL, "", "", "", ""
	}
	host = u.Hostname()
	if host == "" {
		return redactedInvalidURL, "", "", "", ""
	}
	port = u.Port()
	if port != "" {
		if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
			return redactedInvalidURL, "", "", "", ""
		}
	}
	database = strings.TrimPrefix(u.Path, "/")
	if database == "" || strings.Contains(database, "/") {
		return redactedInvalidURL, "", "", "", ""
	}

	rawSSLMode := u.Query().Get("sslmode")
	if isAllowedSSLMode(rawSSLMode) {
		sslmode = rawSSLMode
	}

	hostPort := host
	if port != "" {
		hostPort = net.JoinHostPort(host, port)
	} else if strings.Contains(host, ":") {
		hostPort = "[" + host + "]"
	}

	clean := url.URL{
		Scheme: scheme,
		Host:   hostPort,
		Path:   "/" + database,
	}
	if sslmode != "" {
		q := url.Values{}
		q.Set("sslmode", sslmode)
		clean.RawQuery = q.Encode()
	}
	return clean.String(), host, port, database, sslmode
}

func isAllowedSSLMode(mode string) bool {
	switch mode {
	case "disable", "allow", "prefer", "require", "verify-ca", "verify-full":
		return true
	default:
		return false
	}
}

func validateDatabaseURL(raw string) error {
	if strings.TrimSpace(raw) == "" {
		return errors.New("FLOWCORE_DATABASE_URL is required")
	}
	if raw != strings.TrimSpace(raw) {
		return errors.New("FLOWCORE_DATABASE_URL must not have leading or trailing whitespace")
	}

	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" {
		return errors.New("FLOWCORE_DATABASE_URL must be a valid PostgreSQL connection URL")
	}

	scheme := strings.ToLower(u.Scheme)
	if scheme != "postgres" && scheme != "postgresql" {
		return errors.New("FLOWCORE_DATABASE_URL scheme must be postgres or postgresql")
	}
	if u.Hostname() == "" {
		return errors.New("FLOWCORE_DATABASE_URL must include a valid host")
	}
	if port := u.Port(); port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return errors.New("FLOWCORE_DATABASE_URL must include a valid port")
		}
	}

	db := strings.TrimPrefix(u.Path, "/")
	if db == "" || strings.Contains(db, "/") {
		return errors.New("FLOWCORE_DATABASE_URL must include a valid database name in the path")
	}

	// Validate query parameters and connection settings via pgxpool without
	// wrapping or echoing pgx's ParseConfigError (which embeds ConnString).
	if _, err := pgxpool.ParseConfig(raw); err != nil {
		return errors.New("FLOWCORE_DATABASE_URL contains invalid PostgreSQL connection parameters")
	}
	return nil
}

func parseInt32Env(lookup func(string) (string, bool), key string, fallback int32) (int32, error) {
	raw, ok := lookup(key)
	if !ok || raw == "" {
		return fallback, nil
	}
	v, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("%s must be a valid 32-bit integer", key)
	}
	return int32(v), nil
}

func parseDurationEnv(lookup func(string) (string, bool), key string, fallback time.Duration) (time.Duration, error) {
	raw, ok := lookup(key)
	if !ok || raw == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s must be a valid duration", key)
	}
	return d, nil
}
