package config

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func mapLookup(env map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		v, ok := env[key]
		return v, ok
	}
}

func TestLoadDatabaseConfigDefaults(t *testing.T) {
	t.Setenv("FLOWCORE_DATABASE_URL", "postgres://flowcore:localpass@127.0.0.1:5432/flowcore?sslmode=disable")
	t.Setenv("FLOWCORE_DB_MAX_CONNS", "")
	t.Setenv("FLOWCORE_DB_MIN_CONNS", "")
	t.Setenv("FLOWCORE_DB_CONNECT_TIMEOUT", "")
	t.Setenv("FLOWCORE_DB_QUERY_TIMEOUT", "")
	t.Setenv("FLOWCORE_DB_HEALTH_TIMEOUT", "")
	t.Setenv("FLOWCORE_DB_MAX_CONN_LIFETIME", "")
	t.Setenv("FLOWCORE_DB_MAX_CONN_IDLE_TIME", "")
	t.Setenv("FLOWCORE_DB_HEALTH_CHECK_PERIOD", "")

	cfg, err := LoadDatabaseConfig()
	if err != nil {
		t.Fatalf("LoadDatabaseConfig failed: %v", err)
	}

	if cfg.MaxConns != 10 {
		t.Fatalf("MaxConns = %d, want 10", cfg.MaxConns)
	}
	if cfg.MinConns != 0 {
		t.Fatalf("MinConns = %d, want 0", cfg.MinConns)
	}
	if cfg.ConnectTimeout != 5*time.Second {
		t.Fatalf("ConnectTimeout = %s, want 5s", cfg.ConnectTimeout)
	}
	if cfg.QueryTimeout != 5*time.Second {
		t.Fatalf("QueryTimeout = %s, want 5s", cfg.QueryTimeout)
	}
	if cfg.HealthTimeout != 2*time.Second {
		t.Fatalf("HealthTimeout = %s, want 2s", cfg.HealthTimeout)
	}
	if cfg.MaxConnLifetime != 30*time.Minute {
		t.Fatalf("MaxConnLifetime = %s, want 30m", cfg.MaxConnLifetime)
	}
	if cfg.MaxConnIdleTime != 5*time.Minute {
		t.Fatalf("MaxConnIdleTime = %s, want 5m", cfg.MaxConnIdleTime)
	}
	if cfg.HealthCheckPeriod != 30*time.Second {
		t.Fatalf("HealthCheckPeriod = %s, want 30s", cfg.HealthCheckPeriod)
	}
}

func TestLoadDatabaseConfigFromOverridesAndBounds(t *testing.T) {
	cfg, err := LoadDatabaseConfigFrom(mapLookup(map[string]string{
		"FLOWCORE_DATABASE_URL":           "postgresql://worker@db.internal/flowcore_prod?sslmode=verify-full",
		"FLOWCORE_DB_MAX_CONNS":           "256",
		"FLOWCORE_DB_MIN_CONNS":           "256",
		"FLOWCORE_DB_CONNECT_TIMEOUT":     "5m",
		"FLOWCORE_DB_QUERY_TIMEOUT":       "5m",
		"FLOWCORE_DB_HEALTH_TIMEOUT":      "1m",
		"FLOWCORE_DB_MAX_CONN_LIFETIME":   "24h",
		"FLOWCORE_DB_MAX_CONN_IDLE_TIME":  "24h",
		"FLOWCORE_DB_HEALTH_CHECK_PERIOD": "1h",
	}))
	if err != nil {
		t.Fatalf("expected max boundary config to succeed, got: %v", err)
	}
	if cfg.MaxConns != 256 || cfg.MinConns != 256 {
		t.Fatalf("unexpected pool bounds: %+v", cfg)
	}

	// Minimum boundary values and IPv6 host.
	cfg, err = LoadDatabaseConfigFrom(mapLookup(map[string]string{
		"FLOWCORE_DATABASE_URL":           "postgres://[::1]:5432/flowcore",
		"FLOWCORE_DB_MAX_CONNS":           "1",
		"FLOWCORE_DB_MIN_CONNS":           "0",
		"FLOWCORE_DB_CONNECT_TIMEOUT":     "1ms",
		"FLOWCORE_DB_QUERY_TIMEOUT":       "1ms",
		"FLOWCORE_DB_HEALTH_TIMEOUT":      "1ms",
		"FLOWCORE_DB_MAX_CONN_LIFETIME":   "1ms",
		"FLOWCORE_DB_MAX_CONN_IDLE_TIME":  "1ms",
		"FLOWCORE_DB_HEALTH_CHECK_PERIOD": "1ms",
	}))
	if err != nil {
		t.Fatalf("expected min boundary config to succeed, got: %v", err)
	}
	if cfg.MaxConns != 1 || cfg.HealthTimeout != time.Millisecond {
		t.Fatalf("unexpected min boundary config: %+v", cfg)
	}
}

func TestLoadDatabaseConfigValidationRejections(t *testing.T) {
	if _, err := LoadDatabaseConfigFrom(nil); err == nil {
		t.Fatal("expected error for nil lookup function")
	}

	validBase := func(overrides map[string]string) map[string]string {
		m := map[string]string{
			"FLOWCORE_DATABASE_URL": "postgres://user:pass@127.0.0.1:5432/flowcore",
		}
		for k, v := range overrides {
			m[k] = v
		}
		return m
	}

	cases := []struct {
		name string
		env  map[string]string
	}{
		{"missing_url", map[string]string{}},
		{"empty_url", map[string]string{"FLOWCORE_DATABASE_URL": ""}},
		{"whitespace_url", map[string]string{"FLOWCORE_DATABASE_URL": "   "}},
		{"leading_space_url", map[string]string{"FLOWCORE_DATABASE_URL": " postgres://127.0.0.1:5432/flowcore"}},
		{"http_scheme", map[string]string{"FLOWCORE_DATABASE_URL": "http://127.0.0.1:5432/flowcore"}},
		{"keyword_dsn", map[string]string{"FLOWCORE_DATABASE_URL": "host=127.0.0.1 port=5432 dbname=flowcore"}},
		{"missing_host", map[string]string{"FLOWCORE_DATABASE_URL": "postgres:///flowcore"}},
		{"empty_host_with_port", map[string]string{"FLOWCORE_DATABASE_URL": "postgres://:5432/flowcore"}},
		{"invalid_port_zero", map[string]string{"FLOWCORE_DATABASE_URL": "postgres://127.0.0.1:0/flowcore"}},
		{"invalid_port_high", map[string]string{"FLOWCORE_DATABASE_URL": "postgres://127.0.0.1:65536/flowcore"}},
		{"missing_db_path", map[string]string{"FLOWCORE_DATABASE_URL": "postgres://127.0.0.1:5432"}},
		{"slash_only_path", map[string]string{"FLOWCORE_DATABASE_URL": "postgres://127.0.0.1:5432/"}},
		{"nested_db_path", map[string]string{"FLOWCORE_DATABASE_URL": "postgres://127.0.0.1:5432/a/b"}},
		{"invalid_sslmode", map[string]string{"FLOWCORE_DATABASE_URL": "postgres://127.0.0.1:5432/flowcore?sslmode=bogus"}},
		{"invalid_pool_param", map[string]string{"FLOWCORE_DATABASE_URL": "postgres://127.0.0.1:5432/flowcore?pool_max_conns=abc"}},

		{"max_conns_zero", validBase(map[string]string{"FLOWCORE_DB_MAX_CONNS": "0"})},
		{"max_conns_negative", validBase(map[string]string{"FLOWCORE_DB_MAX_CONNS": "-1"})},
		{"max_conns_above_cap", validBase(map[string]string{"FLOWCORE_DB_MAX_CONNS": "257"})},
		{"max_conns_non_int", validBase(map[string]string{"FLOWCORE_DB_MAX_CONNS": "ten"})},

		{"min_conns_negative", validBase(map[string]string{"FLOWCORE_DB_MIN_CONNS": "-1"})},
		{"min_conns_gt_max", validBase(map[string]string{"FLOWCORE_DB_MAX_CONNS": "4", "FLOWCORE_DB_MIN_CONNS": "5"})},
		{"min_conns_non_int", validBase(map[string]string{"FLOWCORE_DB_MIN_CONNS": "1.5"})},

		{"connect_timeout_zero", validBase(map[string]string{"FLOWCORE_DB_CONNECT_TIMEOUT": "0s"})},
		{"connect_timeout_neg", validBase(map[string]string{"FLOWCORE_DB_CONNECT_TIMEOUT": "-1s"})},
		{"connect_timeout_max", validBase(map[string]string{"FLOWCORE_DB_CONNECT_TIMEOUT": "5m1s"})},
		{"connect_timeout_bad", validBase(map[string]string{"FLOWCORE_DB_CONNECT_TIMEOUT": "fast"})},

		{"query_timeout_zero", validBase(map[string]string{"FLOWCORE_DB_QUERY_TIMEOUT": "0s"})},
		{"query_timeout_neg", validBase(map[string]string{"FLOWCORE_DB_QUERY_TIMEOUT": "-5s"})},
		{"query_timeout_max", validBase(map[string]string{"FLOWCORE_DB_QUERY_TIMEOUT": "5m1s"})},
		{"query_timeout_bad", validBase(map[string]string{"FLOWCORE_DB_QUERY_TIMEOUT": "5"})},

		{"health_timeout_zero", validBase(map[string]string{"FLOWCORE_DB_HEALTH_TIMEOUT": "0s"})},
		{"health_timeout_neg", validBase(map[string]string{"FLOWCORE_DB_HEALTH_TIMEOUT": "-1s"})},
		{"health_timeout_max", validBase(map[string]string{"FLOWCORE_DB_HEALTH_TIMEOUT": "61s"})},
		{"health_timeout_gt_query", validBase(map[string]string{"FLOWCORE_DB_QUERY_TIMEOUT": "2s", "FLOWCORE_DB_HEALTH_TIMEOUT": "3s"})},
		{"health_timeout_bad", validBase(map[string]string{"FLOWCORE_DB_HEALTH_TIMEOUT": "bad"})},

		{"max_conn_lifetime_zero", validBase(map[string]string{"FLOWCORE_DB_MAX_CONN_LIFETIME": "0s"})},
		{"max_conn_lifetime_max", validBase(map[string]string{"FLOWCORE_DB_MAX_CONN_LIFETIME": "24h1s"})},
		{"max_conn_lifetime_bad", validBase(map[string]string{"FLOWCORE_DB_MAX_CONN_LIFETIME": "forever"})},

		{"max_conn_idle_zero", validBase(map[string]string{"FLOWCORE_DB_MAX_CONN_IDLE_TIME": "0s"})},
		{"max_conn_idle_gt_lifetime", validBase(map[string]string{"FLOWCORE_DB_MAX_CONN_LIFETIME": "2m", "FLOWCORE_DB_MAX_CONN_IDLE_TIME": "3m"})},
		{"max_conn_idle_bad", validBase(map[string]string{"FLOWCORE_DB_MAX_CONN_IDLE_TIME": "idle"})},

		{"health_check_period_zero", validBase(map[string]string{"FLOWCORE_DB_HEALTH_CHECK_PERIOD": "0s"})},
		{"health_check_period_max", validBase(map[string]string{"FLOWCORE_DB_HEALTH_CHECK_PERIOD": "1h1s"})},
		{"health_check_period_bad", validBase(map[string]string{"FLOWCORE_DB_HEALTH_CHECK_PERIOD": "nope"})},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := LoadDatabaseConfigFrom(mapLookup(tc.env)); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
		})
	}
}

func TestDatabaseConfigCredentialRedaction(t *testing.T) {
	const (
		secretUser  = "flowcore_secret_user"
		secretPass  = "Sup3rS3cr3tP4ss!"
		secretToken = "tok_secret_987654"
		secretSSLPW = "ssl_pass_secret_123"
	)
	rawURL := fmt.Sprintf(
		"postgres://%s:%s@db.internal:5433/flowcore_db?sslmode=require&token=%s&sslpassword=%s",
		secretUser, secretPass, secretToken, secretSSLPW,
	)

	redacted := RedactDatabaseURL(rawURL)
	wantRedacted := "postgres://db.internal:5433/flowcore_db?sslmode=require"
	if redacted != wantRedacted {
		t.Fatalf("RedactDatabaseURL = %q, want %q", redacted, wantRedacted)
	}

	if got := RedactDatabaseURL("postgres://u:p@127.0.0.1:5432/db?sslmode=tok_secret_leak"); got != "postgres://127.0.0.1:5432/db" {
		t.Fatalf("non-standard sslmode should be stripped, got %q", got)
	}
	if got := RedactDatabaseURL("not a url with " + secretPass); strings.Contains(got, secretPass) {
		t.Fatalf("invalid URL leaked secret in RedactDatabaseURL: %q", got)
	}

	cfg, err := LoadDatabaseConfigFrom(mapLookup(map[string]string{
		"FLOWCORE_DATABASE_URL": rawURL,
	}))
	if err != nil {
		t.Fatalf("LoadDatabaseConfigFrom failed: %v", err)
	}

	jsonBytes, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}

	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	logger.Info("db configured", slog.Any("database", cfg))

	outputs := []string{
		cfg.String(),
		cfg.SanitizedSummary(),
		fmt.Sprintf("%v", cfg),
		fmt.Sprintf("%+v", cfg),
		fmt.Sprintf("%v", &cfg),
		string(jsonBytes),
		logBuf.String(),
	}

	secrets := []string{secretUser, secretPass, secretToken, secretSSLPW}
	for _, out := range outputs {
		for _, sec := range secrets {
			if strings.Contains(out, sec) {
				t.Fatalf("secret %q leaked in output: %s", sec, out)
			}
		}
	}

	if !strings.Contains(logBuf.String(), `"host":"db.internal"`) ||
		!strings.Contains(logBuf.String(), `"port":"5433"`) ||
		!strings.Contains(logBuf.String(), `"database":"flowcore_db"`) ||
		!strings.Contains(logBuf.String(), `"sslmode":"require"`) ||
		!strings.Contains(logBuf.String(), `"max_conns":10`) {
		t.Fatalf("structured log missing expected sanitized attributes: %s", logBuf.String())
	}

	// Ensure errors on invalid URLs never echo userinfo, passwords, or query tokens.
	badURLs := []string{
		fmt.Sprintf("postgres://%s:%s@:5432/flowcore_db?token=%s", secretUser, secretPass, secretToken),
		fmt.Sprintf("postgres://%s:%s@db.internal:5432/flowcore_db?sslmode=bad&token=%s", secretUser, secretPass, secretToken),
		fmt.Sprintf("http://%s:%s@db.internal:5432/flowcore_db?token=%s", secretUser, secretPass, secretToken),
		fmt.Sprintf("://%s:%s@broken?token=%s", secretUser, secretPass, secretToken),
	}
	for _, bad := range badURLs {
		_, err := LoadDatabaseConfigFrom(mapLookup(map[string]string{
			"FLOWCORE_DATABASE_URL": bad,
		}))
		if err == nil {
			t.Fatalf("expected error for invalid URL")
		}
		for _, sec := range secrets {
			if strings.Contains(err.Error(), sec) {
				t.Fatalf("secret %q leaked in validation error: %v", sec, err)
			}
		}
	}
}
