package config

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"math"
	"strings"
	"testing"
	"time"
)

const testWorkerToken = "0123456789abcdef0123456789abcdef"

func envLookup(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func TestLoadExecutionConfigDefaults(t *testing.T) {
	cfg, err := LoadExecutionConfigFrom(envLookup(nil))
	if err != nil {
		t.Fatal(err)
	}
	if cfg != DefaultExecutionConfig() {
		t.Fatalf("defaults changed: %+v", cfg)
	}
	if cfg.LeaseDuration != 30*time.Second || cfg.HeartbeatInterval != 10*time.Second ||
		cfg.BackoffBase != time.Second || cfg.BackoffCap != 60*time.Second ||
		cfg.SweepInterval != 5*time.Second || cfg.SweepBatch != 500 || cfg.ClaimMaxBatch != 32 ||
		cfg.MaxTaskResultBytes != 16384 || cfg.MaxErrorMessageBytes != 1024 {
		t.Fatalf("defaults do not match decision D6: %+v", cfg)
	}
	if cfg.WorkerEndpointsEnabled() {
		t.Fatal("worker endpoints must be disabled without a token")
	}
}

func TestLoadExecutionConfigOverrides(t *testing.T) {
	cfg, err := LoadExecutionConfigFrom(envLookup(map[string]string{
		"FLOWCORE_LEASE_DURATION":          "1m",
		"FLOWCORE_HEARTBEAT_INTERVAL":      "20s",
		"FLOWCORE_RETRY_BACKOFF_BASE":      "250ms",
		"FLOWCORE_RETRY_BACKOFF_CAP":       "2m",
		"FLOWCORE_SWEEP_INTERVAL":          "2s",
		"FLOWCORE_SWEEP_BATCH":             "100",
		"FLOWCORE_CLAIM_MAX_BATCH":         "256",
		"FLOWCORE_MAX_TASK_RESULT_BYTES":   "65536",
		"FLOWCORE_MAX_ERROR_MESSAGE_BYTES": "512",
		"FLOWCORE_WORKER_TOKEN":            testWorkerToken,
	}))
	if err != nil {
		t.Fatal(err)
	}
	want := ExecutionConfig{time.Minute, 20 * time.Second, 250 * time.Millisecond, 2 * time.Minute, 2 * time.Second, 100, 256, 65536, 512, testWorkerToken}
	if cfg != want {
		t.Fatalf("got %+v want %+v", cfg, want)
	}
	if !cfg.WorkerEndpointsEnabled() {
		t.Fatal("worker endpoints must be enabled with a token")
	}
}

func TestLoadExecutionConfigRejects(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		want string
	}{
		{"lease_too_short", map[string]string{"FLOWCORE_LEASE_DURATION": "4s"}, "FLOWCORE_LEASE_DURATION"},
		{"lease_too_long", map[string]string{"FLOWCORE_LEASE_DURATION": "11m"}, "FLOWCORE_LEASE_DURATION"},
		{"lease_bad", map[string]string{"FLOWCORE_LEASE_DURATION": "soon"}, "FLOWCORE_LEASE_DURATION"},
		{"heartbeat_over_half_lease", map[string]string{"FLOWCORE_HEARTBEAT_INTERVAL": "16s"}, "FLOWCORE_HEARTBEAT_INTERVAL"},
		{"heartbeat_too_small", map[string]string{"FLOWCORE_HEARTBEAT_INTERVAL": "500ms"}, "FLOWCORE_HEARTBEAT_INTERVAL"},
		{"base_over_cap", map[string]string{"FLOWCORE_RETRY_BACKOFF_BASE": "2m"}, "FLOWCORE_RETRY_BACKOFF_BASE"},
		{"base_too_small", map[string]string{"FLOWCORE_RETRY_BACKOFF_BASE": "1ms"}, "FLOWCORE_RETRY_BACKOFF_BASE"},
		{"cap_too_large", map[string]string{"FLOWCORE_RETRY_BACKOFF_CAP": "2h"}, "FLOWCORE_RETRY_BACKOFF_CAP"},
		{"sweep_interval", map[string]string{"FLOWCORE_SWEEP_INTERVAL": "10ms"}, "FLOWCORE_SWEEP_INTERVAL"},
		{"sweep_batch", map[string]string{"FLOWCORE_SWEEP_BATCH": "0"}, "FLOWCORE_SWEEP_BATCH"},
		{"sweep_batch_bad", map[string]string{"FLOWCORE_SWEEP_BATCH": "many"}, "FLOWCORE_SWEEP_BATCH"},
		{"claim_batch", map[string]string{"FLOWCORE_CLAIM_MAX_BATCH": "257"}, "FLOWCORE_CLAIM_MAX_BATCH"},
		{"result_over_db_cap", map[string]string{"FLOWCORE_MAX_TASK_RESULT_BYTES": "65537"}, "FLOWCORE_MAX_TASK_RESULT_BYTES"},
		{"error_over_db_cap", map[string]string{"FLOWCORE_MAX_ERROR_MESSAGE_BYTES": "1025"}, "FLOWCORE_MAX_ERROR_MESSAGE_BYTES"},
		{"token_short", map[string]string{"FLOWCORE_WORKER_TOKEN": "short-secret-value"}, "FLOWCORE_WORKER_TOKEN"},
		{"token_space", map[string]string{"FLOWCORE_WORKER_TOKEN": "0123456789abcdef 0123456789abcdef"}, "FLOWCORE_WORKER_TOKEN"},
		{"token_nbsp", map[string]string{"FLOWCORE_WORKER_TOKEN": "0123456789abcdef\u00a00123456789abcdef"}, "FLOWCORE_WORKER_TOKEN"},
		{"token_line_separator", map[string]string{"FLOWCORE_WORKER_TOKEN": "0123456789abcdef\u20280123456789abcdef"}, "FLOWCORE_WORKER_TOKEN"},
		{"token_c1_control", map[string]string{"FLOWCORE_WORKER_TOKEN": "0123456789abcdef\u00850123456789abcdef"}, "FLOWCORE_WORKER_TOKEN"},
		{"token_zero_width", map[string]string{"FLOWCORE_WORKER_TOKEN": "0123456789abcdef\u200b0123456789abcdef"}, "FLOWCORE_WORKER_TOKEN"},
		{"token_invalid_utf8", map[string]string{"FLOWCORE_WORKER_TOKEN": "0123456789abcdef\xff0123456789abcdef"}, "FLOWCORE_WORKER_TOKEN"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadExecutionConfigFrom(envLookup(tc.env))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want error mentioning %s, got %v", tc.want, err)
			}
			if tok := tc.env["FLOWCORE_WORKER_TOKEN"]; tok != "" && strings.Contains(err.Error(), tok) {
				t.Fatal("error leaked the worker token")
			}
		})
	}
	if _, err := LoadExecutionConfigFrom(nil); err == nil {
		t.Fatal("nil lookup must fail")
	}
}

func TestExecutionConfigNeverLogsToken(t *testing.T) {
	cfg := DefaultExecutionConfig()
	cfg.WorkerToken = testWorkerToken
	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, nil)).Info("config", "execution", cfg)
	for _, out := range []string{buf.String(), cfg.String()} {
		if strings.Contains(out, testWorkerToken) {
			t.Fatalf("token leaked: %s", out)
		}
		if !strings.Contains(out, "worker_endpoints") {
			t.Fatalf("missing worker_endpoints flag: %s", out)
		}
	}
}

func TestExecutionConfigHeartbeatHalfLeaseNoOverflow(t *testing.T) {
	c := DefaultExecutionConfig()
	c.HeartbeatInterval = time.Duration(math.MaxInt64/2 + 1)
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "FLOWCORE_HEARTBEAT_INTERVAL") {
		t.Fatalf("Validate() = %v, want heartbeat error", err)
	}
}

func TestExecutionConfigJSONOmitsToken(t *testing.T) {
	c := DefaultExecutionConfig()
	c.WorkerToken = "abcdefghijklmnopqrstuvwxyz0123456789-secret"
	b, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(b), "secret") || strings.Contains(string(b), "WorkerToken") {
		t.Fatalf("JSON leaks the worker token: %s", b)
	}
}
