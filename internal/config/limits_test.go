package config

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

func TestLoadLimitsConfigDefaults(t *testing.T) {
	t.Setenv("FLOWCORE_MAX_REQUEST_BODY_BYTES", "")
	t.Setenv("FLOWCORE_MAX_TASKS_PER_JOB", "")
	t.Setenv("FLOWCORE_MAX_TASK_PAYLOAD_BYTES", "")
	t.Setenv("FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES", "")
	t.Setenv("FLOWCORE_MAX_TASK_TYPE_BYTES", "")
	t.Setenv("FLOWCORE_DEFAULT_PAGE_LIMIT", "")
	t.Setenv("FLOWCORE_MAX_PAGE_LIMIT", "")

	cfg, err := LoadLimitsConfig()
	if err != nil {
		t.Fatalf("LoadLimitsConfig failed: %v", err)
	}

	if cfg.MaxRequestBodyBytes != 16<<20 {
		t.Fatalf("MaxRequestBodyBytes = %d, want %d", cfg.MaxRequestBodyBytes, 16<<20)
	}
	if cfg.MaxTasksPerJob != 5000 {
		t.Fatalf("MaxTasksPerJob = %d, want 5000", cfg.MaxTasksPerJob)
	}
	if cfg.MaxTaskPayloadBytes != 65536 {
		t.Fatalf("MaxTaskPayloadBytes = %d, want 65536", cfg.MaxTaskPayloadBytes)
	}
	if cfg.MaxIdempotencyKeyBytes != 256 {
		t.Fatalf("MaxIdempotencyKeyBytes = %d, want 256", cfg.MaxIdempotencyKeyBytes)
	}
	if cfg.MaxTaskTypeBytes != 128 {
		t.Fatalf("MaxTaskTypeBytes = %d, want 128", cfg.MaxTaskTypeBytes)
	}
	if cfg.DefaultPageLimit != 100 {
		t.Fatalf("DefaultPageLimit = %d, want 100", cfg.DefaultPageLimit)
	}
	if cfg.MaxPageLimit != 200 {
		t.Fatalf("MaxPageLimit = %d, want 200", cfg.MaxPageLimit)
	}
	if cfg != DefaultLimitsConfig() {
		t.Fatalf("LoadLimitsConfig() = %+v, want %+v", cfg, DefaultLimitsConfig())
	}
}

func TestLoadLimitsConfigFromBoundaries(t *testing.T) {
	maxCfg, err := LoadLimitsConfigFrom(mapLookup(map[string]string{
		"FLOWCORE_MAX_REQUEST_BODY_BYTES":    "67108864",
		"FLOWCORE_MAX_TASKS_PER_JOB":         "10000",
		"FLOWCORE_MAX_TASK_PAYLOAD_BYTES":    "65536",
		"FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES": "256",
		"FLOWCORE_MAX_TASK_TYPE_BYTES":       "128",
		"FLOWCORE_DEFAULT_PAGE_LIMIT":        "1000",
		"FLOWCORE_MAX_PAGE_LIMIT":            "1000",
	}))
	if err != nil {
		t.Fatalf("expected max boundary config to succeed, got: %v", err)
	}
	if maxCfg.MaxRequestBodyBytes != MaxAllowedRequestBodyBytes ||
		maxCfg.MaxTasksPerJob != MaxAllowedTasksPerJob ||
		maxCfg.MaxTaskPayloadBytes != MaxAllowedTaskPayloadBytes ||
		maxCfg.MaxIdempotencyKeyBytes != MaxAllowedIdempotencyKeyBytes ||
		maxCfg.MaxTaskTypeBytes != MaxAllowedTaskTypeBytes ||
		maxCfg.DefaultPageLimit != MaxAllowedPageLimit ||
		maxCfg.MaxPageLimit != MaxAllowedPageLimit {
		t.Fatalf("unexpected max boundary config: %+v", maxCfg)
	}

	minCfg, err := LoadLimitsConfigFrom(mapLookup(map[string]string{
		"FLOWCORE_MAX_REQUEST_BODY_BYTES":    "1024",
		"FLOWCORE_MAX_TASKS_PER_JOB":         "1",
		"FLOWCORE_MAX_TASK_PAYLOAD_BYTES":    "64",
		"FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES": "1",
		"FLOWCORE_MAX_TASK_TYPE_BYTES":       "1",
		"FLOWCORE_DEFAULT_PAGE_LIMIT":        "1",
		"FLOWCORE_MAX_PAGE_LIMIT":            "1",
	}))
	if err != nil {
		t.Fatalf("expected min boundary config to succeed, got: %v", err)
	}
	if minCfg.MaxRequestBodyBytes != 1024 ||
		minCfg.MaxTasksPerJob != 1 ||
		minCfg.MaxTaskPayloadBytes != 64 ||
		minCfg.MaxIdempotencyKeyBytes != 1 ||
		minCfg.MaxTaskTypeBytes != 1 ||
		minCfg.DefaultPageLimit != 1 ||
		minCfg.MaxPageLimit != 1 {
		t.Fatalf("unexpected min boundary config: %+v", minCfg)
	}
}

func TestLoadLimitsConfigValidationRejections(t *testing.T) {
	if _, err := LoadLimitsConfigFrom(nil); err == nil {
		t.Fatal("expected error for nil lookup function")
	}

	cases := []struct {
		name string
		env  map[string]string
	}{
		{"body_below_min", map[string]string{"FLOWCORE_MAX_REQUEST_BODY_BYTES": "1023"}},
		{"body_zero", map[string]string{"FLOWCORE_MAX_REQUEST_BODY_BYTES": "0"}},
		{"body_negative", map[string]string{"FLOWCORE_MAX_REQUEST_BODY_BYTES": "-1"}},
		{"body_above_max", map[string]string{"FLOWCORE_MAX_REQUEST_BODY_BYTES": "67108865"}},
		{"body_non_int", map[string]string{"FLOWCORE_MAX_REQUEST_BODY_BYTES": "16MiB"}},
		{"body_whitespace", map[string]string{"FLOWCORE_MAX_REQUEST_BODY_BYTES": " 1024"}},

		{"tasks_zero", map[string]string{"FLOWCORE_MAX_TASKS_PER_JOB": "0"}},
		{"tasks_negative", map[string]string{"FLOWCORE_MAX_TASKS_PER_JOB": "-5"}},
		{"tasks_above_max", map[string]string{"FLOWCORE_MAX_TASKS_PER_JOB": "10001"}},
		{"tasks_non_int", map[string]string{"FLOWCORE_MAX_TASKS_PER_JOB": "5000.5"}},

		{"payload_below_min", map[string]string{"FLOWCORE_MAX_TASK_PAYLOAD_BYTES": "63"}},
		{"payload_zero", map[string]string{"FLOWCORE_MAX_TASK_PAYLOAD_BYTES": "0"}},
		{"payload_negative", map[string]string{"FLOWCORE_MAX_TASK_PAYLOAD_BYTES": "-64"}},
		{"payload_above_max", map[string]string{"FLOWCORE_MAX_TASK_PAYLOAD_BYTES": "65537"}},
		{"payload_non_int", map[string]string{"FLOWCORE_MAX_TASK_PAYLOAD_BYTES": "64KB"}},

		{"idempotency_zero", map[string]string{"FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES": "0"}},
		{"idempotency_negative", map[string]string{"FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES": "-1"}},
		{"idempotency_above_max", map[string]string{"FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES": "257"}},
		{"idempotency_non_int", map[string]string{"FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES": "abc"}},

		{"task_type_zero", map[string]string{"FLOWCORE_MAX_TASK_TYPE_BYTES": "0"}},
		{"task_type_negative", map[string]string{"FLOWCORE_MAX_TASK_TYPE_BYTES": "-1"}},
		{"task_type_above_max", map[string]string{"FLOWCORE_MAX_TASK_TYPE_BYTES": "129"}},
		{"task_type_non_int", map[string]string{"FLOWCORE_MAX_TASK_TYPE_BYTES": "type"}},

		{"default_page_zero", map[string]string{"FLOWCORE_DEFAULT_PAGE_LIMIT": "0"}},
		{"default_page_negative", map[string]string{"FLOWCORE_DEFAULT_PAGE_LIMIT": "-1"}},
		{"default_page_gt_max_default", map[string]string{"FLOWCORE_DEFAULT_PAGE_LIMIT": "201"}},
		{"default_page_gt_custom_max", map[string]string{"FLOWCORE_DEFAULT_PAGE_LIMIT": "51", "FLOWCORE_MAX_PAGE_LIMIT": "50"}},
		{"default_page_non_int", map[string]string{"FLOWCORE_DEFAULT_PAGE_LIMIT": "ten"}},

		{"max_page_zero", map[string]string{"FLOWCORE_MAX_PAGE_LIMIT": "0"}},
		{"max_page_negative", map[string]string{"FLOWCORE_MAX_PAGE_LIMIT": "-10"}},
		{"max_page_above_max", map[string]string{"FLOWCORE_MAX_PAGE_LIMIT": "1001"}},
		{"max_page_non_int", map[string]string{"FLOWCORE_MAX_PAGE_LIMIT": "1e2"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := LoadLimitsConfigFrom(mapLookup(tc.env)); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}

func TestLimitsConfigValidateDirectStruct(t *testing.T) {
	cfg := DefaultLimitsConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("DefaultLimitsConfig().Validate() failed: %v", err)
	}

	zero := LimitsConfig{}
	if err := zero.Validate(); err == nil {
		t.Fatal("expected zero LimitsConfig to fail validation")
	}
}

func TestLimitsConfigLogAttrs(t *testing.T) {
	cfg := DefaultLimitsConfig()
	attrs := cfg.LogAttrs()
	if len(attrs) != 7 {
		t.Fatalf("len(LogAttrs()) = %d, want 7", len(attrs))
	}

	var buf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&buf, nil))
	logger.Info("limits", slog.Any("limits", cfg))

	out := buf.String()
	expectedSubstrings := []string{
		`"max_request_body_bytes":16777216`,
		`"max_tasks_per_job":5000`,
		`"max_task_payload_bytes":65536`,
		`"max_idempotency_key_bytes":256`,
		`"max_task_type_bytes":128`,
		`"default_page_limit":100`,
		`"max_page_limit":200`,
	}
	for _, want := range expectedSubstrings {
		if !strings.Contains(out, want) {
			t.Fatalf("structured log missing %s: %s", want, out)
		}
	}
}
