package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
)

const (
	// MinAllowedRequestBodyBytes is the minimum configurable limit for FLOWCORE_MAX_REQUEST_BODY_BYTES.
	MinAllowedRequestBodyBytes int64 = 1024
	// DefaultMaxRequestBodyBytes is the default maximum HTTP request body size (16 MiB).
	DefaultMaxRequestBodyBytes int64 = 16 << 20
	// MaxAllowedRequestBodyBytes is the upper bound for FLOWCORE_MAX_REQUEST_BODY_BYTES (64 MiB).
	MaxAllowedRequestBodyBytes int64 = 64 << 20

	// MinAllowedTasksPerJob is the minimum configurable limit for FLOWCORE_MAX_TASKS_PER_JOB.
	MinAllowedTasksPerJob = 1
	// DefaultMaxTasksPerJob is the default maximum number of tasks allowed in a single job submission.
	DefaultMaxTasksPerJob = 5000
	// MaxAllowedTasksPerJob is the upper bound for FLOWCORE_MAX_TASKS_PER_JOB.
	MaxAllowedTasksPerJob = 10000

	// MinAllowedTaskPayloadBytes is the minimum configurable limit for FLOWCORE_MAX_TASK_PAYLOAD_BYTES.
	MinAllowedTaskPayloadBytes = 64
	// DefaultMaxTaskPayloadBytes is the default maximum normalized task payload size in bytes,
	// matching PostgreSQL CHECK (octet_length(payload::text) <= 65536).
	DefaultMaxTaskPayloadBytes = 65536
	// MaxAllowedTaskPayloadBytes is the upper bound for FLOWCORE_MAX_TASK_PAYLOAD_BYTES,
	// matching PostgreSQL CHECK (octet_length(payload::text) <= 65536).
	MaxAllowedTaskPayloadBytes = 65536

	// MinAllowedIdempotencyKeyBytes is the minimum configurable limit for FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES.
	MinAllowedIdempotencyKeyBytes = 1
	// DefaultMaxIdempotencyKeyBytes is the default maximum idempotency key length in bytes,
	// matching PostgreSQL CHECK (octet_length(idempotency_key) BETWEEN 1 AND 256 ...).
	DefaultMaxIdempotencyKeyBytes = 256
	// MaxAllowedIdempotencyKeyBytes is the upper bound for FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES.
	MaxAllowedIdempotencyKeyBytes = 256

	// MinAllowedTaskTypeBytes is the minimum configurable limit for FLOWCORE_MAX_TASK_TYPE_BYTES.
	MinAllowedTaskTypeBytes = 1
	// DefaultMaxTaskTypeBytes is the default maximum task_type length in bytes,
	// matching PostgreSQL CHECK (octet_length(task_type) BETWEEN 1 AND 128 ...).
	DefaultMaxTaskTypeBytes = 128
	// MaxAllowedTaskTypeBytes is the upper bound for FLOWCORE_MAX_TASK_TYPE_BYTES.
	MaxAllowedTaskTypeBytes = 128

	// MinAllowedPageLimit is the minimum configurable page limit.
	MinAllowedPageLimit = 1
	// DefaultPageLimit is the default page size for paginated task listings.
	DefaultPageLimit = 100
	// DefaultMaxPageLimit is the default maximum page size for paginated task listings.
	DefaultMaxPageLimit = 200
	// MaxAllowedPageLimit is the upper bound for FLOWCORE_MAX_PAGE_LIMIT.
	MaxAllowedPageLimit = 1000
)

// LimitsConfig holds validated request, domain, and pagination bounds.
type LimitsConfig struct {
	MaxRequestBodyBytes    int64
	MaxTasksPerJob         int
	MaxTaskPayloadBytes    int
	MaxIdempotencyKeyBytes int
	MaxTaskTypeBytes       int
	DefaultPageLimit       int
	MaxPageLimit           int
}

// DefaultLimitsConfig returns a LimitsConfig populated with the default FlowCore limits.
func DefaultLimitsConfig() LimitsConfig {
	return LimitsConfig{
		MaxRequestBodyBytes:    DefaultMaxRequestBodyBytes,
		MaxTasksPerJob:         DefaultMaxTasksPerJob,
		MaxTaskPayloadBytes:    DefaultMaxTaskPayloadBytes,
		MaxIdempotencyKeyBytes: DefaultMaxIdempotencyKeyBytes,
		MaxTaskTypeBytes:       DefaultMaxTaskTypeBytes,
		DefaultPageLimit:       DefaultPageLimit,
		MaxPageLimit:           DefaultMaxPageLimit,
	}
}

// LoadLimitsConfig reads and validates LimitsConfig from process environment variables.
func LoadLimitsConfig() (LimitsConfig, error) {
	return LoadLimitsConfigFrom(os.LookupEnv)
}

// LoadLimitsConfigFrom reads and validates LimitsConfig using the provided
// environment lookup function.
func LoadLimitsConfigFrom(lookup func(string) (string, bool)) (LimitsConfig, error) {
	if lookup == nil {
		return LimitsConfig{}, errors.New("limits config lookup function is required")
	}

	cfg := DefaultLimitsConfig()

	var err error
	if cfg.MaxRequestBodyBytes, err = parseInt64Env(lookup, "FLOWCORE_MAX_REQUEST_BODY_BYTES", DefaultMaxRequestBodyBytes); err != nil {
		return LimitsConfig{}, err
	}
	if cfg.MaxTasksPerJob, err = parseIntEnv(lookup, "FLOWCORE_MAX_TASKS_PER_JOB", DefaultMaxTasksPerJob); err != nil {
		return LimitsConfig{}, err
	}
	if cfg.MaxTaskPayloadBytes, err = parseIntEnv(lookup, "FLOWCORE_MAX_TASK_PAYLOAD_BYTES", DefaultMaxTaskPayloadBytes); err != nil {
		return LimitsConfig{}, err
	}
	if cfg.MaxIdempotencyKeyBytes, err = parseIntEnv(lookup, "FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES", DefaultMaxIdempotencyKeyBytes); err != nil {
		return LimitsConfig{}, err
	}
	if cfg.MaxTaskTypeBytes, err = parseIntEnv(lookup, "FLOWCORE_MAX_TASK_TYPE_BYTES", DefaultMaxTaskTypeBytes); err != nil {
		return LimitsConfig{}, err
	}
	if cfg.DefaultPageLimit, err = parseIntEnv(lookup, "FLOWCORE_DEFAULT_PAGE_LIMIT", DefaultPageLimit); err != nil {
		return LimitsConfig{}, err
	}
	if cfg.MaxPageLimit, err = parseIntEnv(lookup, "FLOWCORE_MAX_PAGE_LIMIT", DefaultMaxPageLimit); err != nil {
		return LimitsConfig{}, err
	}

	if err := cfg.Validate(); err != nil {
		return LimitsConfig{}, err
	}
	return cfg, nil
}

// Validate enforces all individual and cross-field bounds on LimitsConfig.
func (c LimitsConfig) Validate() error {
	if c.MaxRequestBodyBytes < MinAllowedRequestBodyBytes || c.MaxRequestBodyBytes > MaxAllowedRequestBodyBytes {
		return fmt.Errorf(
			"FLOWCORE_MAX_REQUEST_BODY_BYTES must be between %d and %d (got %d)",
			MinAllowedRequestBodyBytes, MaxAllowedRequestBodyBytes, c.MaxRequestBodyBytes,
		)
	}
	if c.MaxTasksPerJob < MinAllowedTasksPerJob || c.MaxTasksPerJob > MaxAllowedTasksPerJob {
		return fmt.Errorf(
			"FLOWCORE_MAX_TASKS_PER_JOB must be between %d and %d (got %d)",
			MinAllowedTasksPerJob, MaxAllowedTasksPerJob, c.MaxTasksPerJob,
		)
	}
	if c.MaxTaskPayloadBytes < MinAllowedTaskPayloadBytes || c.MaxTaskPayloadBytes > MaxAllowedTaskPayloadBytes {
		return fmt.Errorf(
			"FLOWCORE_MAX_TASK_PAYLOAD_BYTES must be between %d and %d (got %d)",
			MinAllowedTaskPayloadBytes, MaxAllowedTaskPayloadBytes, c.MaxTaskPayloadBytes,
		)
	}
	if c.MaxIdempotencyKeyBytes < MinAllowedIdempotencyKeyBytes || c.MaxIdempotencyKeyBytes > MaxAllowedIdempotencyKeyBytes {
		return fmt.Errorf(
			"FLOWCORE_MAX_IDEMPOTENCY_KEY_BYTES must be between %d and %d (got %d)",
			MinAllowedIdempotencyKeyBytes, MaxAllowedIdempotencyKeyBytes, c.MaxIdempotencyKeyBytes,
		)
	}
	if c.MaxTaskTypeBytes < MinAllowedTaskTypeBytes || c.MaxTaskTypeBytes > MaxAllowedTaskTypeBytes {
		return fmt.Errorf(
			"FLOWCORE_MAX_TASK_TYPE_BYTES must be between %d and %d (got %d)",
			MinAllowedTaskTypeBytes, MaxAllowedTaskTypeBytes, c.MaxTaskTypeBytes,
		)
	}
	if c.MaxPageLimit < MinAllowedPageLimit || c.MaxPageLimit > MaxAllowedPageLimit {
		return fmt.Errorf(
			"FLOWCORE_MAX_PAGE_LIMIT must be between %d and %d (got %d)",
			MinAllowedPageLimit, MaxAllowedPageLimit, c.MaxPageLimit,
		)
	}
	if c.DefaultPageLimit < MinAllowedPageLimit || c.DefaultPageLimit > c.MaxPageLimit {
		return fmt.Errorf(
			"FLOWCORE_DEFAULT_PAGE_LIMIT must be between %d and FLOWCORE_MAX_PAGE_LIMIT (%d) (got %d)",
			MinAllowedPageLimit, c.MaxPageLimit, c.DefaultPageLimit,
		)
	}
	return nil
}

// LogValue implements slog.LogValuer for structured logging of configured limits.
func (c LimitsConfig) LogValue() slog.Value {
	return slog.GroupValue(c.LogAttrs()...)
}

// LogAttrs returns structured slog attributes for all configured limits.
func (c LimitsConfig) LogAttrs() []slog.Attr {
	return []slog.Attr{
		slog.Int64("max_request_body_bytes", c.MaxRequestBodyBytes),
		slog.Int("max_tasks_per_job", c.MaxTasksPerJob),
		slog.Int("max_task_payload_bytes", c.MaxTaskPayloadBytes),
		slog.Int("max_idempotency_key_bytes", c.MaxIdempotencyKeyBytes),
		slog.Int("max_task_type_bytes", c.MaxTaskTypeBytes),
		slog.Int("default_page_limit", c.DefaultPageLimit),
		slog.Int("max_page_limit", c.MaxPageLimit),
	}
}

func parseIntEnv(lookup func(string) (string, bool), key string, fallback int) (int, error) {
	raw, ok := lookup(key)
	if !ok || raw == "" {
		return fallback, nil
	}
	v, err := strconv.ParseInt(raw, 10, strconv.IntSize)
	if err != nil {
		return 0, fmt.Errorf("%s must be a valid integer", key)
	}
	return int(v), nil
}

func parseInt64Env(lookup func(string) (string, bool), key string, fallback int64) (int64, error) {
	raw, ok := lookup(key)
	if !ok || raw == "" {
		return fallback, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%s must be a valid 64-bit integer", key)
	}
	return v, nil
}
