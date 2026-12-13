package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"
	"unicode"
	"unicode/utf8"
)

// Phase 04 execution defaults (PHASE_04.md decision D6, ADR-014).
const (
	DefaultLeaseDuration = 30 * time.Second
	MinLeaseDuration     = 5 * time.Second
	MaxLeaseDuration     = 10 * time.Minute

	DefaultHeartbeatInterval = 10 * time.Second
	MinHeartbeatInterval     = 1 * time.Second

	DefaultBackoffBase = 1 * time.Second
	MinBackoffBase     = 10 * time.Millisecond
	DefaultBackoffCap  = 60 * time.Second
	MaxBackoffCap      = 1 * time.Hour

	DefaultSweepInterval = 5 * time.Second
	MinSweepInterval     = 100 * time.Millisecond
	MaxSweepInterval     = 5 * time.Minute

	DefaultSweepBatch = 500
	MinSweepBatch     = 1
	MaxSweepBatch     = 5000

	DefaultClaimMaxBatch = 32
	MinClaimMaxBatch     = 1
	MaxClaimMaxBatch     = 256

	// DefaultMaxTaskResultBytes is the API cap on a completed task's result (16 KiB).
	DefaultMaxTaskResultBytes = 16 << 10
	MinTaskResultBytes        = 2
	// MaxTaskResultBytes matches CHECK (octet_length(result::text) <= 65536) in 0002.
	MaxTaskResultBytes = 65536

	// DefaultMaxErrorMessageBytes matches CHECK (octet_length(error_message) <= 1024) in 0002.
	DefaultMaxErrorMessageBytes = 1024
	MinErrorMessageBytes        = 64
	MaxErrorMessageBytes        = 1024

	// MinWorkerTokenBytes is the shortest accepted FLOWCORE_WORKER_TOKEN (decision D3).
	MinWorkerTokenBytes = 32
)

// ExecutionConfig holds validated worker-execution settings. WorkerToken is a
// secret: it is excluded from LogAttrs and String.
type ExecutionConfig struct {
	LeaseDuration        time.Duration
	HeartbeatInterval    time.Duration
	BackoffBase          time.Duration
	BackoffCap           time.Duration
	SweepInterval        time.Duration
	SweepBatch           int
	ClaimMaxBatch        int
	MaxTaskResultBytes   int
	MaxErrorMessageBytes int
	WorkerToken          string `json:"-"`
}

// DefaultExecutionConfig returns the D6 defaults with no worker token, which
// leaves worker endpoints disabled.
func DefaultExecutionConfig() ExecutionConfig {
	return ExecutionConfig{
		LeaseDuration:        DefaultLeaseDuration,
		HeartbeatInterval:    DefaultHeartbeatInterval,
		BackoffBase:          DefaultBackoffBase,
		BackoffCap:           DefaultBackoffCap,
		SweepInterval:        DefaultSweepInterval,
		SweepBatch:           DefaultSweepBatch,
		ClaimMaxBatch:        DefaultClaimMaxBatch,
		MaxTaskResultBytes:   DefaultMaxTaskResultBytes,
		MaxErrorMessageBytes: DefaultMaxErrorMessageBytes,
	}
}

// LoadExecutionConfig reads and validates ExecutionConfig from the process environment.
func LoadExecutionConfig() (ExecutionConfig, error) {
	return LoadExecutionConfigFrom(os.LookupEnv)
}

// LoadExecutionConfigFrom reads and validates ExecutionConfig using lookup.
func LoadExecutionConfigFrom(lookup func(string) (string, bool)) (ExecutionConfig, error) {
	if lookup == nil {
		return ExecutionConfig{}, errors.New("execution config lookup function is required")
	}
	cfg := DefaultExecutionConfig()
	var err error
	durations := []struct {
		key string
		dst *time.Duration
	}{
		{"FLOWCORE_LEASE_DURATION", &cfg.LeaseDuration},
		{"FLOWCORE_HEARTBEAT_INTERVAL", &cfg.HeartbeatInterval},
		{"FLOWCORE_RETRY_BACKOFF_BASE", &cfg.BackoffBase},
		{"FLOWCORE_RETRY_BACKOFF_CAP", &cfg.BackoffCap},
		{"FLOWCORE_SWEEP_INTERVAL", &cfg.SweepInterval},
	}
	for _, d := range durations {
		if *d.dst, err = parseDurationEnv(lookup, d.key, *d.dst); err != nil {
			return ExecutionConfig{}, err
		}
	}
	ints := []struct {
		key string
		dst *int
	}{
		{"FLOWCORE_SWEEP_BATCH", &cfg.SweepBatch},
		{"FLOWCORE_CLAIM_MAX_BATCH", &cfg.ClaimMaxBatch},
		{"FLOWCORE_MAX_TASK_RESULT_BYTES", &cfg.MaxTaskResultBytes},
		{"FLOWCORE_MAX_ERROR_MESSAGE_BYTES", &cfg.MaxErrorMessageBytes},
	}
	for _, n := range ints {
		if *n.dst, err = parseIntEnv(lookup, n.key, *n.dst); err != nil {
			return ExecutionConfig{}, err
		}
	}
	if raw, ok := lookup("FLOWCORE_WORKER_TOKEN"); ok {
		cfg.WorkerToken = raw
	}
	if err := cfg.Validate(); err != nil {
		return ExecutionConfig{}, err
	}
	return cfg, nil
}

// WorkerEndpointsEnabled reports whether a worker token is configured.
func (c ExecutionConfig) WorkerEndpointsEnabled() bool { return c.WorkerToken != "" }

// Validate enforces individual and cross-field bounds. Error messages never
// include the worker token.
func (c ExecutionConfig) Validate() error {
	if c.LeaseDuration < MinLeaseDuration || c.LeaseDuration > MaxLeaseDuration {
		return fmt.Errorf("FLOWCORE_LEASE_DURATION must be between %s and %s (got %s)", MinLeaseDuration, MaxLeaseDuration, c.LeaseDuration)
	}
	// At least two heartbeats must fit in one lease so one lost heartbeat does not lose the lease.
	if c.HeartbeatInterval < MinHeartbeatInterval || c.HeartbeatInterval > c.LeaseDuration/2 {
		return fmt.Errorf("FLOWCORE_HEARTBEAT_INTERVAL must be between %s and half of FLOWCORE_LEASE_DURATION (%s) (got %s)", MinHeartbeatInterval, c.LeaseDuration/2, c.HeartbeatInterval)
	}
	if c.BackoffBase < MinBackoffBase || c.BackoffBase > c.BackoffCap {
		return fmt.Errorf("FLOWCORE_RETRY_BACKOFF_BASE must be between %s and FLOWCORE_RETRY_BACKOFF_CAP (%s) (got %s)", MinBackoffBase, c.BackoffCap, c.BackoffBase)
	}
	if c.BackoffCap > MaxBackoffCap {
		return fmt.Errorf("FLOWCORE_RETRY_BACKOFF_CAP must be at most %s (got %s)", MaxBackoffCap, c.BackoffCap)
	}
	if c.SweepInterval < MinSweepInterval || c.SweepInterval > MaxSweepInterval {
		return fmt.Errorf("FLOWCORE_SWEEP_INTERVAL must be between %s and %s (got %s)", MinSweepInterval, MaxSweepInterval, c.SweepInterval)
	}
	if c.SweepBatch < MinSweepBatch || c.SweepBatch > MaxSweepBatch {
		return fmt.Errorf("FLOWCORE_SWEEP_BATCH must be between %d and %d (got %d)", MinSweepBatch, MaxSweepBatch, c.SweepBatch)
	}
	if c.ClaimMaxBatch < MinClaimMaxBatch || c.ClaimMaxBatch > MaxClaimMaxBatch {
		return fmt.Errorf("FLOWCORE_CLAIM_MAX_BATCH must be between %d and %d (got %d)", MinClaimMaxBatch, MaxClaimMaxBatch, c.ClaimMaxBatch)
	}
	if c.MaxTaskResultBytes < MinTaskResultBytes || c.MaxTaskResultBytes > MaxTaskResultBytes {
		return fmt.Errorf("FLOWCORE_MAX_TASK_RESULT_BYTES must be between %d and %d (got %d)", MinTaskResultBytes, MaxTaskResultBytes, c.MaxTaskResultBytes)
	}
	if c.MaxErrorMessageBytes < MinErrorMessageBytes || c.MaxErrorMessageBytes > MaxErrorMessageBytes {
		return fmt.Errorf("FLOWCORE_MAX_ERROR_MESSAGE_BYTES must be between %d and %d (got %d)", MinErrorMessageBytes, MaxErrorMessageBytes, c.MaxErrorMessageBytes)
	}
	if c.WorkerToken != "" {
		if len(c.WorkerToken) < MinWorkerTokenBytes {
			return fmt.Errorf("FLOWCORE_WORKER_TOKEN must be at least %d bytes", MinWorkerTokenBytes)
		}
		if !utf8.ValidString(c.WorkerToken) {
			return errors.New("FLOWCORE_WORKER_TOKEN must be valid UTF-8")
		}
		for _, r := range c.WorkerToken {
			if unicode.IsSpace(r) || unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
				return errors.New("FLOWCORE_WORKER_TOKEN must not contain whitespace, control or format characters")
			}
		}
	}
	return nil
}

// String omits the worker token.
func (c ExecutionConfig) String() string {
	return fmt.Sprintf("ExecutionConfig{lease=%s heartbeat=%s backoff_base=%s backoff_cap=%s sweep=%s/%d claim_max=%d result_max=%d error_max=%d worker_endpoints=%t}",
		c.LeaseDuration, c.HeartbeatInterval, c.BackoffBase, c.BackoffCap, c.SweepInterval, c.SweepBatch,
		c.ClaimMaxBatch, c.MaxTaskResultBytes, c.MaxErrorMessageBytes, c.WorkerEndpointsEnabled())
}

// LogValue implements slog.LogValuer without the worker token.
func (c ExecutionConfig) LogValue() slog.Value { return slog.GroupValue(c.LogAttrs()...) }

// LogAttrs returns structured attributes for the configuration, never the worker token.
func (c ExecutionConfig) LogAttrs() []slog.Attr {
	return []slog.Attr{
		slog.Duration("lease_duration", c.LeaseDuration),
		slog.Duration("heartbeat_interval", c.HeartbeatInterval),
		slog.Duration("retry_backoff_base", c.BackoffBase),
		slog.Duration("retry_backoff_cap", c.BackoffCap),
		slog.Duration("sweep_interval", c.SweepInterval),
		slog.Int("sweep_batch", c.SweepBatch),
		slog.Int("claim_max_batch", c.ClaimMaxBatch),
		slog.Int("max_task_result_bytes", c.MaxTaskResultBytes),
		slog.Int("max_error_message_bytes", c.MaxErrorMessageBytes),
		slog.Bool("worker_endpoints_enabled", c.WorkerEndpointsEnabled()),
	}
}
