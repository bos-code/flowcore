package main

import (
	"bytes"
	"context"
	"log/slog"
	"math"
	"strings"
	"testing"
	"time"
)

func TestRunRejectsBadConfigWithoutLeakingToken(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		want string
	}{
		{"no_token", map[string]string{}, "FLOWCORE_WORKER_TOKEN"},
		{"bad_concurrency", map[string]string{"FLOWCORE_WORKER_TOKEN": "secret_tok", "FLOWCORE_WORKER_CONCURRENCY": "0"}, "FLOWCORE_WORKER_CONCURRENCY"},
		{"bad_drain", map[string]string{"FLOWCORE_WORKER_TOKEN": "secret_tok", "FLOWCORE_WORKER_DRAIN_TIMEOUT": "soon"}, "FLOWCORE_WORKER_DRAIN_TIMEOUT"},
		{"bad_url", map[string]string{"FLOWCORE_WORKER_TOKEN": "secret_tok", "FLOWCORE_API_URL": "ftp://x"}, "base URL"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var logs bytes.Buffer
			err := run(context.Background(), func(k string) (string, bool) { v, ok := c.env[k]; return v, ok }, slog.New(slog.NewJSONHandler(&logs, nil)))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("run = %v, want error naming %s", err, c.want)
			}
			if strings.Contains(err.Error()+logs.String(), "secret_tok") {
				t.Fatal("token leaked")
			}
		})
	}
}

func TestWaitCapsHugeDurationsWithoutOverflow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	// Before the fix, math.MaxInt milliseconds overflowed to a negative
	// duration and wait returned at once with nil.
	if err := wait(ctx, math.MaxInt); err == nil {
		t.Fatal("wait returned before the context ended")
	}
}
