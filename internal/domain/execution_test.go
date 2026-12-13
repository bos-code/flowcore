package domain

import (
	"errors"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
	"time"
)

type fixedRand struct{ last int64 }

// Int64N returns n-1, the largest value, and records n.
func (f *fixedRand) Int64N(n int64) int64 { f.last = n; return n - 1 }

func TestBackoffCeiling(t *testing.T) {
	p := BackoffPolicy{Base: time.Second, Cap: 60 * time.Second}
	cases := map[int]time.Duration{0: 0, -1: 0, 1: time.Second, 2: 2 * time.Second, 3: 4 * time.Second,
		6: 32 * time.Second, 7: 60 * time.Second, 100: 60 * time.Second, 1 << 30: 60 * time.Second}
	for attempt, want := range cases {
		if got := BackoffCeiling(attempt, p); got != want {
			t.Errorf("attempt %d: got %s want %s", attempt, got, want)
		}
	}
	if got := BackoffCeiling(3, BackoffPolicy{Base: time.Hour, Cap: time.Minute}); got != time.Minute {
		t.Errorf("base above cap must clamp, got %s", got)
	}
	if got := BackoffCeiling(5, BackoffPolicy{Cap: time.Minute}); got != 0 {
		t.Errorf("zero base must give 0, got %s", got)
	}
}

func TestBackoffFullJitter(t *testing.T) {
	p := BackoffPolicy{Base: time.Second, Cap: 60 * time.Second}
	f := &fixedRand{}
	if got := Backoff(3, p, f); got != 4*time.Second || f.last != int64(4*time.Second)+1 {
		t.Fatalf("upper bound: got %s, n=%d", got, f.last)
	}
	if got := Backoff(3, p, nil); got != 4*time.Second {
		t.Fatalf("nil rng must return the ceiling, got %s", got)
	}
	rng := rand.New(rand.NewPCG(1, 2))
	var sum time.Duration
	const n = 20000
	for i := 0; i < n; i++ {
		d := Backoff(7, p, rng)
		if d < 0 || d > 60*time.Second {
			t.Fatalf("delay out of range: %s", d)
		}
		sum += d
	}
	// Full jitter is uniform on [0, cap]: the mean must be near cap/2.
	if mean := sum / n; mean < 28*time.Second || mean > 32*time.Second {
		t.Fatalf("mean %s not near 30s", mean)
	}
}

func TestAttemptOutcomes(t *testing.T) {
	for _, o := range []string{"running", "succeeded", "retryable_failure", "permanent_failure", "lease_expired"} {
		if !IsValidAttemptOutcome(o) {
			t.Errorf("%s should be valid", o)
		}
	}
	if IsValidAttemptOutcome("cancelled") {
		t.Error("cancelled is not a Phase 04 outcome")
	}
	if AttemptOutcomeSucceeded.IsFailure() || AttemptOutcomeRunning.IsFailure() || !AttemptOutcomeLeaseExpired.IsFailure() {
		t.Error("IsFailure must match task_attempts_error_only_on_failure")
	}
}

func TestExecutionFieldValidation(t *testing.T) {
	if id, err := ValidateWorkerID("  worker-a  "); err != nil || id != "worker-a" {
		t.Fatalf("got %q %v", id, err)
	}
	for _, bad := range []string{"", "   ", "a\tb", strings.Repeat("w", 129), "\xff"} {
		if _, err := ValidateWorkerID(bad); !errors.Is(err, ErrValidation) {
			t.Errorf("worker_id %q accepted", bad)
		}
	}
	for _, ok := range []string{"upstream_timeout", "handler_panic", "http.503", "a-b"} {
		if err := ValidateErrorCode(ok); err != nil {
			t.Errorf("%q rejected: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "Upper", "has space", strings.Repeat("x", 65)} {
		if err := ValidateErrorCode(bad); !errors.Is(err, ErrValidation) {
			t.Errorf("error_code %q accepted", bad)
		}
	}
	if err := ValidateErrorMessage("upstream returned 503", 1024); err != nil {
		t.Fatal(err)
	}
	if err := ValidateErrorMessage(strings.Repeat("x", 1025), 1024); !errors.Is(err, ErrValidation) {
		t.Error("oversized message accepted")
	}
	if err := ValidateErrorMessage("line\nbreak", 1024); !errors.Is(err, ErrValidation) {
		t.Error("control character accepted")
	}
}

func TestBackoffMaxCeilingDoesNotPanic(t *testing.T) {
	p := BackoffPolicy{Base: time.Duration(math.MaxInt64), Cap: time.Duration(math.MaxInt64)}
	d := Backoff(1, p, rand.New(rand.NewPCG(1, 2)))
	if d < 0 {
		t.Fatalf("Backoff = %v, want non-negative", d)
	}
}

func TestValidateClaimTaskTypes(t *testing.T) {
	got, err := ValidateClaimTaskTypes([]string{" a ", "b"}, 128)
	if err != nil || len(got) != 2 || got[0] != "a" {
		t.Fatalf("= %v, %v", got, err)
	}
	many := make([]string, MaxClaimTaskTypes+1)
	for i := range many {
		many[i] = strings.Repeat("t", i+1)
	}
	for _, bad := range [][]string{nil, {}, {""}, {"a", "a "}, {"x\x01"}, {strings.Repeat("t", 129)}, many} {
		var ve *ValidationError
		if _, err := ValidateClaimTaskTypes(bad, 128); !errors.As(err, &ve) {
			t.Fatalf("%q: err = %v, want validation error", bad, err)
		}
	}
}
