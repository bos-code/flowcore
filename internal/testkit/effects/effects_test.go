package effects

import (
	"sync"
	"sync/atomic"
	"testing"
)

const id = "0b9b2c1e-6a51-4d2f-9a2e-6f1e2d3c4b5a"

func TestApplyIsIdempotentUnderConcurrency(t *testing.T) {
	s, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	var applied atomic.Int64
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := s.Apply(id)
			if err != nil {
				t.Error(err)
			}
			if ok {
				applied.Add(1)
			}
		}()
	}
	wg.Wait()
	if applied.Load() != 1 {
		t.Fatalf("applied %d times, want 1", applied.Load())
	}
	got, err := s.Applied()
	if err != nil || len(got) != 1 || got[0] != id {
		t.Fatalf("Applied = %v, %v", got, err)
	}
}

func TestApplyRejectsBadIDs(t *testing.T) {
	s, _ := Open(t.TempDir())
	for _, bad := range []string{"", "../x", "0B9B2C1E-6A51-4D2F-9A2E-6F1E2D3C4B5A", id + "x"} {
		if _, err := s.Apply(bad); err == nil {
			t.Fatalf("Apply(%q) accepted", bad)
		}
	}
	if _, err := Open(""); err == nil {
		t.Fatal("Open(\"\") accepted")
	}
}
