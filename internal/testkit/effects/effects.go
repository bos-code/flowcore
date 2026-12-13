// Package effects is a test-only idempotent effect store for synthetic
// workers (PHASE_04 FC-016). Each task ID gets at most one effect file, so a
// handler that runs twice for the same task produces one effect. It lives
// outside PostgreSQL so M01 can reconcile it independently of FlowCore.
package effects

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// Store keeps one empty file per applied task ID in a directory.
type Store struct{ dir string }

// Open creates dir if needed and returns a store over it.
func Open(dir string) (*Store, error) {
	if dir == "" {
		return nil, errors.New("effects: directory is required")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &Store{dir: dir}, nil
}

func validID(id string) bool {
	if len(id) != 36 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
		} else if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// Apply records the effect for taskID. It reports true when this call made
// the effect and false when it already existed. Concurrent calls from several
// processes agree: the file is created with O_EXCL.
func (s *Store) Apply(taskID string) (bool, error) {
	if !validID(taskID) {
		return false, fmt.Errorf("effects: invalid task ID %q", taskID)
	}
	f, err := os.OpenFile(filepath.Join(s.dir, taskID), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if errors.Is(err, os.ErrExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, f.Close()
}

// Applied returns the task IDs that have an effect.
func (s *Store) Applied() ([]string, error) {
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.Type().IsRegular() && validID(e.Name()) {
			out = append(out, e.Name())
		}
	}
	return out, nil
}
