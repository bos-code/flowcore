package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/bos-code/flowcore/internal/config"
	"github.com/bos-code/flowcore/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

type fakeRow struct {
	scanFn func(dest ...any) error
}

func (r fakeRow) Scan(dest ...any) error {
	return r.scanFn(dest...)
}

type fakeRows struct {
	rows   []appliedMigration
	idx    int
	err    error
	closed bool
}

func (r *fakeRows) Close() {
	r.closed = true
}

func (r *fakeRows) Err() error {
	return r.err
}

func (r *fakeRows) CommandTag() pgconn.CommandTag {
	return pgconn.CommandTag{}
}

func (r *fakeRows) FieldDescriptions() []pgconn.FieldDescription {
	return nil
}

func (r *fakeRows) Next() bool {
	if r.closed || r.err != nil || r.idx >= len(r.rows) {
		r.closed = true
		return false
	}
	r.idx++
	return true
}

func (r *fakeRows) Scan(dest ...any) error {
	m := r.rows[r.idx-1]
	*dest[0].(*int) = m.version
	*dest[1].(*string) = m.name
	*dest[2].(*string) = m.checksum
	return nil
}

func (r *fakeRows) Values() ([]any, error) {
	return nil, nil
}

func (r *fakeRows) RawValues() [][]byte {
	return nil
}

func (r *fakeRows) Conn() *pgx.Conn {
	return nil
}

func (r *fakeRows) TypeMap() *pgtype.Map {
	return nil
}

type fakeSchemaQuerier struct {
	schemaExists    bool
	schemaQueryErr  error
	tables          [4]bool
	tablesQueryErr  error
	privs           [5]bool
	privsQueryErr   error
	ledger          []appliedMigration
	ledgerQueryErr  error
	ledgerIterErr   error
	queriesExecuted int
}

func (q *fakeSchemaQuerier) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	q.queriesExecuted++
	switch {
	case strings.Contains(sql, "pg_namespace"):
		return fakeRow{scanFn: func(dest ...any) error {
			if q.schemaQueryErr != nil {
				return q.schemaQueryErr
			}
			*dest[0].(*bool) = q.schemaExists
			return nil
		}}
	case strings.Contains(sql, "to_regclass"):
		return fakeRow{scanFn: func(dest ...any) error {
			if q.tablesQueryErr != nil {
				return q.tablesQueryErr
			}
			for i := 0; i < 4; i++ {
				*dest[i].(*bool) = q.tables[i]
			}
			return nil
		}}
	case strings.Contains(sql, "has_schema_privilege"):
		return fakeRow{scanFn: func(dest ...any) error {
			if q.privsQueryErr != nil {
				return q.privsQueryErr
			}
			for i := 0; i < 5; i++ {
				*dest[i].(*bool) = q.privs[i]
			}
			return nil
		}}
	default:
		return fakeRow{scanFn: func(_ ...any) error {
			return errors.New("unexpected QueryRow SQL")
		}}
	}
}

func (q *fakeSchemaQuerier) Query(_ context.Context, _ string, _ ...any) (pgx.Rows, error) {
	q.queriesExecuted++
	if q.ledgerQueryErr != nil {
		return nil, q.ledgerQueryErr
	}
	return &fakeRows{rows: q.ledger, err: q.ledgerIterErr}, nil
}

func healthyFakeQuerier(expected []migrations.ExpectedMigration) *fakeSchemaQuerier {
	ledger := make([]appliedMigration, len(expected))
	for i, m := range expected {
		ledger[i] = appliedMigration{
			version:  m.Version,
			name:     m.Name,
			checksum: m.Checksum,
		}
	}
	return &fakeSchemaQuerier{
		schemaExists: true,
		tables:       [4]bool{true, true, true, true},
		privs:        [5]bool{true, true, true, true, true},
		ledger:       ledger,
	}
}

func TestValidateLedger(t *testing.T) {
	expectedOne := []migrations.ExpectedMigration{
		{Version: 1, Name: "0001_execution.sql", Checksum: strings.Repeat("a", 64)},
	}
	expectedTwo := []migrations.ExpectedMigration{
		{Version: 1, Name: "0001_execution.sql", Checksum: strings.Repeat("a", 64)},
		{Version: 2, Name: "0002_leases.sql", Checksum: strings.Repeat("b", 64)},
	}

	cases := []struct {
		name     string
		applied  []appliedMigration
		expected []migrations.ExpectedMigration
		reason   string
		sentinel error
	}{
		{
			name:     "empty_ledger",
			applied:  nil,
			expected: expectedOne,
			reason:   ReasonSchemaMissing,
			sentinel: ErrSchemaMissing,
		},
		{
			name: "unapplied_partial_migration",
			applied: []appliedMigration{
				{version: 1, name: "0001_execution.sql", checksum: strings.Repeat("a", 64)},
			},
			expected: expectedTwo,
			reason:   ReasonSchemaIncompatible,
			sentinel: ErrSchemaIncompatible,
		},
		{
			name: "future_migration_version_extra",
			applied: []appliedMigration{
				{version: 1, name: "0001_execution.sql", checksum: strings.Repeat("a", 64)},
				{version: 2, name: "0002_future.sql", checksum: strings.Repeat("b", 64)},
			},
			expected: expectedOne,
			reason:   ReasonSchemaIncompatible,
			sentinel: ErrSchemaIncompatible,
		},
		{
			name: "higher_than_expected_version_only",
			applied: []appliedMigration{
				{version: 2, name: "0002_future.sql", checksum: strings.Repeat("b", 64)},
			},
			expected: expectedOne,
			reason:   ReasonSchemaIncompatible,
			sentinel: ErrSchemaIncompatible,
		},
		{
			name: "unknown_version_same_count",
			applied: []appliedMigration{
				{version: 1, name: "0001_execution.sql", checksum: strings.Repeat("a", 64)},
				{version: 3, name: "0003_other.sql", checksum: strings.Repeat("c", 64)},
			},
			expected: expectedTwo,
			reason:   ReasonSchemaIncompatible,
			sentinel: ErrSchemaIncompatible,
		},
		{
			name: "duplicate_version",
			applied: []appliedMigration{
				{version: 1, name: "0001_execution.sql", checksum: strings.Repeat("a", 64)},
				{version: 1, name: "0001_execution.sql", checksum: strings.Repeat("a", 64)},
			},
			expected: expectedTwo,
			reason:   ReasonSchemaIncompatible,
			sentinel: ErrSchemaIncompatible,
		},
		{
			name: "name_mismatch",
			applied: []appliedMigration{
				{version: 1, name: "0001_renamed.sql", checksum: strings.Repeat("a", 64)},
			},
			expected: expectedOne,
			reason:   ReasonSchemaIncompatible,
			sentinel: ErrSchemaIncompatible,
		},
		{
			name: "checksum_mismatch",
			applied: []appliedMigration{
				{version: 1, name: "0001_execution.sql", checksum: strings.Repeat("f", 64)},
			},
			expected: expectedOne,
			reason:   ReasonSchemaIncompatible,
			sentinel: ErrSchemaIncompatible,
		},
		{
			name: "valid_single_match",
			applied: []appliedMigration{
				{version: 1, name: "0001_execution.sql", checksum: strings.Repeat("a", 64)},
			},
			expected: expectedOne,
		},
		{
			name: "valid_multi_match",
			applied: []appliedMigration{
				{version: 1, name: "0001_execution.sql", checksum: strings.Repeat("a", 64)},
				{version: 2, name: "0002_leases.sql", checksum: strings.Repeat("b", 64)},
			},
			expected: expectedTwo,
		},
		{
			name: "empty_expected",
			applied: []appliedMigration{
				{version: 1, name: "0001_execution.sql", checksum: strings.Repeat("a", 64)},
			},
			expected: nil,
			reason:   ReasonSchemaIncompatible,
			sentinel: ErrSchemaIncompatible,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateLedger(tc.applied, tc.expected)
			if tc.reason == "" {
				if err != nil {
					t.Fatalf("expected nil, got %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error with reason %q, got nil", tc.reason)
			}
			if got := ReasonOf(err); got != tc.reason {
				t.Fatalf("ReasonOf = %q, want %q (err=%v)", got, tc.reason, err)
			}
			if !errors.Is(err, tc.sentinel) {
				t.Fatalf("expected errors.Is(err, %v), got %v", tc.sentinel, err)
			}
		})
	}
}

func TestVerifySchemaWithQuerier(t *testing.T) {
	expected, err := migrations.Expected()
	if err != nil {
		t.Fatalf("migrations.Expected: %v", err)
	}
	if len(expected) == 0 {
		t.Fatal("expected at least one embedded migration")
	}

	t.Run("valid_schema", func(t *testing.T) {
		q := healthyFakeQuerier(expected)
		if err := verifySchemaWithQuerier(context.Background(), q, expected); err != nil {
			t.Fatalf("expected nil, got %v", err)
		}
		if q.queriesExecuted != 4 {
			t.Fatalf("queriesExecuted = %d, want 4", q.queriesExecuted)
		}
	})

	t.Run("missing_schema", func(t *testing.T) {
		q := healthyFakeQuerier(expected)
		q.schemaExists = false
		err := verifySchemaWithQuerier(context.Background(), q, expected)
		if ReasonOf(err) != ReasonSchemaMissing || !errors.Is(err, ErrSchemaMissing) {
			t.Fatalf("got (%v, reason=%q), want schema_missing", err, ReasonOf(err))
		}
		if q.queriesExecuted != 1 {
			t.Fatalf("should short-circuit after schema check, queriesExecuted = %d", q.queriesExecuted)
		}
	})

	tableNames := []string{"schema_migrations", "jobs", "tasks", "task_attempts"}
	for i, name := range tableNames {
		t.Run("missing_table_"+name, func(t *testing.T) {
			q := healthyFakeQuerier(expected)
			q.tables[i] = false
			err := verifySchemaWithQuerier(context.Background(), q, expected)
			if ReasonOf(err) != ReasonSchemaMissing || !errors.Is(err, ErrSchemaMissing) {
				t.Fatalf("got (%v, reason=%q), want schema_missing", err, ReasonOf(err))
			}
			if q.queriesExecuted != 2 {
				t.Fatalf("should short-circuit after table check, queriesExecuted = %d", q.queriesExecuted)
			}
		})
	}

	privNames := []string{"schema_usage", "schema_migrations_select", "jobs_privs", "tasks_privs", "task_attempts_privs"}
	for i, name := range privNames {
		t.Run("permission_denied_"+name, func(t *testing.T) {
			q := healthyFakeQuerier(expected)
			q.privs[i] = false
			err := verifySchemaWithQuerier(context.Background(), q, expected)
			if ReasonOf(err) != ReasonPermissionDenied || !errors.Is(err, ErrPermissionDenied) {
				t.Fatalf("got (%v, reason=%q), want database_permission_denied", err, ReasonOf(err))
			}
			if q.queriesExecuted != 3 {
				t.Fatalf("should short-circuit after privilege check, queriesExecuted = %d", q.queriesExecuted)
			}
		})
	}

	t.Run("sqlstate_42501_on_regclass", func(t *testing.T) {
		q := healthyFakeQuerier(expected)
		q.tablesQueryErr = &pgconn.PgError{Code: "42501", Message: "permission denied for schema flowcore"}
		err := verifySchemaWithQuerier(context.Background(), q, expected)
		if ReasonOf(err) != ReasonPermissionDenied || !errors.Is(err, ErrPermissionDenied) {
			t.Fatalf("got (%v, reason=%q), want database_permission_denied", err, ReasonOf(err))
		}
	})

	t.Run("sqlstate_42501_on_ledger", func(t *testing.T) {
		q := healthyFakeQuerier(expected)
		q.ledgerQueryErr = &pgconn.PgError{Code: "42501", Message: "permission denied for table schema_migrations"}
		err := verifySchemaWithQuerier(context.Background(), q, expected)
		if ReasonOf(err) != ReasonPermissionDenied || !errors.Is(err, ErrPermissionDenied) {
			t.Fatalf("got (%v, reason=%q), want database_permission_denied", err, ReasonOf(err))
		}
	})

	t.Run("empty_ledger", func(t *testing.T) {
		q := healthyFakeQuerier(expected)
		q.ledger = nil
		err := verifySchemaWithQuerier(context.Background(), q, expected)
		if ReasonOf(err) != ReasonSchemaMissing || !errors.Is(err, ErrSchemaMissing) {
			t.Fatalf("got (%v, reason=%q), want schema_missing", err, ReasonOf(err))
		}
	})

	t.Run("checksum_mismatch", func(t *testing.T) {
		q := healthyFakeQuerier(expected)
		q.ledger[0].checksum = strings.Repeat("0", 64)
		err := verifySchemaWithQuerier(context.Background(), q, expected)
		if ReasonOf(err) != ReasonSchemaIncompatible || !errors.Is(err, ErrSchemaIncompatible) {
			t.Fatalf("got (%v, reason=%q), want schema_incompatible", err, ReasonOf(err))
		}
	})

	t.Run("rows_iteration_timeout", func(t *testing.T) {
		q := healthyFakeQuerier(expected)
		q.ledgerIterErr = context.DeadlineExceeded
		err := verifySchemaWithQuerier(context.Background(), q, expected)
		if ReasonOf(err) != ReasonDatabaseTimeout || !errors.Is(err, ErrDatabaseTimeout) {
			t.Fatalf("got (%v, reason=%q), want database_timeout", err, ReasonOf(err))
		}
	})
}

func TestVerifySchemaClosedStore(t *testing.T) {
	var nilStore *Store
	if err := nilStore.VerifySchema(context.Background()); ReasonOf(err) != ReasonShuttingDown {
		t.Fatalf("nil Store VerifySchema reason = %q, want shutting_down", ReasonOf(err))
	}

	cfg := config.DefaultDatabaseConfig("postgres://127.0.0.1:5432/flowcore?sslmode=disable")
	store, err := New(context.Background(), cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	store.Close()
	if err := store.VerifySchema(context.Background()); ReasonOf(err) != ReasonShuttingDown {
		t.Fatalf("closed Store VerifySchema reason = %q, want shutting_down", ReasonOf(err))
	}
}

// TestValidateLedgerPhase04Compatibility proves, against the real embedded
// migrations, that a server built with 0002 rejects a database migrated only
// to 0001, and that a server built only with 0001 rejects a 0002 database.
func TestValidateLedgerPhase04Compatibility(t *testing.T) {
	expected, err := migrations.Expected()
	if err != nil {
		t.Fatal(err)
	}
	if len(expected) < 2 || expected[1].Name != "0002_execution_results.sql" {
		t.Fatalf("expected 0002_execution_results.sql to be embedded, got %+v", expected)
	}
	ledger := healthyFakeQuerier(expected).ledger
	if err := validateLedger(ledger, expected); err != nil {
		t.Fatalf("matching ledger rejected: %v", err)
	}
	if err := validateLedger(ledger[:1], expected); ReasonOf(err) != ReasonSchemaIncompatible {
		t.Fatalf("0001-only database with 0002 server: want schema_incompatible, got %v", err)
	}
	if err := validateLedger(ledger, expected[:1]); ReasonOf(err) != ReasonSchemaIncompatible {
		t.Fatalf("0002 database with 0001-only server: want schema_incompatible, got %v", err)
	}
}
