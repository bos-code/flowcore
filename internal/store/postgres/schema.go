package postgres

import (
	"context"

	"github.com/bos-code/flowcore/migrations"
	"github.com/jackc/pgx/v5"
)

type schemaQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

type appliedMigration struct {
	version  int
	name     string
	checksum string
}

// VerifySchema verifies that the flowcore schema, required tables, runtime user
// privileges, and applied migration ledger match migrations.Expected() without
// ever executing migrations.
func (s *Store) VerifySchema(ctx context.Context) error {
	if s == nil || s.pool == nil || s.closed.Load() {
		return NewError("verify_schema", ReasonShuttingDown, "", false, ErrShuttingDown)
	}

	probeCtx, cancel := s.WithHealthTimeout(ctx)
	defer cancel()

	expected, err := migrations.Expected()
	if err != nil {
		return NewError("verify_schema", ReasonSchemaIncompatible, "", false, ErrSchemaIncompatible)
	}

	if err := verifySchemaWithQuerier(probeCtx, s.pool, expected); err != nil {
		if s.closed.Load() {
			return NewError("verify_schema", ReasonShuttingDown, "", false, ErrShuttingDown)
		}
		return err
	}
	return nil
}

func verifySchemaWithQuerier(ctx context.Context, q schemaQuerier, expected []migrations.ExpectedMigration) error {
	var schemaExists bool
	if err := q.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'flowcore')`).Scan(&schemaExists); err != nil {
		return ClassifyError("verify_schema", err)
	}
	if !schemaExists {
		return NewError("verify_schema", ReasonSchemaMissing, "", false, ErrSchemaMissing)
	}

	var hasMigrationsTable, hasJobsTable, hasTasksTable, hasAttemptsTable bool
	if err := q.QueryRow(ctx, `
		SELECT
			to_regclass('flowcore.schema_migrations') IS NOT NULL,
			to_regclass('flowcore.jobs') IS NOT NULL,
			to_regclass('flowcore.tasks') IS NOT NULL,
			to_regclass('flowcore.task_attempts') IS NOT NULL
	`).Scan(&hasMigrationsTable, &hasJobsTable, &hasTasksTable, &hasAttemptsTable); err != nil {
		return ClassifyError("verify_schema", err)
	}
	if !hasMigrationsTable || !hasJobsTable || !hasTasksTable || !hasAttemptsTable {
		return NewError("verify_schema", ReasonSchemaMissing, "", false, ErrSchemaMissing)
	}

	var hasSchemaUsage, hasMigrationsSelect, hasJobsPrivs, hasTasksPrivs, hasAttemptsPrivs bool
	if err := q.QueryRow(ctx, `
		SELECT
			has_schema_privilege(current_user, 'flowcore', 'USAGE'),
			has_table_privilege(current_user, 'flowcore.schema_migrations', 'SELECT'),
			has_table_privilege(current_user, 'flowcore.jobs', 'SELECT, INSERT, UPDATE'),
			has_table_privilege(current_user, 'flowcore.tasks', 'SELECT, INSERT, UPDATE'),
			has_table_privilege(current_user, 'flowcore.task_attempts', 'SELECT, INSERT, UPDATE')
	`).Scan(&hasSchemaUsage, &hasMigrationsSelect, &hasJobsPrivs, &hasTasksPrivs, &hasAttemptsPrivs); err != nil {
		return ClassifyError("verify_schema", err)
	}
	if !hasSchemaUsage || !hasMigrationsSelect || !hasJobsPrivs || !hasTasksPrivs || !hasAttemptsPrivs {
		return NewError("verify_schema", ReasonPermissionDenied, "", false, ErrPermissionDenied)
	}

	rows, err := q.Query(ctx, `SELECT version, name, checksum FROM flowcore.schema_migrations ORDER BY version`)
	if err != nil {
		return ClassifyError("verify_schema", err)
	}
	defer rows.Close()

	var applied []appliedMigration
	for rows.Next() {
		var m appliedMigration
		if err := rows.Scan(&m.version, &m.name, &m.checksum); err != nil {
			return ClassifyError("verify_schema", err)
		}
		applied = append(applied, m)
	}
	if err := rows.Err(); err != nil {
		return ClassifyError("verify_schema", err)
	}

	return validateLedger(applied, expected)
}

func validateLedger(applied []appliedMigration, expected []migrations.ExpectedMigration) error {
	if len(applied) == 0 {
		return NewError("verify_schema", ReasonSchemaMissing, "", false, ErrSchemaMissing)
	}
	if len(expected) == 0 {
		return NewError("verify_schema", ReasonSchemaIncompatible, "", false, ErrSchemaIncompatible)
	}

	expectedByVersion := make(map[int]migrations.ExpectedMigration, len(expected))
	for _, exp := range expected {
		if exp.Version <= 0 {
			return NewError("verify_schema", ReasonSchemaIncompatible, "", false, ErrSchemaIncompatible)
		}
		if _, dup := expectedByVersion[exp.Version]; dup {
			return NewError("verify_schema", ReasonSchemaIncompatible, "", false, ErrSchemaIncompatible)
		}
		expectedByVersion[exp.Version] = exp
	}

	if len(applied) != len(expectedByVersion) {
		return NewError("verify_schema", ReasonSchemaIncompatible, "", false, ErrSchemaIncompatible)
	}

	seen := make(map[int]bool, len(applied))
	for _, a := range applied {
		exp, ok := expectedByVersion[a.version]
		if !ok || seen[a.version] {
			return NewError("verify_schema", ReasonSchemaIncompatible, "", false, ErrSchemaIncompatible)
		}
		seen[a.version] = true
		if a.name != exp.Name || a.checksum != exp.Checksum {
			return NewError("verify_schema", ReasonSchemaIncompatible, "", false, ErrSchemaIncompatible)
		}
	}

	return nil
}
