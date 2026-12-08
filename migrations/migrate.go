// Package migrations applies embedded, forward-only PostgreSQL migrations.
package migrations

import (
	"context"
	"crypto/sha256"
	"embed"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
)

//go:embed *.sql
var source embed.FS

var filename = regexp.MustCompile(`^([0-9]{4})_[a-z0-9_]+\.sql$`)
var dbname = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_-]{0,62}$`)

type migration struct {
	version int
	name    string
	sql     string
}

// ExpectedMigration describes an embedded schema migration and its SHA-256 digest.
type ExpectedMigration struct {
	Version  int
	Name     string
	Checksum string
}

// Expected returns the ordered embedded schema migrations and their SHA-256 checksums.
func Expected() ([]ExpectedMigration, error) {
	all, err := load(source)
	if err != nil {
		return nil, err
	}
	out := make([]ExpectedMigration, len(all))
	for i, m := range all {
		out[i] = ExpectedMigration{
			Version:  m.version,
			Name:     m.name,
			Checksum: migrationChecksum(m.sql),
		}
	}
	return out, nil
}

func migrationChecksum(sql string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(sql)))
}

func load(src fs.FS) ([]migration, error) {
	entries, err := fs.ReadDir(src, ".")
	if err != nil {
		return nil, err
	}
	var all []migration
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		m := filename.FindStringSubmatch(e.Name())
		if m == nil {
			return nil, fmt.Errorf("invalid migration name: %s", e.Name())
		}
		v, _ := strconv.Atoi(m[1])
		if v != len(all)+1 {
			return nil, fmt.Errorf("noncontiguous migration: %s", e.Name())
		}
		data, err := fs.ReadFile(src, e.Name())
		if err != nil {
			return nil, err
		}
		if strings.TrimSpace(string(data)) == "" {
			return nil, fmt.Errorf("empty migration: %s", e.Name())
		}
		all = append(all, migration{v, e.Name(), string(data)})
	}
	if len(all) == 0 {
		return nil, fmt.Errorf("no migrations")
	}
	return all, nil
}

func validate(get func(string) string) error {
	for _, k := range []string{"PGHOST", "PGPORT", "PGDATABASE", "PGUSER"} {
		if strings.TrimSpace(get(k)) == "" {
			return fmt.Errorf("%s must be set", k)
		}
	}
	if !dbname.MatchString(get("PGDATABASE")) {
		return fmt.Errorf("PGDATABASE must be a plain database name")
	}
	port, err := strconv.Atoi(get("PGPORT"))
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("invalid PGPORT")
	}
	return nil
}

// Apply uses psql on PATH and libpq connection environment variables.
func Apply(ctx context.Context, stdout, stderr io.Writer) error {
	all, err := load(source)
	if err != nil {
		return err
	}
	return apply(ctx, all, stdout, stderr)
}

func apply(ctx context.Context, all []migration, stdout, stderr io.Writer) error {
	if err := validate(os.Getenv); err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "psql", "-X", "-w", "-q", "-v", "ON_ERROR_STOP=1", "-f", "-")
	cmd.Stdin = strings.NewReader(script(all))
	cmd.Stdout, cmd.Stderr = stdout, stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("migration command failed: %w", err)
	}
	return nil
}

func script(all []migration) string {
	var b strings.Builder
	b.WriteString(`BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL search_path = pg_catalog, pg_temp;
SET LOCAL lock_timeout = '30s';
SET LOCAL statement_timeout = '60s';
SELECT pg_advisory_xact_lock(1179406167, 1);
CREATE SCHEMA IF NOT EXISTS flowcore;
CREATE TABLE IF NOT EXISTS flowcore.schema_migrations (
    version integer PRIMARY KEY CHECK (version > 0),
    name text NOT NULL UNIQUE,
    checksum text NOT NULL CHECK (checksum ~ '^[0-9a-f]{64}$'),
    applied_at timestamptz NOT NULL DEFAULT statement_timestamp()
);
CREATE TEMP TABLE flowcore_expected(version integer PRIMARY KEY, name text, checksum text) ON COMMIT DROP;
`)
	for _, m := range all {
		fmt.Fprintf(&b, "INSERT INTO pg_temp.flowcore_expected VALUES (%d, '%s', '%s');\n", m.version, m.name, migrationChecksum(m.sql))
	}
	b.WriteString(`DO $ledger$
BEGIN
    IF EXISTS (SELECT 1 FROM flowcore.schema_migrations a
        LEFT JOIN pg_temp.flowcore_expected e USING(version)
        WHERE e.version IS NULL OR e.name <> a.name OR e.checksum <> a.checksum)
    OR (SELECT count(*) FROM flowcore.schema_migrations) <>
        (SELECT coalesce(max(version),0) FROM flowcore.schema_migrations) THEN
        RAISE EXCEPTION 'unknown, modified or noncontiguous migration ledger';
    END IF;
END
$ledger$;
`)
	for _, m := range all {
		fmt.Fprintf(&b, "SELECT NOT EXISTS (SELECT 1 FROM flowcore.schema_migrations WHERE version=%d) AS pending \\gset\n", m.version)
		b.WriteString("\\if :pending\n")
		fmt.Fprintf(&b, "\\echo Applying %s\n", m.name)
		b.WriteString(m.sql)
		b.WriteString("\n")
		fmt.Fprintf(&b, "INSERT INTO flowcore.schema_migrations(version,name,checksum) VALUES (%d,'%s','%x');\n", m.version, m.name, sha256.Sum256([]byte(m.sql)))
		b.WriteString("\\endif\n")
	}
	b.WriteString("COMMIT;\n")
	return b.String()
}
