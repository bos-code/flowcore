package migrations

import (
	"strings"
	"testing"
	"testing/fstest"
)

func TestLoad(t *testing.T) {
	all, err := load(fstest.MapFS{
		"0002_second.sql": {Data: []byte("SELECT 2;")},
		"0001_first.sql":  {Data: []byte("SELECT 1;")},
	})
	if err != nil || len(all) != 2 || all[0].version != 1 || all[1].version != 2 {
		t.Fatalf("unexpected migrations: %v %v", all, err)
	}
	for _, src := range []fstest.MapFS{
		{},
		{"0002_gap.sql": {Data: []byte("SELECT 1;")}},
		{"bad.sql": {Data: []byte("SELECT 1;")}},
		{"0001_empty.sql": {Data: []byte(" ")}},
		{"0001_a.sql": {Data: []byte("SELECT 1;")}, "0001_b.sql": {Data: []byte("SELECT 2;")}},
	} {
		if _, err := load(src); err == nil {
			t.Fatalf("accepted invalid migrations: %v", src)
		}
	}
}

func TestScript(t *testing.T) {
	all, err := load(source)
	if err != nil {
		t.Fatal(err)
	}
	got := script(all)
	for _, want := range []string{"BEGIN ISOLATION LEVEL READ COMMITTED", "pg_advisory_xact_lock(1179406167, 1)", "flowcore.schema_migrations", "\\if :pending", "\\endif", "COMMIT;"} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %q", want)
		}
	}
	if strings.Index(got, "pg_advisory_xact_lock") > strings.Index(got, "CREATE SCHEMA") {
		t.Fatal("lock must precede schema bootstrap")
	}
}

func TestValidate(t *testing.T) {
	v := map[string]string{"PGHOST": "127.0.0.1", "PGPORT": "5432", "PGDATABASE": "flowcore", "PGUSER": "flowcore"}
	get := func(k string) string { return v[k] }
	if err := validate(get); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ key, value string }{
		{"PGHOST", ""}, {"PGPORT", "0"}, {"PGPORT", "bad"}, {"PGPORT", "65536"},
		{"PGUSER", ""}, {"PGDATABASE", "postgresql://user:secret@host/db"},
	} {
		old := v[tc.key]
		v[tc.key] = tc.value
		err := validate(get)
		v[tc.key] = old
		if err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatalf("invalid configuration handling: %v", err)
		}
	}
}

func TestExpected(t *testing.T) {
	got, err := Expected()
	if err != nil {
		t.Fatal(err)
	}
	if len(got) == 0 {
		t.Fatal("expected at least one migration")
	}
	if got[0].Version != 1 || got[0].Name != "0001_execution.sql" || len(got[0].Checksum) != 64 {
		t.Fatalf("unexpected first migration metadata: %+v", got[0])
	}
}
