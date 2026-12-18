package postgres_test

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/YakirOren/turbine"
	"github.com/jackc/pgx/v5"

	"github.com/turbine-adapter/turbinedb"
	"github.com/turbine-adapter/turbinedb/providers/postgres"
)

func shutdown(db *postgres.DB) { db.Shutdown(context.Background(), time.Second) }

// appRole creates a role with only the documented grants (no CREATE on the
// database or the schema) and returns a DSN for it. The schema must exist.
// It skips the test when the connecting user cannot create roles.
func appRole(t *testing.T, schema string) string {
	t.Helper()
	ctx := context.Background()
	conn := adminConn(t)
	var can bool
	if err := conn.QueryRow(ctx, `SELECT rolcreaterole OR rolsuper FROM pg_roles WHERE rolname = current_user`).Scan(&can); err != nil {
		t.Fatal(err)
	}
	if !can {
		t.Skip("connecting user cannot create roles")
	}
	role := "app_" + schema
	pass := "pw_" + schema
	q := pgx.Identifier{schema}.Sanitize()
	r := pgx.Identifier{role}.Sanitize()
	for _, stmt := range []string{
		"CREATE ROLE " + r + " LOGIN PASSWORD '" + pass + "' NOSUPERUSER NOCREATEDB NOCREATEROLE",
		"GRANT USAGE ON SCHEMA " + q + " TO " + r,
		"GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA " + q + " TO " + r,
	} {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			t.Fatalf("%s: %v", stmt, err)
		}
	}
	t.Cleanup(func() {
		c, err := pgx.Connect(ctx, testDSN)
		if err != nil {
			t.Errorf("role cleanup: %v", err)
			return
		}
		defer c.Close(ctx)
		_, _ = c.Exec(ctx, "DROP OWNED BY "+r)
		if _, err := c.Exec(ctx, "DROP ROLE IF EXISTS "+r); err != nil {
			t.Errorf("drop role: %v", err)
		}
	})
	u, err := url.Parse(testDSN)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword(role, pass)
	return u.String()
}

// schemaObjects counts what exists in the schema plus all namespaces, to
// detect any object created behind our back.
func schemaObjects(t *testing.T, schema string) [3]int {
	t.Helper()
	conn := adminConn(t)
	var out [3]int
	err := conn.QueryRow(context.Background(), `SELECT
		(SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = $1),
		(SELECT count(*) FROM pg_namespace),
		(SELECT count(*) FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE n.nspname = $1)`, schema).Scan(&out[0], &out[1], &out[2])
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func schemaExists(t *testing.T, schema string) bool {
	t.Helper()
	var ok bool
	if err := adminConn(t).QueryRow(context.Background(), `SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)`, schema).Scan(&ok); err != nil {
		t.Fatal(err)
	}
	return ok
}

func TestVerifyWithRestrictedRole(t *testing.T) {
	ctx := context.Background()
	schema := randomSchema()
	t.Cleanup(func() { dropSchema(t, schema) })
	shutdown(openSchema(t, schema, nil)) // apply
	dsn := appRole(t, schema)
	before := schemaObjects(t, schema)

	// An advisory lock held on the migration key must not matter: verify takes none.
	lockConn := adminConn(t)
	if _, err := lockConn.Exec(ctx, "SELECT pg_advisory_lock(hashtextextended($1, 0))", schema+":turbine:migrate"); err != nil {
		t.Fatal(err)
	}

	openCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	db, err := postgres.Open(openCtx, postgres.Config{DSN: dsn, Schema: schema, Migrations: postgres.MigrationsVerify})
	if err != nil {
		t.Fatalf("verify with restricted role: %v", err)
	}
	defer shutdown(db)

	// DML through the sysdb proves the grants list is enough; notifications.seq
	// is GENERATED ALWAYS AS IDENTITY and needs no sequence grant.
	if _, err := db.InsertStatus(ctx, turbine.InsertStatusInput{Status: status("wf-verify", "", turbine.StatusPending)}); err != nil {
		t.Fatalf("InsertStatus: %v", err)
	}
	msg := "hello"
	if err := db.Send(ctx, turbine.SendInput{DestinationUUID: "wf-verify", Topic: "t", Message: &msg}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	got, err := db.Recv(ctx, turbine.RecvInput{WorkflowUUID: "wf-verify", Topic: "t", Timeout: 5 * time.Second})
	if err != nil || got == nil || *got != msg {
		t.Fatalf("Recv = %v, %v", got, err)
	}

	if after := schemaObjects(t, schema); after != before {
		t.Fatalf("verify created objects: before %v after %v", before, after)
	}
}

// Hypothesis: apply on an up-to-date schema still fails for a role without
// CREATE on the database, because CREATE SCHEMA IF NOT EXISTS checks the
// privilege before it checks existence.
func TestApplyWithRestrictedRoleFails(t *testing.T) {
	schema := randomSchema()
	t.Cleanup(func() { dropSchema(t, schema) })
	shutdown(openSchema(t, schema, nil))
	dsn := appRole(t, schema)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	db, err := postgres.Open(ctx, postgres.Config{DSN: dsn, Schema: schema})
	if err == nil {
		shutdown(db)
		t.Fatal("apply succeeded for a role without CREATE; the hypothesis is false")
	}
	if !strings.Contains(err.Error(), "permission denied") {
		t.Fatalf("unexpected error: %v", err)
	}
	t.Logf("observed: %v", err)
}

func TestVerifyWithoutSchema(t *testing.T) {
	schema := randomSchema()
	t.Cleanup(func() { dropSchema(t, schema) })
	_, err := postgres.Open(context.Background(), postgres.Config{DSN: testDSN, Schema: schema, Migrations: postgres.MigrationsVerify})
	if !errors.Is(err, postgres.ErrSchemaNotMigrated) {
		t.Fatalf("err = %v, want ErrSchemaNotMigrated", err)
	}
	if !strings.Contains(err.Error(), schema) || !strings.Contains(err.Error(), "migrations=apply") {
		t.Fatalf("message should name the schema and the remedies: %v", err)
	}
	if schemaExists(t, schema) {
		t.Fatal("verify created the schema")
	}
}

func TestVerifyMissingVersion(t *testing.T) {
	schema := randomSchema()
	t.Cleanup(func() { dropSchema(t, schema) })
	shutdown(openSchema(t, schema, nil))
	if _, err := adminConn(t).Exec(context.Background(), `DELETE FROM "`+schema+`".schema_migrations WHERE version = 1`); err != nil {
		t.Fatal(err)
	}
	_, err := postgres.Open(context.Background(), postgres.Config{DSN: testDSN, Schema: schema, Migrations: postgres.MigrationsVerify})
	if !errors.Is(err, postgres.ErrSchemaOutdated) {
		t.Fatalf("err = %v, want ErrSchemaOutdated", err)
	}
	if !strings.Contains(err.Error(), "0001_init") {
		t.Fatalf("message should list 0001_init: %v", err)
	}
}

func TestVerifyIgnoresUnknownVersion(t *testing.T) {
	schema := randomSchema()
	t.Cleanup(func() { dropSchema(t, schema) })
	shutdown(openSchema(t, schema, nil))
	if _, err := adminConn(t).Exec(context.Background(), `INSERT INTO "`+schema+`".schema_migrations (version, name) VALUES (9999, 'future')`); err != nil {
		t.Fatal(err)
	}
	db := openSchema(t, schema, func(c *postgres.Config) { c.Migrations = postgres.MigrationsVerify })
	shutdown(db)
}

func TestMigrationsConfig(t *testing.T) {
	_, err := postgres.Open(context.Background(), postgres.Config{DSN: testDSN, Migrations: "x"})
	if !errors.Is(err, postgres.ErrInvalidConfig) {
		t.Fatalf("Migrations x: err = %v, want ErrInvalidConfig", err)
	}

	// Options string: migrations=verify must reach Config.Migrations. On an
	// empty schema only verify mode fails (and creates nothing).
	schema := randomSchema()
	t.Cleanup(func() { dropSchema(t, schema) })
	_, err = postgres.FromSettings(context.Background(), turbinedb.Settings{
		DSN:     testDSN,
		Options: map[string]string{"schema": schema, "migrations": "verify"},
	})
	if !errors.Is(err, postgres.ErrSchemaNotMigrated) {
		t.Fatalf("migrations=verify: err = %v, want ErrSchemaNotMigrated", err)
	}
	_, err = postgres.FromSettings(context.Background(), turbinedb.Settings{
		DSN:     testDSN,
		Options: map[string]string{"schema": schema, "migrations": "bogus"},
	})
	if !errors.Is(err, postgres.ErrInvalidConfig) {
		t.Fatalf("migrations=bogus: err = %v, want ErrInvalidConfig", err)
	}
}

type indexRow struct{ table, name, def string }

func schemaShape(t *testing.T, schema string) (cols []string, idx []string) {
	t.Helper()
	conn := adminConn(t)
	ctx := context.Background()
	rows, err := conn.Query(ctx, `SELECT table_name || '.' || column_name || ' ' || data_type || ' ' || is_nullable || ' ' || coalesce(column_default, '') || ' ' || is_identity
		FROM information_schema.columns WHERE table_schema = $1 AND table_name <> 'schema_migrations' ORDER BY table_name, ordinal_position`, schema)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		cols = append(cols, s)
	}
	rows.Close()
	rows, err = conn.Query(ctx, `SELECT replace(indexdef, $1, '<s>') FROM pg_indexes WHERE schemaname = $1 AND tablename <> 'schema_migrations' ORDER BY indexname`, schema)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		idx = append(idx, s)
	}
	rows.Close()
	return cols, idx
}

func TestMigrationScript(t *testing.T) {
	ctx := context.Background()
	if _, err := postgres.MigrationScript("bad-name"); !errors.Is(err, postgres.ErrInvalidConfig) {
		t.Fatalf("invalid schema: err = %v", err)
	}
	scriptSchema, applySchema := randomSchema(), randomSchema()
	t.Cleanup(func() { dropSchema(t, scriptSchema); dropSchema(t, applySchema) })

	script, err := postgres.MigrationScript(scriptSchema)
	if err != nil {
		t.Fatal(err)
	}
	conn := adminConn(t)
	run := func() {
		t.Helper()
		// Simple protocol, as psql would send the file.
		if _, err := conn.PgConn().Exec(ctx, script).ReadAll(); err != nil {
			t.Fatalf("run script: %v", err)
		}
	}
	count := func() (n int) {
		t.Helper()
		if err := conn.QueryRow(ctx, `SELECT count(*) FROM "`+scriptSchema+`".schema_migrations`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	run()
	first := count()
	if first == 0 {
		t.Fatal("script recorded no migration")
	}
	shutdown(openSchema(t, scriptSchema, func(c *postgres.Config) { c.Migrations = postgres.MigrationsVerify }))

	run() // again
	if n := count(); n != first {
		t.Fatalf("second run: schema_migrations rows %d, want %d", n, first)
	}

	shutdown(openSchema(t, applySchema, nil))
	c1, i1 := schemaShape(t, scriptSchema)
	c2, i2 := schemaShape(t, applySchema)
	if strings.Join(c1, "\n") != strings.Join(c2, "\n") {
		t.Fatalf("columns differ:\nscript: %v\napply:  %v", c1, c2)
	}
	if len(i1) == 0 || strings.Join(i1, "\n") != strings.Join(i2, "\n") {
		t.Fatalf("indexes differ:\nscript: %v\napply:  %v", i1, i2)
	}
}
