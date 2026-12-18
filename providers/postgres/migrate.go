package postgres

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strconv"
	"strings"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

type migration struct {
	version int64
	name    string
	sql     string
}

func loadMigrations() ([]migration, error) {
	entries, err := fs.ReadDir(migrationFiles, "migrations")
	if err != nil {
		return nil, err
	}
	var out []migration
	for _, e := range entries {
		base := strings.TrimSuffix(e.Name(), ".sql")
		num, name, _ := strings.Cut(base, "_")
		v, err := strconv.ParseInt(num, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("migration %q: version prefix must be a number: %w", e.Name(), err)
		}
		body, err := migrationFiles.ReadFile("migrations/" + e.Name())
		if err != nil {
			return nil, err
		}
		out = append(out, migration{version: v, name: name, sql: string(body)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].version < out[j].version })
	return out, nil
}

// migrate applies the pending migrations. A session advisory lock serializes
// concurrent processes: the second one waits, then finds nothing to do.
func (d *DB) migrate(ctx context.Context) error {
	migs, err := loadMigrations()
	if err != nil {
		return fmt.Errorf("postgres: load migrations: %w", err)
	}

	conn, err := d.pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("postgres: acquire connection for migrations: %w", err)
	}
	defer conn.Release()

	lockKey := d.cfg.Schema + ":turbine:migrate"
	if _, err := conn.Exec(ctx, "SELECT pg_advisory_lock(hashtextextended($1, 0))", lockKey); err != nil {
		return fmt.Errorf("postgres: migration lock: %w", err)
	}
	defer func() {
		// Best effort: closing the session releases the lock anyway.
		if _, err := conn.Exec(context.WithoutCancel(ctx), "SELECT pg_advisory_unlock(hashtextextended($1, 0))", lockKey); err != nil {
			d.log.Warn("failed to release the migration lock", "error", err)
		}
	}()

	schema := quoteIdent(d.cfg.Schema)
	if _, err := conn.Exec(ctx, "CREATE SCHEMA IF NOT EXISTS "+schema); err != nil {
		return fmt.Errorf("postgres: create schema: %w", err)
	}
	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS `+schema+`.schema_migrations (
		version    BIGINT PRIMARY KEY,
		name       TEXT NOT NULL,
		applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
	)`); err != nil {
		return fmt.Errorf("postgres: create schema_migrations: %w", err)
	}

	applied := map[int64]bool{}
	rows, err := conn.Query(ctx, "SELECT version FROM "+schema+".schema_migrations")
	if err != nil {
		return fmt.Errorf("postgres: read schema_migrations: %w", err)
	}
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil {
			rows.Close()
			return err
		}
		applied[v] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	for _, m := range migs {
		if applied[m.version] {
			continue
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			return err
		}
		// Migrations use unqualified names; they land in the configured schema.
		if _, err := tx.Exec(ctx, "SELECT set_config('search_path', $1, true)", schema); err != nil {
			_ = tx.Rollback(ctx)
			return err
		}
		// The simple protocol allows several statements in one call.
		if _, err := tx.Conn().PgConn().Exec(ctx, m.sql).ReadAll(); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("postgres: migration %04d_%s: %w", m.version, m.name, err)
		}
		if _, err := tx.Exec(ctx, "INSERT INTO "+schema+".schema_migrations (version, name) VALUES ($1, $2)", m.version, m.name); err != nil {
			_ = tx.Rollback(ctx)
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		d.log.Info("applied migration", "version", m.version, "name", m.name)
	}
	return nil
}

var (
	// ErrSchemaNotMigrated is returned in verify mode when the schema has no
	// schema_migrations table.
	ErrSchemaNotMigrated = errors.New("postgres: schema has no schema_migrations table")
	// ErrSchemaOutdated is returned in verify mode when the schema lacks
	// migrations embedded in this build.
	ErrSchemaOutdated = errors.New("postgres: schema is missing migrations")
)

// verifyMigrations checks, read-only and without any lock, that every
// embedded migration is recorded in schema_migrations.
func (d *DB) verifyMigrations(ctx context.Context) error {
	migs, err := loadMigrations()
	if err != nil {
		return fmt.Errorf("postgres: load migrations: %w", err)
	}
	schema := quoteIdent(d.cfg.Schema)

	var reg *string
	if err := d.pool.QueryRow(ctx, "SELECT to_regclass($1)::text", schema+".schema_migrations").Scan(&reg); err != nil {
		return fmt.Errorf("postgres: verify migrations: %w", err)
	}
	if reg == nil {
		return fmt.Errorf("%w: schema %q has no schema_migrations table; publish the migrations (see MigrationScript) or use migrations=apply",
			ErrSchemaNotMigrated, d.cfg.Schema)
	}

	rows, err := d.pool.Query(ctx, "SELECT version FROM "+schema+".schema_migrations")
	if err != nil {
		return fmt.Errorf("postgres: read schema_migrations: %w", err)
	}
	applied := map[int64]bool{}
	for rows.Next() {
		var v int64
		if err := rows.Scan(&v); err != nil {
			rows.Close()
			return err
		}
		applied[v] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}

	var missing []string
	var maxVersion int64
	known := map[int64]bool{}
	for _, m := range migs {
		known[m.version] = true
		if !applied[m.version] {
			missing = append(missing, fmt.Sprintf("%04d_%s", m.version, m.name))
			continue
		}
		maxVersion = max(maxVersion, m.version)
	}
	if len(missing) > 0 {
		return fmt.Errorf("%w: schema %q is missing migrations: %s", ErrSchemaOutdated, d.cfg.Schema, strings.Join(missing, ", "))
	}
	for v := range applied {
		if !known[v] {
			d.log.Debug("schema has a migration unknown to this build", "version", v)
		}
	}
	d.log.Info("schema verified", "version", maxVersion)
	return nil
}

// MigrationScript returns the SQL that brings schema to the version embedded
// in this build: CREATE SCHEMA, schema_migrations, and each pending migration
// with its INSERT into schema_migrations. Every migration is guarded by
// "version not yet recorded", so the script can be run again. Run it with a
// role that may create objects, then grant the application role USAGE on the
// schema and SELECT, INSERT, UPDATE, DELETE on its tables.
func MigrationScript(schema string) (string, error) {
	if !schemaPattern.MatchString(schema) {
		return "", fmt.Errorf("%w: schema %q is not a valid identifier", ErrInvalidConfig, schema)
	}
	migs, err := loadMigrations()
	if err != nil {
		return "", fmt.Errorf("postgres: load migrations: %w", err)
	}
	q := quoteIdent(schema)
	var b strings.Builder
	fmt.Fprintf(&b, "-- Turbine PostgreSQL schema %s, generated by turbinedb/providers/postgres.\n", schema)
	b.WriteString("-- Safe to run more than once: each migration runs only if not yet recorded.\n\n")
	b.WriteString("BEGIN;\n\n")
	fmt.Fprintf(&b, "CREATE SCHEMA IF NOT EXISTS %s;\n\n", q)
	fmt.Fprintf(&b, `CREATE TABLE IF NOT EXISTS %s.schema_migrations (
    version    BIGINT PRIMARY KEY,
    name       TEXT NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

`, q)
	fmt.Fprintf(&b, "SET LOCAL search_path TO %s;\n\n", q)
	for _, m := range migs {
		tag := fmt.Sprintf("$turbine_%d$", m.version)
		if strings.Contains(m.sql, tag) {
			return "", fmt.Errorf("postgres: migration %04d_%s contains the dollar tag %s", m.version, m.name, tag)
		}
		fmt.Fprintf(&b, "-- %04d_%s\n", m.version, m.name)
		fmt.Fprintf(&b, "DO %s\nBEGIN\n  IF NOT EXISTS (SELECT 1 FROM %s.schema_migrations WHERE version = %d) THEN\n", tag, q, m.version)
		b.WriteString(strings.TrimSpace(m.sql))
		fmt.Fprintf(&b, "\n\n    INSERT INTO %s.schema_migrations (version, name) VALUES (%d, '%s');\n  END IF;\nEND\n%s;\n\n",
			q, m.version, strings.ReplaceAll(m.name, "'", "''"), tag)
	}
	b.WriteString("COMMIT;\n")
	return b.String(), nil
}
