package store

import (
	"context"
	"database/sql"
	"fmt"
)

// migrations is an ordered list; index+1 is the resulting schema_version.
var migrations = []string{
	// v1: initial schema.
	`
CREATE TABLE meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE project (
  job                     TEXT NOT NULL,
  namespace               TEXT NOT NULL,
  project                 TEXT NOT NULL,
  status                  TEXT NOT NULL,
  priority                INTEGER NOT NULL DEFAULT 0,
  last_transition         INTEGER NOT NULL,
  duration                TEXT,
  renovate_result_status  TEXT,
  pr_activity             TEXT,
  log_issues              TEXT,
  execution_options       TEXT,
  rerun_requested         INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (namespace, job, project)
);

CREATE INDEX project_by_status ON project(status, priority DESC, last_transition);

CREATE TABLE run (
  run_id      TEXT PRIMARY KEY,
  namespace   TEXT NOT NULL,
  job         TEXT NOT NULL,
  project     TEXT,
  kind        TEXT NOT NULL,
  status      TEXT NOT NULL,
  reason      TEXT,
  exit_code   INTEGER,
  instance_id TEXT NOT NULL,
  started_at  INTEGER NOT NULL,
  finished_at INTEGER,
  log_path    TEXT,
  log_bytes   INTEGER
);

CREATE INDEX run_active ON run(status) WHERE status='running';
CREATE INDEX run_recent ON run(namespace, job, project, started_at DESC);
`,
}

func migrate(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (version INTEGER PRIMARY KEY)`); err != nil {
		return err
	}

	var current int
	if err := db.QueryRowContext(ctx, `SELECT COALESCE(MAX(version),0) FROM schema_migrations`).Scan(&current); err != nil {
		return err
	}
	if current > len(migrations) {
		return fmt.Errorf("database schema version %d is newer than this binary supports (%d)", current, len(migrations))
	}

	for v := current; v < len(migrations); v++ {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, migrations[v]); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("applying migration %d: %w", v+1, err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO schema_migrations(version) VALUES(?)`, v+1); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("recording migration %d: %w", v+1, err)
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	return nil
}
