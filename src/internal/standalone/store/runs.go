package store

import (
	"context"
	"database/sql"
	"time"

	api "renovate-operator/api/v1alpha1"
	crdmanager "renovate-operator/internal/crdManager"
	"renovate-operator/internal/types"
)

// RunKind distinguishes a repository run from a discovery run.
type RunKind string

const (
	RunKindExecutor  RunKind = "executor"
	RunKindDiscovery RunKind = "discovery"
)

// RunStart describes a run that is about to begin.
type RunStart struct {
	RunID     string
	Namespace string
	Job       string
	Project   string // empty for discovery
	Kind      RunKind
	LogPath   string
}

// RecordRunStart persists a new run row stamped with this instance's ID.
func (s *Store) RecordRunStart(ctx context.Context, r RunStart) error {
	var project any
	if r.Project != "" {
		project = r.Project
	}
	var logPath any
	if r.LogPath != "" {
		logPath = r.LogPath
	}
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO run(run_id, namespace, job, project, kind, status, instance_id, started_at, log_path)
		VALUES(?,?,?,?,?,?,?,?,?)`,
		r.RunID, r.Namespace, r.Job, project, string(r.Kind), "running", s.instanceID, nowMillis(), logPath)
	return err
}

// RunFinish describes the outcome of a run.
type RunFinish struct {
	RunID    string
	Status   string // completed | failed | cancelled
	Reason   string
	ExitCode int
	LogBytes int64
}

// execer is the shared surface of *sql.DB and *sql.Tx used to finish a run row.
type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func recordRunFinish(ctx context.Context, e execer, r RunFinish) error {
	var reason any
	if r.Reason != "" {
		reason = r.Reason
	}
	_, err := e.ExecContext(ctx, `
		UPDATE run SET status=?, reason=?, exit_code=?, finished_at=?, log_bytes=?
		WHERE run_id=?`,
		r.Status, reason, r.ExitCode, nowMillis(), r.LogBytes, r.RunID)
	return err
}

// RecordRunFinish updates a run row with its terminal state.
func (s *Store) RecordRunFinish(ctx context.Context, r RunFinish) error {
	return recordRunFinish(ctx, s.db, r)
}

// RepoRunOutcome bundles a finished repository run's terminal run-row state with
// the project's terminal status transition, so FinalizeRepoRun can apply both
// in a single transaction.
type RepoRunOutcome struct {
	RunID     string
	Namespace string
	Job       string
	Project   string
	RunStatus string // completed | failed | cancelled (run row)
	Reason    string
	ExitCode  int
	LogBytes  int64
	Update    *types.RenovateStatusUpdate // project terminal transition
}

// recoverRunningProjects forces every project still marked Running at startup to
// Failed. A freshly started instance owns no child processes (a previous
// instance's were killed with their process group), so any Running project is
// stale — including one left behind by a crash between a run row being
// finalized and its project transition being applied. Paired with
// recoverStaleRuns, this guarantees a restart can never leave a project
// permanently Running.
func (s *Store) recoverRunningProjects(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx,
		`SELECT namespace, job, project FROM project WHERE status = ?`, string(api.JobStatusRunning))
	if err != nil {
		return err
	}
	type stuck struct{ ns, job, project string }
	var all []stuck
	for rows.Next() {
		var x stuck
		if err := rows.Scan(&x.ns, &x.job, &x.project); err != nil {
			_ = rows.Close()
			return err
		}
		all = append(all, x)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()

	d := "operator restart"
	for _, x := range all {
		if err := s.UpdateProjectStatus(ctx, x.project,
			crdmanager.RenovateJobIdentifier{Name: x.job, Namespace: x.ns},
			&types.RenovateStatusUpdate{Status: api.JobStatusFailed, Duration: &d}); err != nil {
			return err
		}
		// Clear any rerun request carried by the orphan so a repaired legacy
		// row cannot trigger a mysterious extra run later. (UpdateProjectStatus
		// preserves the flag; this recovery path is the one place that must not.)
		if _, err := s.db.ExecContext(ctx,
			`UPDATE project SET rerun_requested = 0 WHERE namespace=? AND job=? AND project=?`,
			x.ns, x.job, x.project); err != nil {
			return err
		}
	}
	if len(all) > 0 {
		s.logger.Info("restart recovery: forced stale Running projects to Failed", "count", len(all))
	}
	return nil
}

// recoverStaleRuns fails every run left marked running by a previous instance and
// transitions its project out of Running, so a container restart can never leave
// a project permanently stuck. A previous instance's child processes are never
// adopted — they were killed with their process group when that instance exited.
func (s *Store) recoverStaleRuns(ctx context.Context) error {
	rows, err := s.db.QueryContext(ctx, `
		SELECT run_id, namespace, job, project FROM run
		WHERE status='running' AND instance_id <> ?`, s.instanceID)
	if err != nil {
		return err
	}
	type stale struct {
		runID, namespace, job string
		project               sql.NullString
	}
	var stales []stale
	for rows.Next() {
		var st stale
		if err := rows.Scan(&st.runID, &st.namespace, &st.job, &st.project); err != nil {
			_ = rows.Close()
			return err
		}
		stales = append(stales, st)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	_ = rows.Close()

	for _, st := range stales {
		if !st.project.Valid || st.project.String == "" {
			if err := s.RecordRunFinish(ctx, RunFinish{
				RunID:  st.runID,
				Status: string(api.JobStatusFailed),
				Reason: "operator_restart",
			}); err != nil {
				return err
			}
			continue
		}
		// Finalize the run row and drive its project out of Running in one
		// transaction, so recovery itself cannot open a crash gap.
		d := "operator restart"
		if _, err := s.FinalizeRepoRun(ctx, RepoRunOutcome{
			RunID:     st.runID,
			Namespace: st.namespace,
			Job:       st.job,
			Project:   st.project.String,
			RunStatus: string(api.JobStatusFailed),
			Reason:    "operator_restart",
			Update:    &types.RenovateStatusUpdate{Status: api.JobStatusFailed, Duration: &d},
		}); err != nil {
			return err
		}
	}
	if len(stales) > 0 {
		s.logger.Info("restart recovery: failed stale running runs from a previous instance", "count", len(stales))
	}
	return nil
}

// FormatDuration renders a run duration the way the Kubernetes backend does.
func FormatDuration(d time.Duration) string { return d.Round(time.Second).String() }
