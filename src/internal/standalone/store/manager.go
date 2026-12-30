package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"

	api "renovate-operator/api/v1alpha1"
	"renovate-operator/gitProviderClients"
	crdmanager "renovate-operator/internal/crdManager"
	"renovate-operator/internal/types"
	"renovate-operator/metricStore"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// compile-time check.
var _ crdmanager.RenovateJobManager = (*Store)(nil)

// ErrNotImplemented is returned by operations deferred past the first standalone slice.
var ErrNotImplemented = errors.New("not implemented in the standalone runtime")

func (s *Store) projectsForJob(ctx context.Context, namespace, job string) ([]crdmanager.RenovateProjectStatus, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT `+projectColumns+` FROM project WHERE namespace=? AND job=? ORDER BY project`, namespace, job)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []crdmanager.RenovateProjectStatus
	for rows.Next() {
		r, err := scanProjectRow(rows)
		if err != nil {
			return nil, err
		}
		ps := r.toProjectStatus()
		ps.Namespace = namespace
		out = append(out, ps)
	}
	return out, rows.Err()
}

// hydratedJob returns a copy of the configured job model with its live
// Accepted-condition set attached. Per-project runtime state lives in separate
// rows (mirroring upstream's RenovateProject split) and is fetched via
// GetProjectsForRenovateJob, not embedded here.
func (s *Store) hydratedJob(_ context.Context, rec *jobRecord) (*api.RenovateJob, error) {
	cp := &api.RenovateJob{}
	rec.job.DeepCopyInto(cp)
	cp.Status.Conditions = append([]metav1.Condition(nil), rec.conditions...)
	return cp, nil
}

func (s *Store) ListRenovateJobs(_ context.Context) ([]crdmanager.RenovateJobIdentifier, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]crdmanager.RenovateJobIdentifier, 0, len(s.order))
	for _, key := range s.order {
		rec := s.jobs[key]
		out = append(out, crdmanager.RenovateJobIdentifier{Name: rec.job.Name, Namespace: rec.job.Namespace})
	}
	return out, nil
}

func (s *Store) ListRenovateJobsFull(ctx context.Context) ([]api.RenovateJob, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]api.RenovateJob, 0, len(s.order))
	for _, key := range s.order {
		j, err := s.hydratedJob(ctx, s.jobs[key])
		if err != nil {
			return nil, err
		}
		out = append(out, *j)
	}
	return out, nil
}

// ListEffectiveRenovateJobsFull returns the same list as ListRenovateJobsFull;
// standalone has no RenovateJobTemplate CRDs to merge.
func (s *Store) ListEffectiveRenovateJobsFull(ctx context.Context) ([]api.RenovateJob, error) {
	return s.ListRenovateJobsFull(ctx)
}

func (s *Store) GetRenovateJob(ctx context.Context, name, namespace string) (*api.RenovateJob, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.jobByID(name, namespace)
	if !ok {
		return nil, errJobNotFound
	}
	return s.hydratedJob(ctx, rec)
}

// GetRawRenovateJob returns the same job as GetRenovateJob; standalone has no
// RenovateJobTemplate CRDs to merge.
func (s *Store) GetRawRenovateJob(ctx context.Context, name, namespace string) (*api.RenovateJob, error) {
	return s.GetRenovateJob(ctx, name, namespace)
}

// ResolveEffective returns a deep copy of job unchanged; standalone has no
// RenovateJobTemplate CRDs to merge.
func (s *Store) ResolveEffective(_ context.Context, job *api.RenovateJob) (*api.RenovateJob, error) {
	if job == nil {
		return nil, nil
	}
	return job.DeepCopy(), nil
}

func (s *Store) GetProjectsForRenovateJob(ctx context.Context, job crdmanager.RenovateJobIdentifier) ([]crdmanager.RenovateProjectStatus, error) {
	return s.projectsForJob(ctx, job.Namespace, job.Name)
}

func (s *Store) GetProjectsByStatus(ctx context.Context, job crdmanager.RenovateJobIdentifier, status api.RenovateProjectStatus) ([]crdmanager.RenovateProjectStatus, error) {
	projects, err := s.projectsForJob(ctx, job.Namespace, job.Name)
	if err != nil {
		return nil, err
	}
	out := make([]crdmanager.RenovateProjectStatus, 0)
	for _, p := range projects {
		if p.Status == status {
			out = append(out, p)
		}
	}
	return out, nil
}

func (s *Store) UpdateProjectStatus(ctx context.Context, project string, job crdmanager.RenovateJobIdentifier, status *types.RenovateStatusUpdate) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	return s.inTx(ctx, func(tx *sql.Tx) error {
		row, err := s.loadProjectRow(ctx, tx, job.Namespace, job.Name, project)
		if errors.Is(err, sql.ErrNoRows) {
			return crdmanager.ErrProjectNotFound
		}
		if err != nil {
			return err
		}
		return applyStatusUpdate(ctx, tx, job.Namespace, job.Name, row, status)
	})
}

func (s *Store) UpdateProjectStatusBatched(ctx context.Context, fn func(p crdmanager.RenovateProjectStatus) bool, job crdmanager.RenovateJobIdentifier, status *types.RenovateStatusUpdate) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	return s.inTx(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `SELECT `+projectColumns+` FROM project WHERE namespace=? AND job=?`, job.Namespace, job.Name)
		if err != nil {
			return err
		}
		var matched []projectRow
		for rows.Next() {
			r, err := scanProjectRow(rows)
			if err != nil {
				_ = rows.Close()
				return err
			}
			ps := r.toProjectStatus()
			// Match the Kubernetes implementation, which passes the project's
			// namespace to the predicate.
			ps.Namespace = job.Namespace
			if fn(ps) {
				matched = append(matched, r)
			}
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		_ = rows.Close()

		for _, r := range matched {
			if err := applyStatusUpdate(ctx, tx, job.Namespace, job.Name, r, status); err != nil {
				return err
			}
		}
		return nil
	})
}

// ApplyRunResult applies a finished run's terminal status and schedules exactly
// one follow-up run when a trigger arrived while it was running. Returns true if
// the project was re-scheduled.
func (s *Store) ApplyRunResult(ctx context.Context, project string, job crdmanager.RenovateJobIdentifier, status *types.RenovateStatusUpdate) (bool, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	var rescheduled bool
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		row, err := s.loadProjectRow(ctx, tx, job.Namespace, job.Name, project)
		if errors.Is(err, sql.ErrNoRows) {
			return crdmanager.ErrProjectNotFound
		}
		if err != nil {
			return err
		}
		rescheduled, err = applyRunResult(ctx, tx, job.Namespace, job.Name, row, status)
		return err
	})
	return rescheduled, err
}

// FinalizeRepoRun atomically records a repository run's terminal run-row state
// and applies the project's terminal status transition — consuming any pending
// rerun request and scheduling exactly one follow-up run when required — inside
// a single transaction. A crash can therefore never leave the run terminal
// while the project stays Running. Returns true if a follow-up was scheduled.
func (s *Store) FinalizeRepoRun(ctx context.Context, o RepoRunOutcome) (bool, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	var rescheduled bool
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		if err := recordRunFinish(ctx, tx, RunFinish{
			RunID:    o.RunID,
			Status:   o.RunStatus,
			Reason:   o.Reason,
			ExitCode: o.ExitCode,
			LogBytes: o.LogBytes,
		}); err != nil {
			return err
		}
		row, err := s.loadProjectRow(ctx, tx, o.Namespace, o.Job, o.Project)
		if errors.Is(err, sql.ErrNoRows) {
			// Project was reconciled away while the run was in flight; the run
			// row is still finalized, which is all that is left to do.
			return nil
		}
		if err != nil {
			return err
		}
		rescheduled, err = applyRunResult(ctx, tx, o.Namespace, o.Job, row, o.Update)
		return err
	})
	return rescheduled, err
}

func (s *Store) ReconcileProjects(ctx context.Context, renovateJob *api.RenovateJob, projects []string) ([]string, error) {
	filtered := projects
	skipForks := renovateJob.Spec.SkipForks != nil && *renovateJob.Spec.SkipForks
	skipPending := renovateJob.Spec.SkipPendingDeletion != nil && *renovateJob.Spec.SkipPendingDeletion
	if (skipForks || skipPending) && s.providers != nil {
		client, err := s.providers.NewClient(ctx, renovateJob)
		if err != nil {
			s.logger.Error(err, "failed to create git provider client for project filtering")
		} else {
			newProjects, stats, err := gitProviderClients.FilterProjects(ctx, client, s.logger, projects, skipForks, skipPending)
			if err != nil {
				s.logger.Error(err, "failed to filter discovered repositories")
			} else {
				filtered = newProjects
				metricStore.AddRepositoriesFiltered(ctx, renovateJob.Namespace, renovateJob.Name, "fork", stats.ForksRemoved)
				metricStore.AddRepositoriesFiltered(ctx, renovateJob.Namespace, renovateJob.Name, "pending_deletion", stats.PendingRemoved)
			}
		}
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	var removed []string
	err := s.inTx(ctx, func(tx *sql.Tx) error {
		existing, err := tx.QueryContext(ctx, `SELECT project FROM project WHERE namespace=? AND job=?`, renovateJob.Namespace, renovateJob.Name)
		if err != nil {
			return err
		}
		current := map[string]struct{}{}
		for existing.Next() {
			var p string
			if err := existing.Scan(&p); err != nil {
				_ = existing.Close()
				return err
			}
			current[p] = struct{}{}
		}
		if err := existing.Err(); err != nil {
			_ = existing.Close()
			return err
		}
		_ = existing.Close()

		want := make(map[string]struct{}, len(filtered))
		for _, p := range filtered {
			want[p] = struct{}{}
		}

		removed = removed[:0]
		for p := range current {
			if _, ok := want[p]; !ok {
				removed = append(removed, p)
				if _, err := tx.ExecContext(ctx, `DELETE FROM project WHERE namespace=? AND job=? AND project=?`, renovateJob.Namespace, renovateJob.Name, p); err != nil {
					return err
				}
				metricStore.DeleteProjectMetrics(renovateJob.Namespace, renovateJob.Name, p)
			}
		}
		sort.Strings(removed)

		for _, p := range filtered {
			if _, ok := current[p]; ok {
				continue
			}
			if _, err := tx.ExecContext(ctx, `INSERT INTO project(namespace, job, project, status, priority, last_transition) VALUES(?,?,?,?,0,?)`,
				renovateJob.Namespace, renovateJob.Name, p, string(api.JobStatusScheduled), nowMillis()); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		if rerr := s.reloadKnownProjects(ctx); rerr != nil {
			s.logger.Error(rerr, "failed to refresh managed-project set after reconcile")
		}
	}
	return removed, err
}

func (s *Store) SyncWebhooks(_ context.Context, job crdmanager.RenovateJobIdentifier, _ []string) error {
	return s.webhookSyncGuard(job)
}

func (s *Store) RefreshWebhookAuth(_ context.Context, _ *api.RenovateJob) error {
	return nil
}

func (s *Store) CleanupWebhooks(_ context.Context, job crdmanager.RenovateJobIdentifier) error {
	return s.webhookSyncGuard(job)
}

// webhookSyncGuard is a clean no-op while per-repository webhook sync is
// disabled (the recommended system-webhook deployment), and a clear error when
// it is explicitly requested but not yet implemented in this slice.
func (s *Store) webhookSyncGuard(job crdmanager.RenovateJobIdentifier) error {
	s.mu.RLock()
	rec, ok := s.jobByID(job.Name, job.Namespace)
	s.mu.RUnlock()
	if !ok {
		return errJobNotFound
	}
	wh := rec.job.Spec.Webhook
	if wh != nil && wh.Sync != nil && wh.Sync.Enabled {
		return fmt.Errorf("per-repository webhook sync is not implemented in this standalone slice: %w", ErrNotImplemented)
	}
	return nil
}

func (s *Store) StreamLogsForProject(ctx context.Context, job crdmanager.RenovateJobIdentifier, project string) (io.ReadCloser, error) {
	var logPath sql.NullString
	err := s.db.QueryRowContext(ctx, `
		SELECT log_path FROM run
		WHERE namespace=? AND job=? AND project=? AND log_path IS NOT NULL
		ORDER BY started_at DESC LIMIT 1`, job.Namespace, job.Name, project).Scan(&logPath)
	if errors.Is(err, sql.ErrNoRows) || !logPath.Valid || logPath.String == "" {
		return nil, fmt.Errorf("logs not available for project %s", project)
	}
	if err != nil {
		return nil, err
	}
	f, err := os.Open(logPath.String)
	if err != nil {
		return nil, fmt.Errorf("opening run log %s: %w", logPath.String, err)
	}
	return f, nil
}

func (s *Store) SetAcceptedCondition(_ context.Context, job crdmanager.RenovateJobIdentifier, accepted bool, reason, message string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.jobByID(job.Name, job.Namespace)
	if !ok {
		return false, errJobNotFound
	}
	status := metav1.ConditionTrue
	if !accepted {
		status = metav1.ConditionFalse
	}
	changed := meta.SetStatusCondition(&rec.conditions, metav1.Condition{
		Type:    api.ConditionAccepted,
		Status:  status,
		Reason:  reason,
		Message: message,
	})
	return changed, nil
}

func (s *Store) SetSuspend(_ context.Context, job crdmanager.RenovateJobIdentifier, suspend bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.jobByID(job.Name, job.Namespace)
	if !ok {
		return errJobNotFound
	}
	rec.job.Spec.Suspend = &suspend
	metricStore.SetRenovateJobSuspended(job.Namespace, job.Name, suspend)
	return nil
}

func (s *Store) CancelProjectJob(_ context.Context, _ string, _ crdmanager.RenovateJobIdentifier) error {
	return fmt.Errorf("cancelling a running project is not available in this standalone slice: %w", ErrNotImplemented)
}

func (s *Store) inTx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}
