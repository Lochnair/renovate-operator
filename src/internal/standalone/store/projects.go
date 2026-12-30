package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	api "renovate-operator/api/v1alpha1"
	crdmanager "renovate-operator/internal/crdManager"
	"renovate-operator/internal/types"
	"renovate-operator/internal/utils"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type projectRow struct {
	name           string
	status         string
	priority       int64
	lastTransition int64
	duration       sql.NullString
	resultStatus   sql.NullString
	prActivity     sql.NullString
	logIssues      sql.NullString
	execOptions    sql.NullString
	rerunRequested bool
}

const projectColumns = `project, status, priority, last_transition, duration, renovate_result_status, pr_activity, log_issues, execution_options, rerun_requested`

func scanProjectRow(s interface{ Scan(...any) error }) (projectRow, error) {
	var r projectRow
	err := s.Scan(&r.name, &r.status, &r.priority, &r.lastTransition, &r.duration,
		&r.resultStatus, &r.prActivity, &r.logIssues, &r.execOptions, &r.rerunRequested)
	return r, err
}

func (r projectRow) toProjectStatus() crdmanager.RenovateProjectStatus {
	ps := crdmanager.RenovateProjectStatus{
		Name: r.name,
		RenovateProjectState: api.RenovateProjectState{
			Status:         api.RenovateProjectStatus(r.status),
			Priority:       int32(r.priority),
			LastTransition: metav1.NewTime(time.UnixMilli(r.lastTransition)),
		},
	}
	if r.duration.Valid {
		d := r.duration.String
		ps.Duration = &d
	}
	if r.resultStatus.Valid {
		v := r.resultStatus.String
		ps.RenovateResultStatus = &v
	}
	if r.prActivity.Valid && r.prActivity.String != "" {
		var v api.PRActivity
		if err := json.Unmarshal([]byte(r.prActivity.String), &v); err == nil {
			ps.PRActivity = &v
		}
	}
	if r.logIssues.Valid && r.logIssues.String != "" {
		var v api.LogIssues
		if err := json.Unmarshal([]byte(r.logIssues.String), &v); err == nil {
			ps.LogIssues = &v
		}
	}
	if r.execOptions.Valid && r.execOptions.String != "" {
		var v api.RenovateExecutionOptions
		if err := json.Unmarshal([]byte(r.execOptions.String), &v); err == nil {
			ps.ExecutionOptions = &v
		}
	}
	return ps
}

func nullJSON(v any) sql.NullString {
	if v == nil {
		return sql.NullString{}
	}
	b, err := json.Marshal(v)
	if err != nil {
		return sql.NullString{}
	}
	return sql.NullString{String: string(b), Valid: true}
}

func nullStr(p *string) sql.NullString {
	if p == nil {
		return sql.NullString{}
	}
	return sql.NullString{String: *p, Valid: true}
}

// writeProjectStatus persists ps for (namespace, job), preserving rerun unless
// overridden.
func writeProjectStatus(ctx context.Context, tx *sql.Tx, namespace, job string, ps crdmanager.RenovateProjectStatus, rerun bool) error {
	var pr, li, eo any
	if ps.PRActivity != nil {
		pr = ps.PRActivity
	}
	if ps.LogIssues != nil {
		li = ps.LogIssues
	}
	if ps.ExecutionOptions != nil {
		eo = ps.ExecutionOptions
	}
	_, err := tx.ExecContext(ctx, `
		UPDATE project SET
			status = ?, priority = ?, last_transition = ?, duration = ?,
			renovate_result_status = ?, pr_activity = ?, log_issues = ?,
			execution_options = ?, rerun_requested = ?
		WHERE namespace = ? AND job = ? AND project = ?`,
		string(ps.Status), int64(ps.Priority), ps.LastTransition.UnixMilli(), nullStr(ps.Duration),
		nullStr(ps.RenovateResultStatus), nullJSON(pr), nullJSON(li),
		nullJSON(eo), boolToInt(rerun),
		namespace, job, ps.Name)
	return err
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// applyStatusUpdate runs one project transition through the shared state machine
// inside tx. When an external caller tries to schedule a project that is still
// running, the transition is refused by GetUpdateStatusForProject and the
// rerun_requested flag is set so the dispatch loop schedules exactly one
// follow-up run on completion.
func applyStatusUpdate(ctx context.Context, tx *sql.Tx, namespace, job string, row projectRow, upd *types.RenovateStatusUpdate) error {
	after := row.toProjectStatus()
	wasRunning := after.Status == api.JobStatusRunning
	utils.GetUpdateStatusForProject(&after.RenovateProjectState, upd)

	rerun := row.rerunRequested
	if upd.Status == api.JobStatusScheduled && wasRunning && after.Status == api.JobStatusRunning {
		rerun = true
	}
	return writeProjectStatus(ctx, tx, namespace, job, after, rerun)
}

// applyRunResult applies a terminal transition for a finished run and, if a
// follow-up was requested while it ran, atomically clears the flag and
// re-schedules the project once at webhook priority.
func applyRunResult(ctx context.Context, tx *sql.Tx, namespace, job string, row projectRow, upd *types.RenovateStatusUpdate) (rescheduled bool, err error) {
	after := row.toProjectStatus()
	wasRunning := after.Status == api.JobStatusRunning
	utils.GetUpdateStatusForProject(&after.RenovateProjectState, upd)

	// Upstream's finishRun transitions Running -> Scheduled directly when a
	// priority > 0 trigger arrived mid-run. Clear rerun_requested and report
	// the reschedule.
	if wasRunning && after.Status == api.JobStatusScheduled {
		if err := writeProjectStatus(ctx, tx, namespace, job, after, false); err != nil {
			return false, err
		}
		return true, nil
	}

	terminal := after.Status == api.JobStatusCompleted || after.Status == api.JobStatusFailed || after.Status == api.JobStatusCancelled
	if row.rerunRequested && terminal {
		next := after
		utils.GetUpdateStatusForProject(&next.RenovateProjectState, &types.RenovateStatusUpdate{
			Status:   api.JobStatusScheduled,
			Priority: 1,
		})
		if err := writeProjectStatus(ctx, tx, namespace, job, next, false); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, writeProjectStatus(ctx, tx, namespace, job, after, row.rerunRequested)
}

func (s *Store) loadProjectRow(ctx context.Context, tx *sql.Tx, namespace, job, project string) (projectRow, error) {
	row := tx.QueryRowContext(ctx, `SELECT `+projectColumns+` FROM project WHERE namespace=? AND job=? AND project=?`,
		namespace, job, project)
	r, err := scanProjectRow(row)
	if err != nil {
		return projectRow{}, err
	}
	return r, nil
}
