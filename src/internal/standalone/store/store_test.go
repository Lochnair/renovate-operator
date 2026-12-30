package store

import (
	"context"
	"path/filepath"
	"testing"

	api "renovate-operator/api/v1alpha1"
	crdmanager "renovate-operator/internal/crdManager"
	standaloneconfig "renovate-operator/internal/standalone/config"
	"renovate-operator/internal/types"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

var jobID = crdmanager.RenovateJobIdentifier{Name: "gitea", Namespace: "standalone"}

func testConfig(t *testing.T) *standaloneconfig.Config {
	t.Helper()
	return &standaloneconfig.Config{
		DataDir:   t.TempDir(),
		Namespace: "standalone",
		Jobs: []standaloneconfig.Job{{
			Model: api.RenovateJob{
				ObjectMeta: metav1.ObjectMeta{Name: "gitea", Namespace: "standalone"},
				Spec: api.RenovateJobSpec{
					Parallelism: 2,
					Provider:    &api.RenovateProvider{Name: "gitea", Endpoint: "https://git.example.org"},
					Webhook: &api.RenovateWebhook{
						Enabled:        true,
						Authentication: &api.RenovateWebhookAuth{Enabled: true},
					},
				},
			},
			WebhookSecrets: []string{"secret1"},
		}},
	}
}

func openStore(t *testing.T, cfg *standaloneconfig.Config, dbPath string) *Store {
	t.Helper()
	st, err := Open(context.Background(), dbPath, cfg, Options{Logger: logr.Discard()})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func (s *Store) projectRowForTest(t *testing.T, project string) projectRow {
	t.Helper()
	row := s.db.QueryRow(`SELECT `+projectColumns+` FROM project WHERE namespace=? AND job=? AND project=?`,
		jobID.Namespace, jobID.Name, project)
	r, err := scanProjectRow(row)
	if err != nil {
		t.Fatalf("read project row %s: %v", project, err)
	}
	return r
}

func seed(t *testing.T, s *Store, cfg *standaloneconfig.Config, projects ...string) {
	t.Helper()
	if _, err := s.ReconcileProjects(context.Background(), &cfg.Jobs[0].Model, projects); err != nil {
		t.Fatalf("ReconcileProjects: %v", err)
	}
}

func TestStatusMachineHappyPath(t *testing.T) {
	cfg := testConfig(t)
	s := openStore(t, cfg, filepath.Join(cfg.DataDir, "state.db"))
	seed(t, s, cfg, "org/a", "org/b")
	ctx := context.Background()

	scheduled, err := s.GetProjectsByStatus(ctx, jobID, api.JobStatusScheduled)
	if err != nil || len(scheduled) != 2 {
		t.Fatalf("scheduled=%d err=%v", len(scheduled), err)
	}

	must(t, s.UpdateProjectStatus(ctx, "org/a", jobID, &types.RenovateStatusUpdate{Status: api.JobStatusRunning}))
	if got := s.projectRowForTest(t, "org/a").status; got != "running" {
		t.Fatalf("status=%q want running", got)
	}

	dur := "12s"
	res, err := s.ApplyRunResult(ctx, "org/a", jobID, &types.RenovateStatusUpdate{Status: api.JobStatusCompleted, Duration: &dur})
	must(t, err)
	if res {
		t.Fatalf("no rerun expected")
	}
	if got := s.projectRowForTest(t, "org/a").status; got != "completed" {
		t.Fatalf("status=%q want completed", got)
	}
}

func TestCannotScheduleRunningSetsRerun(t *testing.T) {
	cfg := testConfig(t)
	s := openStore(t, cfg, filepath.Join(cfg.DataDir, "state.db"))
	seed(t, s, cfg, "org/a")
	ctx := context.Background()

	must(t, s.UpdateProjectStatus(ctx, "org/a", jobID, &types.RenovateStatusUpdate{Status: api.JobStatusRunning}))
	// External trigger arrives mid-run.
	must(t, s.UpdateProjectStatus(ctx, "org/a", jobID, &types.RenovateStatusUpdate{Status: api.JobStatusScheduled, Priority: 1}))

	row := s.projectRowForTest(t, "org/a")
	if row.status != "running" {
		t.Fatalf("status=%q want running (schedule must be refused)", row.status)
	}
	if !row.rerunRequested {
		t.Fatal("rerun_requested should be set")
	}

	// Completion consumes the flag and reschedules exactly once.
	dur := "1s"
	res, err := s.ApplyRunResult(ctx, "org/a", jobID, &types.RenovateStatusUpdate{Status: api.JobStatusCompleted, Duration: &dur})
	must(t, err)
	if !res {
		t.Fatal("expected reschedule on completion")
	}
	row = s.projectRowForTest(t, "org/a")
	if row.status != "scheduled" || row.rerunRequested || row.priority != 1 {
		t.Fatalf("after rerun: status=%q rerun=%v prio=%d", row.status, row.rerunRequested, row.priority)
	}

	// A second completion-style call must not reschedule again.
	must(t, s.UpdateProjectStatus(ctx, "org/a", jobID, &types.RenovateStatusUpdate{Status: api.JobStatusRunning}))
	res, err = s.ApplyRunResult(ctx, "org/a", jobID, &types.RenovateStatusUpdate{Status: api.JobStatusCompleted, Duration: &dur})
	must(t, err)
	if res {
		t.Fatal("no second reschedule expected")
	}
}

func TestPriorityOnlyRaises(t *testing.T) {
	cfg := testConfig(t)
	s := openStore(t, cfg, filepath.Join(cfg.DataDir, "state.db"))
	seed(t, s, cfg, "org/a")
	ctx := context.Background()

	must(t, s.UpdateProjectStatus(ctx, "org/a", jobID, &types.RenovateStatusUpdate{Status: api.JobStatusScheduled, Priority: 1}))
	must(t, s.UpdateProjectStatus(ctx, "org/a", jobID, &types.RenovateStatusUpdate{Status: api.JobStatusScheduled, Priority: 5}))
	must(t, s.UpdateProjectStatus(ctx, "org/a", jobID, &types.RenovateStatusUpdate{Status: api.JobStatusScheduled, Priority: 2}))
	if got := s.projectRowForTest(t, "org/a").priority; got != 5 {
		t.Fatalf("priority=%d want 5", got)
	}
}

func TestBatchedUpdate(t *testing.T) {
	cfg := testConfig(t)
	s := openStore(t, cfg, filepath.Join(cfg.DataDir, "state.db"))
	seed(t, s, cfg, "org/a", "org/b", "org/c")
	ctx := context.Background()

	must(t, s.UpdateProjectStatus(ctx, "org/a", jobID, &types.RenovateStatusUpdate{Status: api.JobStatusRunning}))
	// Schedule everything not running.
	must(t, s.UpdateProjectStatusBatched(ctx, func(p crdmanager.RenovateProjectStatus) bool {
		return p.Status != api.JobStatusRunning
	}, jobID, &types.RenovateStatusUpdate{Status: api.JobStatusScheduled, Priority: 1}))

	running, _ := s.GetProjectsByStatus(ctx, jobID, api.JobStatusRunning)
	scheduled, _ := s.GetProjectsByStatus(ctx, jobID, api.JobStatusScheduled)
	if len(running) != 1 || len(scheduled) != 2 {
		t.Fatalf("running=%d scheduled=%d", len(running), len(scheduled))
	}
}

func TestPersistenceAcrossReopen(t *testing.T) {
	cfg := testConfig(t)
	dbPath := filepath.Join(cfg.DataDir, "state.db")

	s := openStore(t, cfg, dbPath)
	seed(t, s, cfg, "org/a", "org/b")
	must(t, s.UpdateProjectStatus(context.Background(), "org/a", jobID, &types.RenovateStatusUpdate{Status: api.JobStatusRunning}))
	_ = s.Close()

	s2 := openStore(t, testConfig2(t, cfg.DataDir), dbPath)
	projects, err := s2.GetProjectsForRenovateJob(context.Background(), jobID)
	must(t, err)
	byName := map[string]api.RenovateProjectStatus{}
	for _, p := range projects {
		byName[p.Name] = p.Status
	}
	if byName["org/b"] != api.JobStatusScheduled {
		t.Fatalf("org/b status not persisted: %v", byName)
	}
	// org/a was running under the previous (now foreign) instance but had no run
	// row, so it stays as persisted.
	if _, ok := byName["org/a"]; !ok {
		t.Fatal("org/a missing after reopen")
	}
}

func TestStaleRunningRecovery(t *testing.T) {
	cfg := testConfig(t)
	dbPath := filepath.Join(cfg.DataDir, "state.db")

	s := openStore(t, cfg, dbPath)
	seed(t, s, cfg, "org/a")
	ctx := context.Background()
	must(t, s.UpdateProjectStatus(ctx, "org/a", jobID, &types.RenovateStatusUpdate{Status: api.JobStatusRunning}))
	// A run row left "running" by a previous instance.
	_, err := s.db.Exec(`INSERT INTO run(run_id,namespace,job,project,kind,status,instance_id,started_at)
		VALUES('r1',?,?,?,?,'running','previous-instance',0)`, jobID.Namespace, jobID.Name, "org/a", string(RunKindExecutor))
	must(t, err)
	_ = s.Close()

	s2 := openStore(t, testConfig2(t, cfg.DataDir), dbPath)
	row := s2.projectRowForTest(t, "org/a")
	if row.status != "failed" {
		t.Fatalf("stale running project should be failed, got %q", row.status)
	}
	var runStatus, reason string
	must(t, s2.db.QueryRow(`SELECT status, COALESCE(reason,'') FROM run WHERE run_id='r1'`).Scan(&runStatus, &reason))
	if runStatus != "failed" || reason != "operator_restart" {
		t.Fatalf("run r1: status=%q reason=%q", runStatus, reason)
	}
}

func TestFinalizeRepoRunIsAtomicAndConsumesRerun(t *testing.T) {
	cfg := testConfig(t)
	s := openStore(t, cfg, filepath.Join(cfg.DataDir, "state.db"))
	seed(t, s, cfg, "org/a")
	ctx := context.Background()

	must(t, s.RecordRunStart(ctx, RunStart{RunID: "r1", Namespace: jobID.Namespace, Job: jobID.Name, Project: "org/a", Kind: RunKindExecutor}))
	must(t, s.UpdateProjectStatus(ctx, "org/a", jobID, &types.RenovateStatusUpdate{Status: api.JobStatusRunning}))
	// Trigger arrives mid-run.
	must(t, s.UpdateProjectStatus(ctx, "org/a", jobID, &types.RenovateStatusUpdate{Status: api.JobStatusScheduled, Priority: 1}))

	dur := "3s"
	resc, err := s.FinalizeRepoRun(ctx, RepoRunOutcome{
		RunID: "r1", Namespace: jobID.Namespace, Job: jobID.Name, Project: "org/a",
		RunStatus: string(api.JobStatusCompleted), Reason: "",
		Update: &types.RenovateStatusUpdate{Status: api.JobStatusCompleted, Duration: &dur},
	})
	must(t, err)
	if !resc {
		t.Fatal("expected a follow-up to be scheduled")
	}

	row := s.projectRowForTest(t, "org/a")
	if row.status != "scheduled" || row.rerunRequested || row.priority != 1 {
		t.Fatalf("project after finalize: status=%q rerun=%v prio=%d", row.status, row.rerunRequested, row.priority)
	}
	var runStatus string
	must(t, s.db.QueryRow(`SELECT status FROM run WHERE run_id='r1'`).Scan(&runStatus))
	if runStatus != "completed" {
		t.Fatalf("run r1 status=%q want completed", runStatus)
	}
}

// TestReopenCannotLeaveProjectRunning proves that the exact end state an
// interrupted (pre-atomic) finalization could leave — a terminalized run row
// with its project still Running — is repaired on the next startup.
func TestReopenCannotLeaveProjectRunning(t *testing.T) {
	cfg := testConfig(t)
	dbPath := filepath.Join(cfg.DataDir, "state.db")
	ctx := context.Background()

	s := openStore(t, cfg, dbPath)
	seed(t, s, cfg, "org/a")
	must(t, s.UpdateProjectStatus(ctx, "org/a", jobID, &types.RenovateStatusUpdate{Status: api.JobStatusRunning}))
	// Run row already finished (by a previous instance), project left Running.
	_, err := s.db.Exec(`INSERT INTO run(run_id,namespace,job,project,kind,status,instance_id,started_at,finished_at)
		VALUES('r1',?,?,?,?,'completed','previous-instance',0,1)`, jobID.Namespace, jobID.Name, "org/a", string(RunKindExecutor))
	must(t, err)
	_ = s.Close()

	s2 := openStore(t, testConfig2(t, cfg.DataDir), dbPath)
	if got := s2.projectRowForTest(t, "org/a").status; got == "running" {
		t.Fatalf("project left permanently Running after reopen (status=%q)", got)
	}
}

func TestKnownProjectsScopedToGiteaJobs(t *testing.T) {
	cfg := testConfig(t)
	// A webhook-enabled job on another platform must not populate the Gitea
	// firehose known set.
	cfg.Jobs[0].Model.Spec.Provider = &api.RenovateProvider{Name: "gitlab", Endpoint: "https://gitlab.example.org"}
	s := openStore(t, cfg, filepath.Join(cfg.DataDir, "state.db"))
	seed(t, s, cfg, "org/a")
	if s.IsManagedProject("org/a") {
		t.Fatal("gitlab job repositories must not be in the Gitea known-project set")
	}
}

func TestWebhookTokenValidation(t *testing.T) {
	cfg := testConfig(t)
	s := openStore(t, cfg, filepath.Join(cfg.DataDir, "state.db"))
	ok, err := s.IsWebhookTokenValid(context.Background(), jobID, "secret1")
	must(t, err)
	if !ok {
		t.Fatal("secret1 should be valid")
	}
	ok, _ = s.IsWebhookTokenValid(context.Background(), jobID, "nope")
	if ok {
		t.Fatal("wrong token accepted")
	}
}

func TestWebhookSyncGuard(t *testing.T) {
	cfg := testConfig(t)
	s := openStore(t, cfg, filepath.Join(cfg.DataDir, "state.db"))
	// Sync disabled -> clean no-op.
	if err := s.SyncWebhooks(context.Background(), jobID, nil); err != nil {
		t.Fatalf("SyncWebhooks should be a no-op when disabled: %v", err)
	}
	// Sync enabled -> explicit not-implemented error.
	cfg2 := testConfig(t)
	cfg2.Jobs[0].Model.Spec.Webhook.Sync = &api.RenovateWebhookSync{Enabled: true}
	s2 := openStore(t, cfg2, filepath.Join(cfg2.DataDir, "state.db"))
	if err := s2.SyncWebhooks(context.Background(), jobID, nil); err == nil {
		t.Fatal("SyncWebhooks should error when sync is explicitly enabled")
	}
}

func TestReopenPrunesRemovedJob(t *testing.T) {
	cfg := testConfig(t)
	dbPath := filepath.Join(cfg.DataDir, "state.db")
	ctx := context.Background()

	s := openStore(t, cfg, dbPath)
	seed(t, s, cfg, "org/a", "org/b")
	// A second job that will be dropped from the config on reopen.
	other := &api.RenovateJob{ObjectMeta: metav1.ObjectMeta{Name: "gone", Namespace: "standalone"}}
	if _, err := s.ReconcileProjects(ctx, other, []string{"org/c"}); err != nil {
		t.Fatal(err)
	}
	otherID := crdmanager.RenovateJobIdentifier{Name: "gone", Namespace: "standalone"}
	if got, _ := s.GetProjectsForRenovateJob(ctx, otherID); len(got) != 1 {
		t.Fatalf("precondition: want 1 project for 'gone', got %d", len(got))
	}
	_ = s.Close()

	// Reopen with only the original job configured.
	s2 := openStore(t, testConfig2(t, cfg.DataDir), dbPath)
	if got, _ := s2.GetProjectsForRenovateJob(ctx, otherID); len(got) != 0 {
		t.Fatalf("state for removed job 'gone' not pruned: %d rows remain", len(got))
	}
	if s2.IsManagedProject("org/c") {
		t.Fatal("org/c still known after its job was removed from config")
	}
	if got, _ := s2.GetProjectsForRenovateJob(ctx, jobID); len(got) != 2 {
		t.Fatalf("configured job lost state on reopen: %d", len(got))
	}
}

// testConfig2 rebuilds a config pointing at an existing data dir (for reopen tests).
func testConfig2(t *testing.T, dataDir string) *standaloneconfig.Config {
	t.Helper()
	c := testConfig(t)
	c.DataDir = dataDir
	return c
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}
