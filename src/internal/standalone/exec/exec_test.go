package exec

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	api "renovate-operator/api/v1alpha1"
	crdmanager "renovate-operator/internal/crdManager"
	standaloneconfig "renovate-operator/internal/standalone/config"
	"renovate-operator/internal/standalone/runner"
	"renovate-operator/internal/standalone/store"
	"renovate-operator/internal/types"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type fakeRunner struct {
	mu       sync.Mutex
	started  []runner.Spec
	startCtx context.Context
	results  chan runner.Result
}

func newFakeRunner() *fakeRunner { return &fakeRunner{results: make(chan runner.Result, 16)} }

func (f *fakeRunner) Start(ctx context.Context, s runner.Spec) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.started = append(f.started, s)
	f.startCtx = ctx
	return nil
}
func (f *fakeRunner) Cancel(string) error           { return nil }
func (f *fakeRunner) Running() []runner.Ref         { return nil }
func (f *fakeRunner) Results() <-chan runner.Result { return f.results }
func (f *fakeRunner) startedSpecs() []runner.Spec {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]runner.Spec(nil), f.started...)
}
func (f *fakeRunner) startedContext() context.Context {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.startCtx
}

// startErrRunner fails every Start, modelling a renovate binary that cannot be
// launched (missing executable, exec error).
type startErrRunner struct{ results chan runner.Result }

func (f *startErrRunner) Start(context.Context, runner.Spec) error { return context.Canceled }
func (f *startErrRunner) Cancel(string) error                      { return nil }
func (f *startErrRunner) Running() []runner.Ref                    { return nil }
func (f *startErrRunner) Results() <-chan runner.Result            { return f.results }

func TestDispatchStartFailureTransitionsToFailed(t *testing.T) {
	dir := t.TempDir()
	cfg := &standaloneconfig.Config{DataDir: dir, Namespace: "standalone", Jobs: []standaloneconfig.Job{testJob("gitea", 1)}}
	st, err := store.Open(context.Background(), filepath.Join(dir, "state.db"), cfg, store.Options{Logger: logr.Discard()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	d := New(Options{Store: st, Runner: &startErrRunner{results: make(chan runner.Result, 1)}, Jobs: cfg.Jobs, DataDir: dir, Timeout: time.Minute, Logger: logr.Discard()})

	ctx := context.Background()
	model := d.jobs["gitea-standalone"].Model
	if _, err := st.ReconcileProjects(ctx, &model, []string{"org/a"}); err != nil {
		t.Fatal(err)
	}

	d.tick(ctx)

	// The project must not be left Running (no child exists) nor silently back
	// to Scheduled with a live child; it is driven to Failed and the run row
	// is finished so the slot is freed.
	running, _ := st.GetProjectsByStatus(ctx, jobID, api.JobStatusRunning)
	if len(running) != 0 {
		t.Fatalf("project left Running after start failure")
	}
	failed, _ := st.GetProjectsByStatus(ctx, jobID, api.JobStatusFailed)
	if len(failed) != 1 {
		t.Fatalf("expected 1 Failed project after start failure, got %d", len(failed))
	}
}

func testJob(name string, parallelism int32) standaloneconfig.Job {
	return standaloneconfig.Job{
		Model: api.RenovateJob{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "standalone"},
			Spec: api.RenovateJobSpec{
				Parallelism: parallelism,
				Provider:    &api.RenovateProvider{Name: "gitea", Endpoint: "https://git.example.org"},
			},
		},
		Token: "tok",
	}
}

func setup(t *testing.T, parallelism int32) (*Dispatcher, *fakeRunner, *store.Store) {
	t.Helper()
	dir := t.TempDir()
	cfg := &standaloneconfig.Config{DataDir: dir, Namespace: "standalone", Jobs: []standaloneconfig.Job{testJob("gitea", parallelism)}}
	st, err := store.Open(context.Background(), filepath.Join(dir, "state.db"), cfg, store.Options{Logger: logr.Discard()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	fr := newFakeRunner()
	d := New(Options{Store: st, Runner: fr, Jobs: cfg.Jobs, DataDir: dir, Timeout: time.Minute, Logger: logr.Discard()})
	return d, fr, st
}

var jobID = crdmanager.RenovateJobIdentifier{Name: "gitea", Namespace: "standalone"}

func TestDispatchRespectsParallelism(t *testing.T) {
	d, fr, st := setup(t, 2)
	ctx := context.Background()
	model := d.jobs["gitea-standalone"].Model
	if _, err := st.ReconcileProjects(ctx, &model, []string{"org/a", "org/b", "org/c"}); err != nil {
		t.Fatal(err)
	}

	d.tick(ctx)

	if got := len(fr.startedSpecs()); got != 2 {
		t.Fatalf("started %d runs, want 2", got)
	}
	running, _ := st.GetProjectsByStatus(ctx, jobID, api.JobStatusRunning)
	scheduled, _ := st.GetProjectsByStatus(ctx, jobID, api.JobStatusScheduled)
	if len(running) != 2 || len(scheduled) != 1 {
		t.Fatalf("running=%d scheduled=%d", len(running), len(scheduled))
	}

	// Complete one run; the third should dispatch on the next tick.
	spec := fr.startedSpecs()[0]
	d.handleRepoResult(ctx, runner.Result{Ref: spec.Ref, Status: api.JobStatusCompleted, Duration: time.Second, LogPath: spec.LogPath})
	d.tick(ctx)
	if got := len(fr.startedSpecs()); got != 3 {
		t.Fatalf("after completion started %d, want 3", got)
	}
}

func TestDispatchPriorityFirst(t *testing.T) {
	d, fr, st := setup(t, 1)
	ctx := context.Background()
	model := d.jobs["gitea-standalone"].Model
	if _, err := st.ReconcileProjects(ctx, &model, []string{"org/a", "org/b", "org/c"}); err != nil {
		t.Fatal(err)
	}
	// org/b gets webhook priority.
	if err := st.UpdateProjectStatus(ctx, "org/b", jobID, &types.RenovateStatusUpdate{Status: api.JobStatusScheduled, Priority: 1}); err != nil {
		t.Fatal(err)
	}

	d.tick(ctx)
	specs := fr.startedSpecs()
	if len(specs) != 1 || specs[0].Ref.Project != "org/b" {
		t.Fatalf("expected org/b dispatched first, got %+v", specs)
	}
}

func TestDiscoveryReconciles(t *testing.T) {
	d, _, st := setup(t, 2)
	ctx := context.Background()

	runID := "disc-x"
	out := filepath.Join(t.TempDir(), "repos.json")
	if err := os.WriteFile(out, []byte(`["org/a","org/b"]`), 0o644); err != nil {
		t.Fatal(err)
	}
	d.discoveries.begin(runID, discoveryMeta{jobKey: "gitea-standalone", outputPath: out, scheduleAll: true})
	_ = st.RecordRunStart(ctx, store.RunStart{RunID: runID, Namespace: "standalone", Job: "gitea", Kind: store.RunKindDiscovery})

	d.handleDiscoveryResult(ctx, runner.Result{
		Ref:    runner.Ref{Namespace: "standalone", Job: "gitea", Kind: runner.KindDiscovery, RunID: runID},
		Status: api.JobStatusCompleted,
	})

	scheduled, _ := st.GetProjectsByStatus(ctx, jobID, api.JobStatusScheduled)
	if len(scheduled) != 2 {
		t.Fatalf("expected 2 scheduled projects after discovery, got %d", len(scheduled))
	}
}

func TestChildEnvPassesThroughGithubComToken(t *testing.T) {
	t.Setenv("RENOVATE_GITHUB_COM_TOKEN", "ghs_example")
	d, _, _ := setup(t, 1)
	env := d.childEnv(d.jobs["gitea-standalone"], t.TempDir(), nil)
	if env["RENOVATE_GITHUB_COM_TOKEN"] != "ghs_example" {
		t.Fatalf("RENOVATE_GITHUB_COM_TOKEN not passed to child env: %q", env["RENOVATE_GITHUB_COM_TOKEN"])
	}
}

func seedProject(t *testing.T, d *Dispatcher, st *store.Store, project string) {
	t.Helper()
	model := d.jobs["gitea-standalone"].Model
	if _, err := st.ReconcileProjects(context.Background(), &model, []string{project}); err != nil {
		t.Fatal(err)
	}
}

func TestRunUsesOperatorContextNotTriggerContext(t *testing.T) {
	dir := t.TempDir()
	cfg := &standaloneconfig.Config{DataDir: dir, Namespace: "standalone", Jobs: []standaloneconfig.Job{testJob("gitea", 1)}}
	st, err := store.Open(context.Background(), filepath.Join(dir, "state.db"), cfg, store.Options{Logger: logr.Discard()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	fr := newFakeRunner()
	opCtx, opCancel := context.WithCancel(context.Background())
	defer opCancel()
	d := New(Options{Store: st, Runner: fr, Jobs: cfg.Jobs, DataDir: dir, Timeout: time.Minute, Logger: logr.Discard(), ExecContext: opCtx})
	seedProject(t, d, st, "org/a")

	trigCtx, trigCancel := context.WithCancel(context.Background())
	d.tick(trigCtx)
	if len(fr.startedSpecs()) != 1 {
		t.Fatalf("expected 1 run started, got %d", len(fr.startedSpecs()))
	}

	// Cancelling the trigger/request context must NOT reach the child.
	trigCancel()
	select {
	case <-fr.startedContext().Done():
		t.Fatal("child context was cancelled by the trigger context")
	default:
	}

	// Cancelling the operator context MUST reach the child.
	opCancel()
	select {
	case <-fr.startedContext().Done():
	default:
		t.Fatal("child context was not cancelled by the operator context")
	}
}

// blockingStartErrRunner blocks in Start until released, then fails it.
type blockingStartErrRunner struct {
	results chan runner.Result
	entered chan struct{}
	release chan struct{}
}

func (r *blockingStartErrRunner) Start(context.Context, runner.Spec) error {
	close(r.entered)
	<-r.release
	return context.Canceled
}
func (r *blockingStartErrRunner) Cancel(string) error           { return nil }
func (r *blockingStartErrRunner) Running() []runner.Ref         { return nil }
func (r *blockingStartErrRunner) Results() <-chan runner.Result { return r.results }

func TestDrainAndStopWaitsForStartFailurePersistence(t *testing.T) {
	dir := t.TempDir()
	cfg := &standaloneconfig.Config{DataDir: dir, Namespace: "standalone", Jobs: []standaloneconfig.Job{testJob("gitea", 1)}}
	st, err := store.Open(context.Background(), filepath.Join(dir, "state.db"), cfg, store.Options{Logger: logr.Discard()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })

	fr := &blockingStartErrRunner{
		results: make(chan runner.Result, 1),
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	d := New(Options{Store: st, Runner: fr, Jobs: cfg.Jobs, DataDir: dir, Timeout: time.Minute, Logger: logr.Discard(), ExecContext: context.Background()})
	go d.consumeResults()
	seedProject(t, d, st, "org/a")

	tickDone := make(chan struct{})
	go func() { d.tick(context.Background()); close(tickDone) }()
	<-fr.entered // beginRun + RecordRunStart + mark-Running have already happened

	drainRet := make(chan int, 1)
	go func() {
		dctx, dcancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer dcancel()
		drainRet <- d.DrainAndStop(dctx)
	}()

	// The token is held: DrainAndStop must not return until the failure is
	// finalized.
	select {
	case <-drainRet:
		t.Fatal("DrainAndStop returned before the in-flight Start failure was persisted")
	case <-time.After(100 * time.Millisecond):
	}

	close(fr.release) // Start returns error -> FinalizeRepoRun -> endRun
	<-tickDone

	if left := <-drainRet; left != 0 {
		t.Fatalf("DrainAndStop reported %d runs still active", left)
	}
	failed, _ := st.GetProjectsByStatus(context.Background(), jobID, api.JobStatusFailed)
	if len(failed) != 1 {
		t.Fatalf("project not persisted as Failed after shutdown: %d failed", len(failed))
	}
}

func TestDrainAndStopPersistsResultsPublishedDuringShutdown(t *testing.T) {
	d, fr, st := setup(t, 1)
	ctx, cancel := context.WithCancel(context.Background())
	seedProject(t, d, st, "org/a")

	go d.Run(ctx)
	// Wait for the run to be dispatched.
	deadline := time.Now().Add(2 * time.Second)
	for len(fr.startedSpecs()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	spec := fr.startedSpecs()[0]

	// Operator shutdown begins; the run's terminal result is published only
	// after Run has returned.
	cancel()
	fr.results <- runner.Result{Ref: spec.Ref, Status: api.JobStatusCompleted, Duration: time.Second, LogPath: spec.LogPath}

	drainCtx, drainCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer drainCancel()
	if left := d.DrainAndStop(drainCtx); left != 0 {
		t.Fatalf("DrainAndStop reported %d runs still active", left)
	}

	// The result must have been persisted despite arriving after shutdown began.
	completed, _ := st.GetProjectsByStatus(context.Background(), jobID, api.JobStatusCompleted)
	if len(completed) != 1 {
		t.Fatalf("expected org/a persisted as completed, got %d completed", len(completed))
	}
}

func TestParseDiscoveredRepos(t *testing.T) {
	cases := map[string]string{
		"string array": `["org/a","org/b"]`,
		"object array": `[{"repository":"org/a"},{"repository":"org/b"}]`,
	}
	for name, in := range cases {
		got, err := parseDiscoveredRepos([]byte(in))
		if err != nil || len(got) != 2 || got[0] != "org/a" || got[1] != "org/b" {
			t.Errorf("%s: got %v err %v", name, got, err)
		}
	}
	if _, err := parseDiscoveredRepos([]byte(`not json`)); err == nil {
		t.Error("expected error for invalid json")
	}
}
