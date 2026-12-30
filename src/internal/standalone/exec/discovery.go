package exec

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	api "renovate-operator/api/v1alpha1"
	crdmanager "renovate-operator/internal/crdManager"
	"renovate-operator/internal/standalone/runner"
	"renovate-operator/internal/standalone/store"
	"renovate-operator/internal/types"
	"renovate-operator/metricStore"
)

type discoveryMeta struct {
	jobKey      string
	outputPath  string
	scheduleAll bool
}

type discoveryTracker struct {
	mu      sync.Mutex
	byRunID map[string]discoveryMeta
	active  map[string]struct{} // jobKeys with a discovery in flight
}

func (t *discoveryTracker) init() {
	t.byRunID = map[string]discoveryMeta{}
	t.active = map[string]struct{}{}
}

func (t *discoveryTracker) begin(runID string, m discoveryMeta) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, running := t.active[m.jobKey]; running {
		return false
	}
	t.active[m.jobKey] = struct{}{}
	t.byRunID[runID] = m
	return true
}

func (t *discoveryTracker) inFlight(jobKey string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	_, ok := t.active[jobKey]
	return ok
}

func (t *discoveryTracker) end(runID string) (discoveryMeta, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	m, ok := t.byRunID[runID]
	if ok {
		delete(t.byRunID, runID)
		delete(t.active, m.jobKey)
	}
	return m, ok
}

// TriggerDiscovery starts one discovery run for the named job. scheduleAll
// mirrors the Kubernetes ScheduleAfterDiscovery annotation: when true, every
// non-running project is scheduled once discovery reconciles. A discovery
// already in flight for the job is a no-op.
func (d *Dispatcher) TriggerDiscovery(ctx context.Context, jobKey string, scheduleAll bool) error {
	cj, ok := d.job(jobKey)
	if !ok {
		return fmt.Errorf("unknown job %q", jobKey)
	}
	runID := newRunID("disc", cj.Model.Name, "")
	baseDir := filepath.Join(d.dataDir, "runs", runID)
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		return fmt.Errorf("discovery: mkdir run dir: %w", err)
	}
	outputPath := filepath.Join(baseDir, "repos.json")
	logPath := filepath.Join(d.dataDir, "logs", cj.Model.Name, "_discovery", runID+".ndjson")
	if err := os.MkdirAll(filepath.Dir(logPath), 0o755); err != nil {
		return fmt.Errorf("discovery: mkdir log dir: %w", err)
	}

	if !d.discoveries.begin(runID, discoveryMeta{jobKey: jobKey, outputPath: outputPath, scheduleAll: scheduleAll}) {
		d.logger.V(1).Info("discovery already in flight, skipping", "job", cj.Model.Name)
		return nil
	}

	// Acquire the drain-accounting token BEFORE the first persistent run-state
	// mutation. If the dispatcher is draining, nothing has been written yet.
	if !d.beginRun() {
		d.discoveries.end(runID)
		return nil
	}

	ref := runner.Ref{Namespace: cj.Model.Namespace, Job: cj.Model.Name, Kind: runner.KindDiscovery, RunID: runID}
	spec := runner.Spec{
		Ref:     ref,
		Argv:    []string{"renovate", "--autodiscover", "--write-discovered-repos", outputPath},
		Env:     d.childEnv(cj, baseDir, nil),
		WorkDir: baseDir,
		Timeout: d.timeout,
		LogPath: logPath,
	}

	if err := d.store.RecordRunStart(ctx, store.RunStart{
		RunID: runID, Namespace: ref.Namespace, Job: ref.Job, Kind: store.RunKindDiscovery, LogPath: logPath,
	}); err != nil {
		d.discoveries.end(runID)
		d.endRun()
		return fmt.Errorf("discovery: record run start: %w", err)
	}
	// The child runs under the operator-lifetime context, never the trigger's
	// request context, so returning the HTTP response cannot cancel it.
	if err := d.runner.Start(d.execCtx, spec); err != nil {
		_ = d.store.RecordRunFinish(context.WithoutCancel(ctx), store.RunFinish{RunID: runID, Status: string(api.JobStatusFailed), Reason: "start_error"})
		d.discoveries.end(runID)
		d.endRun()
		return fmt.Errorf("discovery: start renovate: %w", err)
	}
	metricStore.IncJobDispatched(ctx, ref.Namespace, ref.Job, "discovery")
	return nil
}

// DiscoveryInFlight reports whether a discovery run is currently active for the
// job (keyed "<name>-<namespace>").
func (d *Dispatcher) DiscoveryInFlight(jobKey string) bool {
	return d.discoveries.inFlight(jobKey)
}

func (d *Dispatcher) handleDiscoveryResult(ctx context.Context, res runner.Result) {
	meta, ok := d.discoveries.end(res.Ref.RunID)
	_ = d.store.RecordRunFinish(ctx, store.RunFinish{
		RunID: res.Ref.RunID, Status: string(res.Status), Reason: res.Reason,
		ExitCode: res.ExitCode, LogBytes: res.LogBytes,
	})

	jobID := crdmanager.RenovateJobIdentifier{Name: res.Ref.Job, Namespace: res.Ref.Namespace}

	if res.Status != api.JobStatusCompleted || !ok {
		metricStore.IncDiscoveryJob(ctx, jobID.Namespace, jobID.Name, "failed")
		d.logger.Info("discovery run did not complete", "job", jobID.Name, "status", res.Status, "reason", res.Reason)
		return
	}

	raw, err := os.ReadFile(meta.outputPath)
	if err != nil {
		metricStore.IncDiscoveryJob(ctx, jobID.Namespace, jobID.Name, "failed")
		d.logger.Error(err, "discovery: reading repos.json", "job", jobID.Name)
		return
	}
	projects, err := parseDiscoveredRepos(raw)
	if err != nil {
		metricStore.IncDiscoveryJob(ctx, jobID.Namespace, jobID.Name, "failed")
		d.logger.Error(err, "discovery: parsing repos.json", "job", jobID.Name)
		return
	}
	sort.Strings(projects)

	metricStore.IncDiscoveryJob(ctx, jobID.Namespace, jobID.Name, "completed")
	metricStore.SetDiscoveredRepositories(jobID.Namespace, jobID.Name, len(projects))

	cj, ok := d.job(meta.jobKey)
	if !ok {
		return
	}
	model := cj.Model
	removed, err := d.store.ReconcileProjects(ctx, &model, projects)
	if err != nil {
		d.logger.Error(err, "discovery: reconcile projects", "job", jobID.Name)
		return
	}
	if err := d.store.SyncWebhooks(ctx, jobID, removed); err != nil {
		d.logger.Error(err, "discovery: sync webhooks", "job", jobID.Name)
	}

	if meta.scheduleAll {
		if err := d.store.UpdateProjectStatusBatched(ctx, func(p crdmanager.RenovateProjectStatus) bool {
			return p.Status != api.JobStatusRunning
		}, jobID, &types.RenovateStatusUpdate{Status: api.JobStatusScheduled}); err != nil {
			d.logger.Error(err, "discovery: schedule all projects", "job", jobID.Name)
		}
	}
	d.logger.Info("discovery reconciled", "job", jobID.Name, "discovered", len(projects), "removed", len(removed))
}

// parseDiscoveredRepos accepts both shapes Renovate may write to repos.json:
//
//	["org/repo", ...]
//	[{"repository": "org/repo"}, ...]
func parseDiscoveredRepos(raw []byte) ([]string, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return nil, fmt.Errorf("repos.json is empty")
	}
	var asStrings []string
	if err := json.Unmarshal([]byte(trimmed), &asStrings); err == nil {
		return asStrings, nil
	}
	var asObjects []struct {
		Repository string `json:"repository"`
	}
	if err := json.Unmarshal([]byte(trimmed), &asObjects); err != nil {
		return nil, fmt.Errorf("repos.json is neither a string array nor a {repository} array: %w", err)
	}
	out := make([]string, 0, len(asObjects))
	for _, o := range asObjects {
		if o.Repository != "" {
			out = append(out, o.Repository)
		}
	}
	return out, nil
}
