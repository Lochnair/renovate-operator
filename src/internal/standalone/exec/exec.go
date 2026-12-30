// Package exec is the standalone dispatch loop: it ports the fairness and
// parallelism accounting of internal/renovate/executor.go (without touching it),
// launches repository and discovery runs through the local runner, and folds
// each finished run's result back into the SQLite store and the metric store.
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
	"sync/atomic"
	"time"

	api "renovate-operator/api/v1alpha1"
	crdmanager "renovate-operator/internal/crdManager"
	"renovate-operator/internal/parser"
	standaloneconfig "renovate-operator/internal/standalone/config"
	"renovate-operator/internal/standalone/runner"
	"renovate-operator/internal/standalone/store"
	"renovate-operator/internal/types"
	"renovate-operator/internal/utils"
	"renovate-operator/metricStore"

	"github.com/go-logr/logr"
)

const tickInterval = 10 * time.Second

// Options configures a Dispatcher.
type Options struct {
	Store             *store.Store
	Runner            runner.Runner
	Jobs              []standaloneconfig.Job
	DataDir           string
	Timeout           time.Duration
	GlobalParallelism int
	Logger            logr.Logger
	// ExecContext is the operator-lifetime context every child process runs
	// under, regardless of what triggered it (HTTP, webhook, scheduler,
	// cold-start discovery). It must NOT be a per-request context. When nil,
	// context.Background() is used.
	ExecContext context.Context
}

// Dispatcher owns the standalone scheduling loop and run-result processing.
type Dispatcher struct {
	store             *store.Store
	runner            runner.Runner
	jobs              map[string]standaloneconfig.Job // keyed by "<name>-<namespace>"
	order             []string
	dataDir           string
	timeout           time.Duration
	globalParallelism int
	logger            logr.Logger

	// execCtx is the operator-lifetime context handed to runner.Start for every
	// child; returning an HTTP handler must never cancel a run it triggered.
	execCtx context.Context

	discoveries discoveryTracker

	// Shutdown-drain bookkeeping. runsWG counts dispatched runs whose Result
	// has not yet been persisted; draining blocks new dispatches so runsWG can
	// reach zero and the consumer can be stopped cleanly.
	runMu        sync.Mutex
	draining     bool
	inflight     atomic.Int64
	runsWG       sync.WaitGroup
	stopConsumer chan struct{}
	consumerDone chan struct{}
}

// New builds a Dispatcher.
func New(o Options) *Dispatcher {
	d := &Dispatcher{
		store:             o.Store,
		runner:            o.Runner,
		jobs:              make(map[string]standaloneconfig.Job, len(o.Jobs)),
		dataDir:           o.DataDir,
		timeout:           o.Timeout,
		globalParallelism: o.GlobalParallelism,
		logger:            o.Logger,
		execCtx:           o.ExecContext,
		stopConsumer:      make(chan struct{}),
		consumerDone:      make(chan struct{}),
	}
	if d.execCtx == nil {
		d.execCtx = context.Background()
	}
	if d.timeout <= 0 {
		d.timeout = 30 * time.Minute
	}
	for _, j := range o.Jobs {
		key := j.Fullname()
		d.jobs[key] = j
		d.order = append(d.order, key)
	}
	d.discoveries.init()
	return d
}

func (d *Dispatcher) job(key string) (standaloneconfig.Job, bool) {
	j, ok := d.jobs[key]
	return j, ok
}

func keyOf(namespace, job string) string { return job + "-" + namespace }

// Run ticks the dispatch loop until ctx is cancelled. The result consumer it
// starts outlives ctx: it keeps running until DrainAndStop is called, so
// terminal results published during shutdown are still persisted.
func (d *Dispatcher) Run(ctx context.Context) {
	go d.consumeResults()

	d.tick(ctx)
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.tick(ctx)
		}
	}
}

// consumeResults folds each finished run's Result back into the store. It runs
// until stopConsumer is closed, then makes one final non-blocking pass so a
// Result published just before shutdown is not lost.
func (d *Dispatcher) consumeResults() {
	defer close(d.consumerDone)
	for {
		select {
		case <-d.stopConsumer:
			for {
				select {
				case res := <-d.runner.Results():
					d.dispatchResult(res)
				default:
					return
				}
			}
		case res := <-d.runner.Results():
			d.dispatchResult(res)
		}
	}
}

// dispatchResult persists one run result. Store writes use a non-cancellable
// context: a terminal result must be recorded even though the operator context
// is already Done during shutdown.
func (d *Dispatcher) dispatchResult(res runner.Result) {
	defer d.endRun()
	ctx := context.WithoutCancel(d.execCtx)
	if res.Ref.Kind == runner.KindDiscovery {
		d.handleDiscoveryResult(ctx, res)
		return
	}
	d.handleRepoResult(ctx, res)
}

// beginRun accounts for a run about to be started. It returns false when the
// dispatcher is draining, in which case the caller must not start a child.
func (d *Dispatcher) beginRun() bool {
	d.runMu.Lock()
	defer d.runMu.Unlock()
	if d.draining {
		return false
	}
	d.runsWG.Add(1)
	d.inflight.Add(1)
	return true
}

// endRun balances a beginRun once the run's Result has been persisted (or the
// start was abandoned).
func (d *Dispatcher) endRun() {
	d.inflight.Add(-1)
	d.runsWG.Done()
}

// DrainAndStop blocks new dispatches, waits for every already-dispatched run to
// terminate and have its Result persisted, then stops the result consumer. It
// is bounded by ctx and returns the number of runs still unaccounted for.
func (d *Dispatcher) DrainAndStop(ctx context.Context) int {
	d.runMu.Lock()
	d.draining = true
	d.runMu.Unlock()

	done := make(chan struct{})
	go func() {
		d.runsWG.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}

	close(d.stopConsumer)
	<-d.consumerDone
	return int(d.inflight.Load())
}

// --- dispatch ---

type candidate struct {
	jobKey        string
	project       crdmanager.RenovateProjectStatus
	jobOldestWait time.Time
}

func (d *Dispatcher) tick(ctx context.Context) {
	jobs, err := d.store.ListRenovateJobsFull(ctx)
	if err != nil {
		d.logger.Error(err, "dispatch tick: failed to list jobs")
		return
	}

	globalRunning := 0
	perJobRunning := make(map[string]int, len(jobs))
	var candidates []candidate

	for i := range jobs {
		j := &jobs[i]
		suspended := j.Spec.Suspend != nil && *j.Spec.Suspend
		key := keyOf(j.Namespace, j.Name)
		jobID := crdmanager.RenovateJobIdentifier{Name: j.Name, Namespace: j.Namespace}
		projects, err := d.store.GetProjectsForRenovateJob(ctx, jobID)
		if err != nil {
			d.logger.Error(err, "dispatch tick: failed to list projects", "job", j.Name)
			continue
		}
		oldest := time.Now()
		var jobCandidates []candidate
		for _, p := range projects {
			switch p.Status {
			case api.JobStatusRunning:
				globalRunning++
				perJobRunning[key]++
			case api.JobStatusScheduled:
				if suspended {
					continue
				}
				if p.LastTransition.Time.Before(oldest) {
					oldest = p.LastTransition.Time
				}
				jobCandidates = append(jobCandidates, candidate{
					jobKey:  key,
					project: p,
				})
			}
		}
		for k := range jobCandidates {
			jobCandidates[k].jobOldestWait = oldest
		}
		candidates = append(candidates, jobCandidates...)
	}

	if d.globalParallelism > 0 && globalRunning >= d.globalParallelism {
		return
	}

	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].project.Priority != candidates[j].project.Priority {
			return candidates[i].project.Priority > candidates[j].project.Priority
		}
		return candidates[i].jobOldestWait.Before(candidates[j].jobOldestWait)
	})

	for _, c := range candidates {
		if d.globalParallelism > 0 && globalRunning >= d.globalParallelism {
			return
		}
		cj, ok := d.job(c.jobKey)
		if !ok {
			continue
		}
		if perJobRunning[c.jobKey] >= int(cj.Model.Spec.Parallelism) {
			continue
		}
		if d.dispatchOne(ctx, cj, c.project) {
			globalRunning++
			perJobRunning[c.jobKey]++
		}
	}
}

func (d *Dispatcher) dispatchOne(ctx context.Context, cj standaloneconfig.Job, project crdmanager.RenovateProjectStatus) bool {
	jobID := crdmanager.RenovateJobIdentifier{Name: cj.Model.Name, Namespace: cj.Model.Namespace}
	runID := newRunID("run", cj.Model.Name, project.Name)
	baseDir := filepath.Join(d.dataDir, "runs", runID)
	if err := os.MkdirAll(baseDir, 0o755); err != nil {
		d.logger.Error(err, "dispatch: mkdir run dir", "project", project.Name)
		return false
	}
	logPath := d.logPath(cj.Model.Name, project.Name, runID)
	if err := os.MkdirAll(filepath.Dir(logPath), 0o755); err != nil {
		d.logger.Error(err, "dispatch: mkdir log dir", "project", project.Name)
		return false
	}

	ref := runner.Ref{
		Namespace: cj.Model.Namespace, Job: cj.Model.Name, Project: project.Name,
		Kind: runner.KindExecutor, RunID: runID,
	}
	spec := runner.Spec{
		Ref:     ref,
		Argv:    []string{"renovate", "--autodiscover=false", project.Name},
		Env:     d.childEnv(cj, baseDir, project.ExecutionOptions),
		WorkDir: baseDir,
		Timeout: d.timeout,
		LogPath: logPath,
	}

	// Acquire the drain-accounting token BEFORE the first persistent run-state
	// mutation. Once held, DrainAndStop is guaranteed to wait for every early
	// return below (including its terminal persistence); if it cannot be
	// acquired the dispatcher is draining and nothing has been written yet.
	if !d.beginRun() {
		return false
	}

	if err := d.store.RecordRunStart(ctx, store.RunStart{
		RunID: runID, Namespace: ref.Namespace, Job: ref.Job, Project: ref.Project,
		Kind: store.RunKindExecutor, LogPath: logPath,
	}); err != nil {
		d.logger.Error(err, "dispatch: record run start", "project", project.Name)
		d.endRun()
		return false
	}

	// Transition the project to Running BEFORE launching the child. The state
	// machine only accepts a result for a running project, and a child must
	// never be live while SQLite still says Scheduled (the next tick would
	// dispatch it again). If this write fails, nothing was started: fail the
	// run row and leave the project Scheduled for a later retry.
	if err := d.store.UpdateProjectStatus(context.WithoutCancel(ctx), project.Name, jobID, &types.RenovateStatusUpdate{Status: api.JobStatusRunning}); err != nil {
		d.logger.Error(err, "dispatch: mark running", "project", project.Name)
		_ = d.store.RecordRunFinish(context.WithoutCancel(ctx), store.RunFinish{RunID: runID, Status: string(api.JobStatusFailed), Reason: "state_error"})
		d.endRun()
		return false
	}

	if err := d.runner.Start(d.execCtx, spec); err != nil {
		d.logger.Error(err, "dispatch: start renovate", "project", project.Name)
		// The project is Running with no child; drive it back to a terminal
		// state (atomically with the run row) BEFORE releasing the token.
		failDur := "0s"
		if _, ferr := d.store.FinalizeRepoRun(context.WithoutCancel(ctx), store.RepoRunOutcome{
			RunID: runID, Namespace: ref.Namespace, Job: ref.Job, Project: project.Name,
			RunStatus: string(api.JobStatusFailed), Reason: "start_error",
			Update: &types.RenovateStatusUpdate{Status: api.JobStatusFailed, Duration: &failDur},
		}); ferr != nil {
			d.logger.Error(ferr, "dispatch: finalize project after start_error", "project", project.Name)
		}
		d.endRun()
		return false
	}

	// Success: the result consumer owns the matching endRun.
	metricStore.IncJobDispatched(ctx, ref.Namespace, ref.Job, "executor")
	if !project.LastTransition.IsZero() {
		metricStore.ObserveQueueWait(ctx, ref.Namespace, ref.Job, time.Since(project.LastTransition.Time).Seconds())
	}
	return true
}

func (d *Dispatcher) handleRepoResult(ctx context.Context, res runner.Result) {
	project := res.Ref.Project

	logs := ""
	if b, err := os.ReadFile(res.LogPath); err == nil {
		logs = string(b)
	}
	parsed := parser.ParseRenovateLogs(logs)

	durationStr := store.FormatDuration(res.Duration)
	upd := &types.RenovateStatusUpdate{
		Status:               res.Status,
		Duration:             &durationStr,
		RenovateResultStatus: parsed.RenovateResultStatus,
		PRActivity:           parsed.PRActivity,
		LogIssues:            parsed.LogIssues,
	}

	d.emitRepoMetrics(ctx, res, parsed)

	// Record the run's terminal state and apply the project's terminal
	// transition (consuming any rerun request, scheduling one follow-up) in a
	// single transaction, so a crash cannot leave the run terminal while the
	// project stays Running.
	rescheduled, err := d.store.FinalizeRepoRun(ctx, store.RepoRunOutcome{
		RunID: res.Ref.RunID, Namespace: res.Ref.Namespace, Job: res.Ref.Job, Project: project,
		RunStatus: string(res.Status), Reason: res.Reason,
		ExitCode: res.ExitCode, LogBytes: res.LogBytes,
		Update: upd,
	})
	if err != nil {
		d.logger.Error(err, "run result: finalize run", "project", project)
		return
	}
	d.logger.Info("renovate run finished", "project", project, "status", res.Status,
		"reason", res.Reason, "duration", durationStr, "followUp", rescheduled)
}

func (d *Dispatcher) emitRepoMetrics(ctx context.Context, res runner.Result, parsed *parser.LogParseResult) {
	ns, job, project := res.Ref.Namespace, res.Ref.Job, res.Ref.Project
	failed := res.Status == api.JobStatusFailed
	metricStore.SetRunFailed(ns, job, project, failed)
	metricStore.SetDependencyIssues(ns, job, project, parsed.HasIssues)
	metricStore.CaptureRenovateProjectExecution(ctx, ns, job, project, res.Status)
	metricStore.ObserveJobDuration(ctx, ns, job, "executor", res.Status, res.Duration.Seconds())
	metricStore.SetLastExecutionDuration(ns, job, project, res.Duration.Seconds())
	if failed {
		reason := res.Reason
		if reason == "" {
			reason = "exit_error"
		}
		metricStore.IncJobFailure(ctx, ns, job, "executor", reason)
	}
	if parsed.LogIssues != nil {
		metricStore.SetLogIssues(ns, job, project, "warn", parsed.LogIssues.WarnCount)
		metricStore.SetLogIssues(ns, job, project, "error", parsed.LogIssues.ErrorCount)
		metricStore.SetConfigMigrationNeeded(ns, job, project, parsed.LogIssues.HasConfigMigration)
		metricStore.SetAbandonedDependencies(ns, job, project, parsed.LogIssues.AbandonedCount)
	}
	if pr := parsed.PRActivity; pr != nil {
		metricStore.SetApprovalsNeeded(ns, job, project, pr.NeedsApproval)
		metricStore.AddPullRequestsCreated(ctx, ns, job, pr.Created)
		metricStore.AddPullRequestsMerged(ctx, ns, job, pr.Automerged)
		metricStore.AddPullRequestsUpdated(ctx, ns, job, pr.Updated)
		metricStore.SetOpenPullRequests(ns, job, project, pr.Created+pr.Updated+pr.Unchanged)
	} else {
		metricStore.SetApprovalsNeeded(ns, job, project, 0)
		metricStore.SetOpenPullRequests(ns, job, project, 0)
	}
}

// --- child environment (brief §7.3) ---

// envAllowlist is the set of parent environment variables passed through to
// Renovate. This is hygiene, not isolation (see docs/standalone/README.md).
//
// RENOVATE_GITHUB_COM_TOKEN is included so a github.com token for release-notes
// fetching and version lookups can be supplied to the operator's environment
// (compose `environment:` / an orchestrator secret) and reach every Renovate
// child without being written into a config file as a literal secret.
var envAllowlist = []string{"PATH", "HOME", "LANG", "LC_ALL", "TZ", "SSL_CERT_FILE", "SSL_CERT_DIR", "NODE_EXTRA_CA_CERTS", "CONTAINERBASE_CACHE_DIR", "RENOVATE_GITHUB_COM_TOKEN"}

func (d *Dispatcher) childEnv(cj standaloneconfig.Job, baseDir string, execOpts *api.RenovateExecutionOptions) map[string]string {
	env := map[string]string{}
	for _, k := range envAllowlist {
		if v, ok := os.LookupEnv(k); ok {
			env[k] = v
		}
	}
	if env["PATH"] == "" {
		env["PATH"] = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
	}
	if env["HOME"] == "" {
		env["HOME"] = d.dataDir
	}

	env["RENOVATE_LOG_FORMAT"] = "json"
	env["RENOVATE_REPORT_TYPE"] = "logging"
	env["NODE_NO_WARNINGS"] = "1"
	env["RENOVATE_BASE_DIR"] = baseDir
	env["RENOVATE_CACHE_DIR"] = filepath.Join(d.dataDir, "cache")
	env["RENOVATE_REPOSITORY_CACHE"] = "enabled"

	platform, endpoint := utils.GetPlatformAndEndpoint(cj.Model.Spec.Provider)
	env["RENOVATE_PLATFORM"] = platform
	env["RENOVATE_ENDPOINT"] = endpoint
	env["RENOVATE_TOKEN"] = cj.Token
	if cj.RenovateConfigPath != "" {
		env["RENOVATE_CONFIG_FILE"] = cj.RenovateConfigPath
	}
	if len(cj.Model.Spec.DiscoveryFilters) > 0 {
		env["RENOVATE_AUTODISCOVER_FILTER"] = strings.Join(cj.Model.Spec.DiscoveryFilters, ",")
	}
	if len(cj.Model.Spec.DiscoverTopics) > 0 {
		env["RENOVATE_AUTODISCOVER_TOPICS"] = strings.Join(cj.Model.Spec.DiscoverTopics, ",")
	}
	for k, v := range cj.Env {
		env[k] = v
	}
	if execOpts != nil {
		if execOpts.Debug {
			env["RENOVATE_LOG_LEVEL"] = "debug"
		}
		if execOpts.DryRun || execOpts.BaseBranch != "" {
			env["RENOVATE_DRY_RUN"] = "full"
		}
		if execOpts.BaseBranch != "" {
			baseBranches, _ := json.Marshal([]string{execOpts.BaseBranch})
			env["RENOVATE_BASE_BRANCH_PATTERNS"] = string(baseBranches)
			env["RENOVATE_BASE_BRANCHES"] = string(baseBranches)
			env["RENOVATE_USE_BASE_BRANCH_CONFIG"] = "merge"
		}
	}
	return env
}

func (d *Dispatcher) logPath(job, project, runID string) string {
	return filepath.Join(d.dataDir, "logs", job, project, runID+".ndjson")
}

func newRunID(prefix, job, project string) string {
	slug := strings.NewReplacer("/", "-", " ", "-").Replace(project)
	return fmt.Sprintf("%s-%s-%s-%d", prefix, job, slug, time.Now().UnixNano())
}
