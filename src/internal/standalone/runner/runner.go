// Package runner launches the Renovate CLI as a local child process for the
// standalone runtime. Each run is its own process group so the whole tree
// (git, package managers, containerbase tool installs) is terminated together;
// results are delivered on a single channel so one goroutine owns all state
// writes.
//
// The child environment is built explicitly by the caller and never inherits
// os.Environ(). This is defence in depth, not isolation: Renovate runs as a
// child of the operator at the same uid — see docs/standalone/README.md.
package runner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"sync"
	"syscall"
	"time"

	api "renovate-operator/api/v1alpha1"

	"github.com/go-logr/logr"
)

// Kind distinguishes a repository run from a discovery run.
type Kind string

const (
	KindExecutor  Kind = "executor"
	KindDiscovery Kind = "discovery"
)

// Ref identifies a run.
type Ref struct {
	Namespace string
	Job       string
	Project   string // empty for discovery
	Kind      Kind
	RunID     string
}

// Spec describes one run to start.
type Spec struct {
	Ref     Ref
	Argv    []string          // e.g. ["renovate", "--autodiscover=false", "org/repo"]
	Env     map[string]string // fully explicit; never inherited
	WorkDir string
	Timeout time.Duration
	// LogPath is the NDJSON file the combined stdout/stderr stream is written to.
	LogPath string
}

// Result is the outcome of a finished run.
type Result struct {
	Ref      Ref
	Status   api.RenovateProjectStatus // completed | failed | cancelled
	Reason   string                    // "" | timeout | exit_error | killed
	ExitCode int
	Started  time.Time
	Duration time.Duration
	LogPath  string
	LogBytes int64
}

// Runner launches and supervises Renovate child processes.
type Runner interface {
	Start(ctx context.Context, s Spec) error
	Cancel(runID string) error
	Running() []Ref
	Results() <-chan Result
}

// gracePeriod is how long a process group has to exit after SIGTERM before it
// is SIGKILLed.
var gracePeriod = 20 * time.Second

type localRunner struct {
	logger  logr.Logger
	results chan Result

	mu     sync.Mutex
	active map[string]*handle
}

type handle struct {
	ref    Ref
	pgid   int
	cancel chan struct{}
	once   sync.Once
}

// New returns a Runner. resultsBuffer sizes the results channel.
func New(logger logr.Logger, resultsBuffer int) Runner {
	if resultsBuffer < 1 {
		resultsBuffer = 1
	}
	return &localRunner{
		logger:  logger,
		results: make(chan Result, resultsBuffer),
		active:  make(map[string]*handle),
	}
}

func (r *localRunner) Results() <-chan Result { return r.results }

func (r *localRunner) Running() []Ref {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Ref, 0, len(r.active))
	for _, h := range r.active {
		out = append(out, h.ref)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].RunID < out[j].RunID })
	return out
}

func (r *localRunner) Cancel(runID string) error {
	r.mu.Lock()
	h, ok := r.active[runID]
	r.mu.Unlock()
	if !ok {
		return fmt.Errorf("run %s is not active", runID)
	}
	h.once.Do(func() { close(h.cancel) })
	return nil
}

func (r *localRunner) Start(ctx context.Context, s Spec) error {
	if len(s.Argv) == 0 {
		return errors.New("runner: empty argv")
	}
	if s.LogPath == "" {
		return errors.New("runner: empty log path")
	}

	logFile, err := os.OpenFile(s.LogPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("runner: creating log file: %w", err)
	}

	cmd := exec.Command(s.Argv[0], s.Argv[1:]...)
	cmd.Dir = s.WorkDir
	cmd.Env = envSlice(s.Env)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	started := time.Now()
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return fmt.Errorf("runner: starting %s: %w", s.Argv[0], err)
	}

	h := &handle{
		ref:    s.Ref,
		pgid:   cmd.Process.Pid, // group leader: pgid == pid
		cancel: make(chan struct{}),
	}
	r.mu.Lock()
	r.active[s.Ref.RunID] = h
	r.mu.Unlock()

	go r.supervise(ctx, cmd, logFile, h, s, started)
	return nil
}

func (r *localRunner) supervise(ctx context.Context, cmd *exec.Cmd, logFile *os.File, h *handle, s Spec, started time.Time) {
	waitErr := make(chan error, 1)
	go func() { waitErr <- cmd.Wait() }()

	var timer *time.Timer
	var timeout <-chan time.Time
	if s.Timeout > 0 {
		timer = time.NewTimer(s.Timeout)
		timeout = timer.C
		defer timer.Stop()
	}

	reason := ""
	select {
	case err := <-waitErr:
		reason = classifyExit(err)
	case <-timeout:
		reason = "timeout"
		r.terminate(h.pgid, waitErr)
	case <-h.cancel:
		reason = "killed"
		r.terminate(h.pgid, waitErr)
	case <-ctx.Done():
		reason = "killed"
		r.terminate(h.pgid, waitErr)
	}

	exitCode := 0
	if cmd.ProcessState != nil {
		exitCode = cmd.ProcessState.ExitCode()
	}

	_ = logFile.Sync()
	_ = logFile.Close()
	var logBytes int64
	if fi, err := os.Stat(s.LogPath); err == nil {
		logBytes = fi.Size()
	}

	status := api.JobStatusCompleted
	switch reason {
	case "killed":
		status = api.JobStatusCancelled
	case "timeout", "exit_error":
		status = api.JobStatusFailed
	}

	r.mu.Lock()
	delete(r.active, s.Ref.RunID)
	r.mu.Unlock()

	r.results <- Result{
		Ref:      s.Ref,
		Status:   status,
		Reason:   reason,
		ExitCode: exitCode,
		Started:  started,
		Duration: time.Since(started),
		LogPath:  s.LogPath,
		LogBytes: logBytes,
	}
}

// terminate SIGTERMs the whole process group, then SIGKILLs it if it has not
// exited within the grace period.
func (r *localRunner) terminate(pgid int, waitErr <-chan error) {
	_ = syscall.Kill(-pgid, syscall.SIGTERM)
	select {
	case <-waitErr:
		return
	case <-time.After(gracePeriod):
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
		<-waitErr
	}
}

func classifyExit(err error) string {
	if err == nil {
		return ""
	}
	return "exit_error"
}

func envSlice(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k, v := range m {
		out = append(out, k+"="+v)
	}
	sort.Strings(out)
	return out
}
