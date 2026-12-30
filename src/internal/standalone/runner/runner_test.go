package runner

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	api "renovate-operator/api/v1alpha1"

	"github.com/go-logr/logr"
)

func writeScript(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	p := filepath.Join(dir, "fake-renovate")
	if err := os.WriteFile(p, []byte("#!/bin/sh\n"+body), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func run(t *testing.T, r Runner, s Spec) Result {
	t.Helper()
	if err := r.Start(context.Background(), s); err != nil {
		t.Fatalf("Start: %v", err)
	}
	select {
	case res := <-r.Results():
		return res
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for result")
		return Result{}
	}
}

func baseSpec(t *testing.T, script string) Spec {
	return Spec{
		Ref:     Ref{Namespace: "standalone", Job: "gitea", Project: "org/a", Kind: KindExecutor, RunID: "r1"},
		Argv:    []string{script},
		Env:     map[string]string{"PATH": os.Getenv("PATH")},
		WorkDir: t.TempDir(),
		Timeout: 10 * time.Second,
		LogPath: filepath.Join(t.TempDir(), "run.ndjson"),
	}
}

func TestNormalCompletion(t *testing.T) {
	script := writeScript(t, `echo '{"level":30,"msg":"Repository finished"}'; exit 0`)
	res := run(t, New(logr.Discard(), 4), baseSpec(t, script))
	if res.Status != api.JobStatusCompleted || res.Reason != "" || res.ExitCode != 0 {
		t.Fatalf("result = %+v", res)
	}
	data, _ := os.ReadFile(res.LogPath)
	if !strings.Contains(string(data), "Repository finished") {
		t.Fatalf("log not captured: %q", data)
	}
	if res.LogBytes == 0 {
		t.Fatal("LogBytes not recorded")
	}
}

func TestNonZeroExit(t *testing.T) {
	script := writeScript(t, `echo boom >&2; exit 3`)
	res := run(t, New(logr.Discard(), 4), baseSpec(t, script))
	if res.Status != api.JobStatusFailed || res.Reason != "exit_error" || res.ExitCode != 3 {
		t.Fatalf("result = %+v", res)
	}
}

func TestTimeout(t *testing.T) {
	old := gracePeriod
	gracePeriod = 500 * time.Millisecond
	defer func() { gracePeriod = old }()

	script := writeScript(t, `sleep 30`)
	s := baseSpec(t, script)
	s.Timeout = 300 * time.Millisecond
	res := run(t, New(logr.Discard(), 4), s)
	if res.Status != api.JobStatusFailed || res.Reason != "timeout" {
		t.Fatalf("result = %+v", res)
	}
}

func TestProcessGroupTerminationKillsGrandchild(t *testing.T) {
	old := gracePeriod
	gracePeriod = 500 * time.Millisecond
	defer func() { gracePeriod = old }()

	// Spawn a grandchild that outlives the direct child unless the whole group
	// is signalled.
	script := writeScript(t, `sh -c 'sleep 60' & echo "grandchild=$!"; sleep 60`)
	s := baseSpec(t, script)
	s.Timeout = 0

	r := New(logr.Discard(), 4)
	if err := r.Start(context.Background(), s); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// Wait for the grandchild pid to appear in the log.
	var gpid int
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		data, _ := os.ReadFile(s.LogPath)
		if i := strings.Index(string(data), "grandchild="); i >= 0 {
			rest := string(data)[i+len("grandchild="):]
			rest = strings.TrimSpace(strings.SplitN(rest, "\n", 2)[0])
			gpid, _ = strconv.Atoi(rest)
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if gpid == 0 {
		t.Fatal("did not capture grandchild pid")
	}

	if err := r.Cancel("r1"); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	res := <-r.Results()
	if res.Status != api.JobStatusCancelled || res.Reason != "killed" {
		t.Fatalf("result = %+v", res)
	}

	// Grandchild must be gone.
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if syscall.Kill(gpid, 0) == syscall.ESRCH {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("grandchild pid %d survived process-group termination", gpid)
}

func TestRunningTracksActive(t *testing.T) {
	script := writeScript(t, `sleep 1`)
	r := New(logr.Discard(), 4)
	s := baseSpec(t, script)
	if err := r.Start(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	if got := r.Running(); len(got) != 1 || got[0].RunID != "r1" {
		t.Fatalf("Running() = %+v", got)
	}
	<-r.Results()
	if got := r.Running(); len(got) != 0 {
		t.Fatalf("Running() after completion = %+v", got)
	}
}
