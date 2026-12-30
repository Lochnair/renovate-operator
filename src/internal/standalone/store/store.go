// Package store implements crdManager.RenovateJobManager over SQLite for the
// standalone runtime. Configured Renovate jobs live in memory and come from the
// YAML config (the file is the source of truth); per-project state, priorities,
// run metadata and log-file pointers are persisted in SQLite.
//
// All project state transitions go through utils.GetUpdateStatusForProject, the
// same state machine the Kubernetes backend uses, so behaviour stays identical.
package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	api "renovate-operator/api/v1alpha1"
	"renovate-operator/gitProviderClients"
	standaloneconfig "renovate-operator/internal/standalone/config"
	"renovate-operator/metricStore"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	_ "modernc.org/sqlite"
)

// ProviderFactory builds a platform client for a job using standalone
// (env/file-sourced) credentials. Optional: when nil, fork filtering and webhook
// sync are skipped.
type ProviderFactory interface {
	NewClient(ctx context.Context, job *api.RenovateJob) (gitProviderClients.GitProviderClient, error)
}

// jobRecord is the in-memory view of one configured job.
type jobRecord struct {
	job            *api.RenovateJob
	webhookSecrets []string
	// conditions is the live Accepted-condition set; not persisted.
	conditions []metav1.Condition
}

// Options configures a Store.
type Options struct {
	Logger    logr.Logger
	Providers ProviderFactory
}

// Store is the SQLite-backed RenovateJobManager implementation.
type Store struct {
	db        *sql.DB
	logger    logr.Logger
	providers ProviderFactory

	mu   sync.RWMutex
	jobs map[string]*jobRecord // keyed by "<name>-<namespace>"
	// order preserves configuration order for stable listings.
	order []string
	// knownProjects is an in-memory set of every managed project name, so the
	// system-webhook firehose filter can reject unmanaged repositories without
	// a database query per event.
	knownProjects map[string]struct{}

	// writeMu serializes read-modify-write transactions on the project table.
	writeMu sync.Mutex

	instanceID string
}

// Open creates or opens the SQLite database at dbPath, runs migrations, loads
// the configured jobs into memory, mints a fresh instance ID and recovers any
// runs left marked running by a previous instance.
func Open(ctx context.Context, dbPath string, cfg *standaloneconfig.Config, opts Options) (*Store, error) {
	dsn := fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=foreign_keys(ON)&_txlock=immediate", dbPath)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("opening sqlite database: %w", err)
	}
	// A single connection fully serializes writers and keeps WAL simple; the
	// standalone workload is low-concurrency.
	db.SetMaxOpenConns(1)

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("connecting to sqlite database: %w", err)
	}
	if err := migrate(ctx, db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("migrating sqlite database: %w", err)
	}

	instanceID, err := randomID()
	if err != nil {
		_ = db.Close()
		return nil, err
	}

	s := &Store{
		db:            db,
		logger:        opts.Logger,
		providers:     opts.Providers,
		jobs:          make(map[string]*jobRecord, len(cfg.Jobs)),
		knownProjects: make(map[string]struct{}),
		instanceID:    instanceID,
	}

	for i := range cfg.Jobs {
		j := cfg.Jobs[i]
		key := j.Fullname()
		base := j.Model
		cp := &api.RenovateJob{}
		base.DeepCopyInto(cp)
		s.jobs[key] = &jobRecord{
			job:            cp,
			webhookSecrets: append([]string(nil), j.WebhookSecrets...),
		}
		s.order = append(s.order, key)
	}

	if _, err := db.ExecContext(ctx, `INSERT INTO meta(key,value) VALUES('instance_id',?)
		ON CONFLICT(key) DO UPDATE SET value=excluded.value`, instanceID); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("recording instance id: %w", err)
	}

	if err := s.pruneUnconfiguredJobs(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("pruning state for removed jobs: %w", err)
	}

	if err := s.recoverStaleRuns(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("recovering stale runs: %w", err)
	}

	if err := s.recoverRunningProjects(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("recovering stale running projects: %w", err)
	}

	if err := s.reloadKnownProjects(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("loading known projects: %w", err)
	}

	return s, nil
}

// pruneUnconfiguredJobs deletes persisted project and run rows for any
// (namespace, job) pair that is no longer present in the standalone YAML. The
// config file is the source of truth for which jobs exist; state left behind by
// a removed job would otherwise linger forever, be surfaced by the UI and, via
// knownProjects, keep webhooks flowing for repositories nothing manages.
func (s *Store) pruneUnconfiguredJobs(ctx context.Context) error {
	configured := make(map[[2]string]struct{}, len(s.jobs))
	for _, rec := range s.jobs {
		configured[[2]string{rec.job.Namespace, rec.job.Name}] = struct{}{}
	}

	// Drop per-project metrics for orphaned project rows before deleting them.
	prows, err := s.db.QueryContext(ctx, `SELECT namespace, job, project FROM project`)
	if err != nil {
		return err
	}
	var orphans [][3]string
	for prows.Next() {
		var ns, job, project string
		if err := prows.Scan(&ns, &job, &project); err != nil {
			_ = prows.Close()
			return err
		}
		if _, ok := configured[[2]string{ns, job}]; !ok {
			orphans = append(orphans, [3]string{ns, job, project})
		}
	}
	if err := prows.Err(); err != nil {
		_ = prows.Close()
		return err
	}
	_ = prows.Close()

	removedJobs := map[[2]string]struct{}{}
	for _, o := range orphans {
		metricStore.DeleteProjectMetrics(o[0], o[1], o[2])
		removedJobs[[2]string{o[0], o[1]}] = struct{}{}
	}

	for _, table := range []string{"project", "run"} {
		rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT namespace, job FROM `+table)
		if err != nil {
			return err
		}
		var pairs [][2]string
		for rows.Next() {
			var ns, job string
			if err := rows.Scan(&ns, &job); err != nil {
				_ = rows.Close()
				return err
			}
			pairs = append(pairs, [2]string{ns, job})
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return err
		}
		_ = rows.Close()

		for _, p := range pairs {
			if _, ok := configured[p]; ok {
				continue
			}
			if _, err := s.db.ExecContext(ctx, `DELETE FROM `+table+` WHERE namespace=? AND job=?`, p[0], p[1]); err != nil {
				return err
			}
			removedJobs[p] = struct{}{}
		}
	}
	for p := range removedJobs {
		s.logger.Info("removed persisted state for a job no longer in the config", "namespace", p[0], "job", p[1])
	}
	return nil
}

// reloadKnownProjects rebuilds the in-memory managed-project set: the projects
// the system-webhook firehose filter is willing to forward. That is repositories
// owned by a currently-configured job whose webhook receiver is enabled — repos
// that belong only to webhook-disabled jobs, or to jobs that have been removed
// from the config, are deliberately excluded.
func (s *Store) reloadKnownProjects(ctx context.Context) error {
	s.mu.RLock()
	webhookJobs := make(map[[2]string]struct{}, len(s.jobs))
	for _, rec := range s.jobs {
		wh := rec.job.Spec.Webhook
		if wh == nil || !wh.Enabled {
			continue
		}
		// The system-webhook firehose filter only sits on the Gitea route and
		// peeks a Gitea-shaped payload; scope the known set to Gitea jobs so a
		// webhook-enabled job on another platform never populates it.
		if p := rec.job.Spec.Provider; p == nil || !strings.EqualFold(p.Name, "gitea") {
			continue
		}
		webhookJobs[[2]string{rec.job.Namespace, rec.job.Name}] = struct{}{}
	}
	s.mu.RUnlock()

	set := make(map[string]struct{})
	if len(webhookJobs) > 0 {
		rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT namespace, job, project FROM project`)
		if err != nil {
			return err
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var ns, job, p string
			if err := rows.Scan(&ns, &job, &p); err != nil {
				return err
			}
			if _, ok := webhookJobs[[2]string{ns, job}]; ok {
				set[p] = struct{}{}
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
	}

	s.mu.Lock()
	s.knownProjects = set
	s.mu.Unlock()
	return nil
}

// IsManagedProject reports whether project belongs to a configured,
// webhook-enabled job — i.e. whether a system-webhook event for it should be
// forwarded to the upstream receivers. The lookup is a single in-memory map read.
func (s *Store) IsManagedProject(project string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.knownProjects[project]
	return ok
}

// Close releases the database handle.
func (s *Store) Close() error { return s.db.Close() }

// InstanceID returns the ID minted for this process, recorded on every run.
func (s *Store) InstanceID() string { return s.instanceID }

// DeepCopy on api.RenovateJob is a pointer method; add a small helper here.
func (s *Store) jobByID(name, namespace string) (*jobRecord, bool) {
	rec, ok := s.jobs[name+"-"+namespace]
	return rec, ok
}

var errJobNotFound = errors.New("renovate job not found")

func randomID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generating random id: %w", err)
	}
	return hex.EncodeToString(b), nil
}

func nowMillis() int64 { return time.Now().UnixMilli() }
