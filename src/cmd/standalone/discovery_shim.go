package main

import (
	"context"

	api "renovate-operator/api/v1alpha1"
	crdmanager "renovate-operator/internal/crdManager"
	"renovate-operator/internal/renovate"
	standaloneexec "renovate-operator/internal/standalone/exec"

	batchv1 "k8s.io/api/batch/v1"
)

// discoveryShim adapts the standalone dispatcher to renovate.DiscoveryAgent so
// the unchanged UI can trigger discovery and read its status. The Kubernetes
// Job-shaped ProcessDiscoveryJobResult is a no-op: the dispatcher processes
// discovery results itself off the runner's result channel.
type discoveryShim struct {
	d *standaloneexec.Dispatcher
}

var _ renovate.DiscoveryAgent = discoveryShim{}

func key(ns, name string) string { return name + "-" + ns }

func (s discoveryShim) CreateDiscoveryJob(ctx context.Context, job api.RenovateJob, opts renovate.DiscoveryJobOptions) (string, error) {
	if job.Spec.Suspend != nil && *job.Spec.Suspend {
		return "", renovate.ErrRenovateJobSuspended
	}
	return "", s.d.TriggerDiscovery(ctx, key(job.Namespace, job.Name), opts.TriggerAllProjects)
}

func (s discoveryShim) GetDiscoveryJobStatus(_ context.Context, job *api.RenovateJob) (api.RenovateProjectStatus, error) {
	if s.d.DiscoveryInFlight(key(job.Namespace, job.Name)) {
		return api.JobStatusRunning, nil
	}
	return api.JobStatusCompleted, nil
}

func (s discoveryShim) ProcessDiscoveryJobResult(_ context.Context, _ *batchv1.Job, _ crdmanager.RenovateJobIdentifier) error {
	return nil
}
