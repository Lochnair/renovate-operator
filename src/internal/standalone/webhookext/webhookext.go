// Package webhookext adds the two standalone-only pieces of webhook handling
// that sit in front of the unchanged upstream receivers:
//
//   - KnownRepoFilter: a cheap firehose filter for the Gitea SYSTEM webhook,
//     which delivers every event for the whole instance. Unmanaged repositories
//     get a successful "ignored" response instead of an upstream 404.
//   - PushHandler: a default-branch push trigger. Renovate's own renovate/*
//     pushes fail the ref check; automerge commits by the bot fail the sender
//     check; everything else schedules the repository at priority 1.
//
// Upstream webhook/gitea.go and webhook/resolver.go are not modified.
package webhookext

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"

	api "renovate-operator/api/v1alpha1"
	crdmanager "renovate-operator/internal/crdManager"
	"renovate-operator/internal/types"
	"renovate-operator/metricStore"

	"github.com/go-logr/logr"
)

const provider = "gitea"

// Store is the store surface the standalone webhook pieces need. The SQLite
// store satisfies it.
type Store interface {
	IsManagedProject(project string) bool
	ListRenovateJobsFull(ctx context.Context) ([]api.RenovateJob, error)
	ListEffectiveRenovateJobsFull(ctx context.Context) ([]api.RenovateJob, error)
	GetProjectsForRenovateJob(ctx context.Context, job crdmanager.RenovateJobIdentifier) ([]crdmanager.RenovateProjectStatus, error)
	UpdateProjectStatus(ctx context.Context, project string, job crdmanager.RenovateJobIdentifier, status *types.RenovateStatusUpdate) error
	IsWebhookTokenValid(ctx context.Context, job crdmanager.RenovateJobIdentifier, token string) (bool, error)
	IsWebhookSignatureValid(ctx context.Context, job crdmanager.RenovateJobIdentifier, signature string, body []byte) (bool, error)
	IsWebhookStandardSignatureValid(ctx context.Context, job crdmanager.RenovateJobIdentifier, msgID, timestamp, signature string, body []byte) (bool, error)
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

// KnownRepoFilter reads the request body once, extracts repository.full_name,
// and forwards to inner only when the repository is managed. Unmanaged
// repositories get 200 + {"message":"event ignored"}. The original body bytes
// are restored intact for downstream HMAC verification.
func KnownRepoFilter(store Store, logger logr.Logger, inner http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if err != nil {
			metricStore.IncWebhookRequest(r.Context(), provider, "rejected")
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to read request body"})
			return
		}

		var peek struct {
			Repository struct {
				FullName string `json:"full_name"`
			} `json:"repository"`
		}
		_ = json.Unmarshal(body, &peek)

		if peek.Repository.FullName == "" || !store.IsManagedProject(peek.Repository.FullName) {
			metricStore.IncWebhookRequest(r.Context(), provider, "ignored")
			logger.V(1).Info("ignoring webhook for unmanaged repository", "repository", peek.Repository.FullName)
			writeJSON(w, http.StatusOK, map[string]string{
				"message": "event ignored",
				"reason":  "repository not managed",
			})
			return
		}

		r.Body = io.NopCloser(bytes.NewReader(body))
		r.ContentLength = int64(len(body))
		inner.ServeHTTP(w, r)
	})
}
