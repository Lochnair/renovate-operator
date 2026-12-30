package webhookext

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	api "renovate-operator/api/v1alpha1"
	crdmanager "renovate-operator/internal/crdManager"
	"renovate-operator/internal/types"
	"renovate-operator/metricStore"
	"renovate-operator/webhook"

	"github.com/go-logr/logr"
)

// PushConfig is the per-job base-branch push configuration.
type PushConfig struct {
	// Enabled reflects webhook.triggerOnBaseBranchPush.
	Enabled bool
	// IgnoreSenders are sender logins whose default-branch pushes are ignored
	// (the bot's own account, plus any configured overrides).
	IgnoreSenders map[string]struct{}
}

// PushHandler is the standalone-only Gitea default-branch push receiver.
type PushHandler struct {
	store    Store
	logger   logr.Logger
	pushJobs map[string]PushConfig // keyed by "<name>-<namespace>"
}

// NewPushHandler builds the push handler. pushJobs is keyed by "<name>-<namespace>".
func NewPushHandler(store Store, logger logr.Logger, pushJobs map[string]PushConfig) *PushHandler {
	return &PushHandler{store: store, logger: logger, pushJobs: pushJobs}
}

type pushEvent struct {
	Ref        string `json:"ref"`
	Repository struct {
		FullName      string `json:"full_name"`
		DefaultBranch string `json:"default_branch"`
	} `json:"repository"`
	Sender struct {
		Login    string `json:"login"`
		Username string `json:"username"`
	} `json:"sender"`
}

func (h *PushHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	body, err := io.ReadAll(r.Body)
	if err != nil {
		metricStore.IncWebhookRequest(ctx, provider, "rejected")
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to read request body"})
		return
	}

	var ev pushEvent
	if err := json.Unmarshal(body, &ev); err != nil || ev.Repository.FullName == "" {
		metricStore.IncWebhookRequest(ctx, provider, "rejected")
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "failed to decode push payload"})
		return
	}
	project := ev.Repository.FullName

	// Renovate's own renovate/* branch updates target other refs and are
	// filtered out here without any authentication or lookup.
	if ev.Repository.DefaultBranch == "" || ev.Ref != "refs/heads/"+ev.Repository.DefaultBranch {
		h.ignore(ctx, w, "push is not to the default branch")
		return
	}

	checker := authCheckerFromRequest(r, body, h.store)
	jobID, _, err := webhook.FindAndAuthenticateJob(ctx, h.store, "", "", project, checker)
	if err != nil {
		switch {
		case errors.Is(err, webhook.ErrNoMatchingJob):
			// Firehose: a push for a repo no job manages is a deliberate no-op.
			h.ignore(ctx, w, "repository not managed")
		case errors.Is(err, webhook.ErrAuthenticationFailed):
			metricStore.IncWebhookRequest(ctx, provider, "rejected")
			metricStore.IncWebhookAuthFailure(ctx, provider, "auth_failed")
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		default:
			metricStore.IncWebhookRequest(ctx, provider, "rejected")
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal server error"})
		}
		return
	}

	cfg := h.pushJobs[jobID.Name+"-"+jobID.Namespace]
	if !cfg.Enabled {
		h.ignore(ctx, w, "base-branch push triggering is disabled for this job")
		return
	}
	sender := ev.Sender.Login
	if sender == "" {
		sender = ev.Sender.Username
	}
	if _, ignored := cfg.IgnoreSenders[strings.ToLower(sender)]; ignored {
		h.ignore(ctx, w, "push sender is on the ignore list")
		return
	}

	if err := h.store.UpdateProjectStatus(ctx, project, jobID, &types.RenovateStatusUpdate{
		Status:   api.JobStatusScheduled,
		Priority: 1,
	}); err != nil {
		if errors.Is(err, crdmanager.ErrProjectNotFound) {
			h.ignore(ctx, w, "repository not managed")
			return
		}
		metricStore.IncWebhookRequest(ctx, provider, "rejected")
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to process webhook"})
		return
	}

	metricStore.IncWebhookRequest(ctx, provider, "accepted")
	h.logger.Info("default-branch push scheduled renovate run", "repository", project, "job", jobID.Name, "sender", sender)
	writeJSON(w, http.StatusAccepted, map[string]string{"message": "renovate job scheduled", "repository": project})
}

func (h *PushHandler) ignore(ctx context.Context, w http.ResponseWriter, reason string) {
	metricStore.IncWebhookRequest(ctx, provider, "ignored")
	writeJSON(w, http.StatusOK, map[string]string{"message": "event ignored", "reason": reason})
}

// authCheckerFromRequest is a copy of webhook.buildAuthCheckerFromRequest
// (webhook/resolver.go), which is unexported. It extracts a webhook credential
// from the request headers and returns a checker that validates it against a
// specific job. Gitea sends X-Gitea-Signature (HMAC-SHA256) and also exposes
// GitHub-compatible headers.
func authCheckerFromRequest(r *http.Request, body []byte, v credentialValidator) webhook.AuthChecker {
	if sig := r.Header.Get("Webhook-Signature"); sig != "" {
		msgID := r.Header.Get("Webhook-Id")
		timestamp := r.Header.Get("Webhook-Timestamp")
		return func(ctx context.Context, jobID crdmanager.RenovateJobIdentifier) (bool, error) {
			return v.IsWebhookStandardSignatureValid(ctx, jobID, msgID, timestamp, sig, body)
		}
	}

	authHeader := r.Header.Get("Authorization")
	if authHeader == "" {
		authHeader = r.Header.Get("X-Gitlab-Token")
	}
	if authHeader != "" {
		token := authHeader
		if strings.HasPrefix(authHeader, "Bearer ") {
			token = strings.TrimSpace(strings.SplitN(authHeader, " ", 2)[1])
		}
		return func(ctx context.Context, jobID crdmanager.RenovateJobIdentifier) (bool, error) {
			return v.IsWebhookTokenValid(ctx, jobID, token)
		}
	}

	signature := firstNonEmptyHeader(r,
		"X-Hub-Signature-256", "X-Hub-Signature", "X-Forgejo-Signature", "X-Gitea-Signature")
	if signature != "" {
		return func(ctx context.Context, jobID crdmanager.RenovateJobIdentifier) (bool, error) {
			return v.IsWebhookSignatureValid(ctx, jobID, signature, body)
		}
	}
	return nil
}

type credentialValidator interface {
	IsWebhookTokenValid(ctx context.Context, job crdmanager.RenovateJobIdentifier, token string) (bool, error)
	IsWebhookSignatureValid(ctx context.Context, job crdmanager.RenovateJobIdentifier, signature string, body []byte) (bool, error)
	IsWebhookStandardSignatureValid(ctx context.Context, job crdmanager.RenovateJobIdentifier, msgID, timestamp, signature string, body []byte) (bool, error)
}

func firstNonEmptyHeader(r *http.Request, names ...string) string {
	for _, n := range names {
		if v := r.Header.Get(n); v != "" {
			return v
		}
	}
	return ""
}
