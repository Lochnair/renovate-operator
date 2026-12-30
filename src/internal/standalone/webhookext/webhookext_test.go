package webhookext

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	api "renovate-operator/api/v1alpha1"
	standaloneconfig "renovate-operator/internal/standalone/config"
	"renovate-operator/internal/standalone/store"
	"renovate-operator/webhook"

	"github.com/go-logr/logr"
	"github.com/gorilla/mux"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func newStore(t *testing.T, projects ...string) *store.Store {
	t.Helper()
	dir := t.TempDir()
	cfg := &standaloneconfig.Config{
		DataDir: dir, Namespace: "standalone",
		Jobs: []standaloneconfig.Job{{
			Model: api.RenovateJob{
				ObjectMeta: metav1.ObjectMeta{Name: "gitea", Namespace: "standalone"},
				Spec: api.RenovateJobSpec{
					Parallelism: 2,
					Provider:    &api.RenovateProvider{Name: "gitea", Endpoint: "https://git.example.org"},
					Webhook:     &api.RenovateWebhook{Enabled: true},
				},
			},
		}},
	}
	st, err := store.Open(context.Background(), filepath.Join(dir, "state.db"), cfg, store.Options{Logger: logr.Discard()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if len(projects) > 0 {
		if _, err := st.ReconcileProjects(context.Background(), &cfg.Jobs[0].Model, projects); err != nil {
			t.Fatal(err)
		}
	}
	return st
}

func buildRouter(t *testing.T, st Store, push *PushHandler, inner http.Handler) *mux.Router {
	t.Helper()
	parent := mux.NewRouter()
	RegisterRoutes(parent, inner, push, st, logr.Discard())
	parent.PathPrefix("/").HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ui":true}`))
	})
	return parent
}

func upstreamRouter(st *store.Store) http.Handler {
	inner := mux.NewRouter()
	webhook.RegisterWebhookRoutes(inner, webhook.NewWebookServer(st, nil, logr.Discard()))
	return inner
}

func pushBody(ref, repo, defBranch, sender string) []byte {
	b, _ := json.Marshal(map[string]any{
		"ref": ref,
		"repository": map[string]any{
			"full_name":      repo,
			"default_branch": defBranch,
		},
		"sender": map[string]any{"login": sender},
	})
	return b
}

func do(t *testing.T, h http.Handler, method, path string, headers map[string]string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, bytes.NewReader(body))
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func pushCfg(enabled bool, ignore ...string) map[string]PushConfig {
	set := map[string]struct{}{}
	for _, s := range ignore {
		set[strings.ToLower(s)] = struct{}{}
	}
	return map[string]PushConfig{"gitea-standalone": {Enabled: enabled, IgnoreSenders: set}}
}

func TestPushFilterTable(t *testing.T) {
	st := newStore(t, "org/a")
	push := NewPushHandler(st, logr.Discard(), pushCfg(true, "renovate-bot"))
	router := buildRouter(t, st, push, upstreamRouter(st))
	hdr := map[string]string{"X-Gitea-Event": "push", "Content-Type": "application/json"}

	cases := []struct {
		name       string
		body       []byte
		wantStatus int
	}{
		{"default branch + human", pushBody("refs/heads/main", "org/a", "main", "alice"), http.StatusAccepted},
		{"renovate branch", pushBody("refs/heads/renovate/foo", "org/a", "main", "alice"), http.StatusOK},
		{"default branch + bot", pushBody("refs/heads/main", "org/a", "main", "renovate-bot"), http.StatusOK},
		{"other branch", pushBody("refs/heads/feature", "org/a", "main", "alice"), http.StatusOK},
		{"unmanaged repo", pushBody("refs/heads/main", "org/zzz", "main", "alice"), http.StatusOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := do(t, router, http.MethodPost, "/webhook/v1/gitea", hdr, tc.body)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body %s)", rec.Code, tc.wantStatus, rec.Body.String())
			}
		})
	}
}

func TestRouteComposition(t *testing.T) {
	st := newStore(t, "org/a")
	push := NewPushHandler(st, logr.Discard(), pushCfg(true))
	router := buildRouter(t, st, push, upstreamRouter(st))

	// push -> standalone handler (schedules org/a)
	rec := do(t, router, http.MethodPost, "/webhook/v1/gitea",
		map[string]string{"X-Gitea-Event": "push"},
		pushBody("refs/heads/main", "org/a", "main", "alice"))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("push route: status %d body %s", rec.Code, rec.Body.String())
	}

	// issues -> upstream gitea receiver (which ignores a non-renovate issue)
	issues, _ := json.Marshal(map[string]any{
		"action":     "edited",
		"issue":      map[string]any{"body": "just a normal issue"},
		"repository": map[string]any{"full_name": "org/a"},
	})
	rec = do(t, router, http.MethodPost, "/webhook/v1/gitea",
		map[string]string{"X-Gitea-Event": "issues"}, issues)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "event ignored") {
		t.Fatalf("issues route: status %d body %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "repository not managed") {
		t.Fatal("issues for a managed repo should reach the upstream receiver, not the filter")
	}
}

func TestNonGiteaRoutesBypassFilter(t *testing.T) {
	st := newStore(t, "org/a")
	push := NewPushHandler(st, logr.Discard(), pushCfg(false))

	var reached []string
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached = append(reached, r.URL.Path)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"inner":true}`))
	})
	router := buildRouter(t, st, push, inner)

	// GitLab/Bitbucket payloads have no Gitea-shaped repository.full_name; an
	// unmanaged-looking body on a non-gitea route must still reach inner
	// unfiltered.
	for _, path := range []string{"/webhook/v1/gitlab", "/webhook/v1/github", "/webhook/v1/bitbucket"} {
		rec := do(t, router, http.MethodPost, path,
			map[string]string{"Content-Type": "application/json"},
			[]byte(`{"object_kind":"push","project":{"path_with_namespace":"org/whatever"}}`))
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"inner":true`) {
			t.Fatalf("%s: expected to reach inner unfiltered, got %d %s", path, rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), "repository not managed") {
			t.Fatalf("%s: was filtered by KnownRepoFilter", path)
		}
	}

	// A non-push gitea event for an unmanaged repo IS filtered.
	rec := do(t, router, http.MethodPost, "/webhook/v1/gitea",
		map[string]string{"X-Gitea-Event": "issues"},
		[]byte(`{"repository":{"full_name":"org/unmanaged"}}`))
	if !strings.Contains(rec.Body.String(), "repository not managed") {
		t.Fatalf("gitea non-push route should be filtered, got %s", rec.Body.String())
	}
	for _, p := range reached {
		if p == "/webhook/v1/gitea" {
			t.Fatal("filtered gitea event leaked to inner")
		}
	}
}

func TestUnknownRepoIgnored(t *testing.T) {
	st := newStore(t, "org/a")
	push := NewPushHandler(st, logr.Discard(), pushCfg(true))
	router := buildRouter(t, st, push, upstreamRouter(st))

	issues, _ := json.Marshal(map[string]any{
		"action":     "edited",
		"issue":      map[string]any{"body": "x"},
		"repository": map[string]any{"full_name": "org/unknown"},
	})
	rec := do(t, router, http.MethodPost, "/webhook/v1/gitea",
		map[string]string{"X-Gitea-Event": "issues"}, issues)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "repository not managed") {
		t.Fatalf("unknown repo: status %d body %s", rec.Code, rec.Body.String())
	}
}

func TestKnownRepoFilterReplaysBodyByteIdentical(t *testing.T) {
	st := newStore(t, "org/a")

	var got []byte
	capture := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	})
	filter := KnownRepoFilter(st, logr.Discard(), capture)

	body := []byte(`{"repository":{"full_name":"org/a"},"extra":"  whitespace and \"quotes\" "}`)
	do(t, filter, http.MethodPost, "/webhook/v1/gitea", nil, body)

	if !bytes.Equal(got, body) {
		t.Fatalf("body not replayed byte-identical:\n got %q\nwant %q", got, body)
	}
}
