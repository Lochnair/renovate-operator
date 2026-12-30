// Package provider implements the git-provider factory for the standalone
// runtime using env/file-sourced credentials instead of Kubernetes Secrets, and
// performs the one authenticated call needed to learn the bot account's login
// for base-branch push filtering.
package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	api "renovate-operator/api/v1alpha1"
	"renovate-operator/gitProviderClients"
	"renovate-operator/gitProviderClients/bitbucketProvider"
	"renovate-operator/gitProviderClients/forgejoProvider"
	"renovate-operator/gitProviderClients/giteaProvider"
	"renovate-operator/gitProviderClients/githubProvider"
	"renovate-operator/gitProviderClients/gitlabProvider"
	standaloneconfig "renovate-operator/internal/standalone/config"
	"renovate-operator/internal/telemetry"
	"renovate-operator/internal/utils"
)

// Factory builds platform clients for standalone jobs. It satisfies
// store.ProviderFactory.
type Factory struct {
	tokens map[string]string // keyed by "<name>-<namespace>"
}

// NewFactory indexes the resolved per-job tokens.
func NewFactory(jobs []standaloneconfig.Job) *Factory {
	f := &Factory{tokens: make(map[string]string, len(jobs))}
	for _, j := range jobs {
		f.tokens[j.Fullname()] = j.Token
	}
	return f
}

func httpClient() *http.Client {
	return &http.Client{
		Timeout:   30 * time.Second,
		Transport: telemetry.WrapTransport(http.DefaultTransport),
	}
}

// NewClient returns a GitProviderClient for the job, authenticated with the
// job's resolved standalone token.
func (f *Factory) NewClient(_ context.Context, job *api.RenovateJob) (gitProviderClients.GitProviderClient, error) {
	platform, endpoint := utils.GetPlatformAndEndpoint(job.Spec.Provider)
	if platform == "" {
		return nil, fmt.Errorf("job %q has no provider configured", job.Name)
	}
	token := f.tokens[job.Name+"-"+job.Namespace]
	if token == "" {
		return nil, fmt.Errorf("no token configured for job %q", job.Name)
	}
	return buildClient(platform, endpoint, token)
}

func buildClient(platform, endpoint, token string) (gitProviderClients.GitProviderClient, error) {
	hc := httpClient()
	switch platform {
	case "github":
		return &githubProvider.GitHubClient{Endpoint: endpoint, Token: token, HTTPClient: hc}, nil
	case "gitlab":
		return &gitlabProvider.GitLabClient{Endpoint: endpoint, Token: token, HTTPClient: hc}, nil
	case "gitea":
		return &giteaProvider.GiteaClient{Endpoint: endpoint, Token: token, HTTPClient: hc}, nil
	case "forgejo":
		return &forgejoProvider.ForgejoClient{Endpoint: endpoint, Token: token, HTTPClient: hc}, nil
	case "bitbucket":
		return &bitbucketProvider.BitbucketClient{Endpoint: endpoint, Token: token, HTTPClient: hc}, nil
	default:
		return nil, fmt.Errorf("unsupported platform %q", platform)
	}
}

// DetectBotLogin returns the login of the account the job's token belongs to, so
// base-branch pushes made by the Renovate bot itself can be ignored. Supported
// for Gitea and Forgejo (GET /api/v1/user); other platforms return "".
func DetectBotLogin(ctx context.Context, job standaloneconfig.Job) (string, error) {
	platform, endpoint := utils.GetPlatformAndEndpoint(job.Model.Spec.Provider)
	if platform != "gitea" && platform != "forgejo" {
		return "", nil
	}
	base := strings.TrimSuffix(strings.TrimSuffix(strings.TrimSuffix(endpoint, "/"), "/api/v1"), "/")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/v1/user", nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "token "+job.Token)
	req.Header.Set("Accept", "application/json")

	resp, err := httpClient().Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GET /api/v1/user returned %d", resp.StatusCode)
	}
	var body struct {
		Login string `json:"login"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return "", err
	}
	return body.Login, nil
}
