// Package config loads the standalone runtime's YAML configuration and converts
// it into the shared api.RenovateJob model plus the standalone-only runtime data
// (resolved credentials, config-file paths, push-trigger settings) that has no
// place in the Kubernetes spec.
//
// The standalone schema is deliberately NOT the CRD spec: roughly two thirds of
// RenovateJobSpec describes a pod (resources, scheduling, volumes, security
// context) and is meaningless without Kubernetes. Those fields are rejected with
// a named error rather than silently ignored.
package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	api "renovate-operator/api/v1alpha1"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"
)

// Config is the fully resolved standalone runtime configuration.
//
// Process/server settings (ports, base path, webhook base URL, whether the
// webhook receiver is enabled) are NOT part of this file — they are process
// environment variables, as documented in docs/standalone/README.md. Only the
// per-job configuration and the data directory live in the YAML.
type Config struct {
	DataDir   string
	Namespace string
	Jobs      []Job
}

// Job bundles the shared api.RenovateJob model with standalone-only runtime data.
type Job struct {
	// Model is the shared in-process model. Pod-shaped fields are left zero.
	Model api.RenovateJob

	// Token is the resolved platform API token (from fromEnv/fromFile).
	Token string
	// WebhookSecrets are the resolved shared webhook signing secrets. A single
	// configured value may carry several comma-separated secrets.
	WebhookSecrets []string

	// RenovateConfigInline is the inline Renovate configuration to be
	// materialized under DataDir at startup; empty when a file path is given.
	RenovateConfigInline string
	// RenovateConfigFile is a user-provided Renovate config file path; empty
	// when inline configuration is used.
	RenovateConfigFile string
	// RenovateConfigJS marks the config as JavaScript (explicit opt-in). JSON
	// is the standalone default.
	RenovateConfigJS bool
	// RenovateConfigPath is the absolute path the runner passes as
	// RENOVATE_CONFIG_FILE, or empty when no config file is configured.
	RenovateConfigPath string

	// Env is the per-job extra environment, with ${VAR} references expanded.
	Env map[string]string

	// TriggerOnBaseBranchPush enables the standalone default-branch push handler.
	TriggerOnBaseBranchPush bool
	// IgnorePushSenders are sender logins whose default-branch pushes are
	// ignored. Empty means auto-detect the token's own account at startup.
	IgnorePushSenders []string
	// WebhookSyncEnabled requests per-repository webhook sync (not implemented
	// in this slice; the store returns an unsupported error).
	WebhookSyncEnabled bool
}

// Fullname mirrors api.RenovateJob.Fullname for map keys.
func (j Job) Fullname() string { return j.Model.Fullname() }

// --- YAML schema ---

type yamlRoot struct {
	DataDir   string    `json:"dataDir"`
	Namespace string    `json:"namespace"`
	Jobs      []yamlJob `json:"jobs"`
}

type yamlJob struct {
	Name             string             `json:"name"`
	Schedule         string             `json:"schedule"`
	Parallelism      int32              `json:"parallelism"`
	Provider         yamlProvider       `json:"provider"`
	Token            yamlSecretSource   `json:"token"`
	DiscoveryFilters []string           `json:"discoveryFilters"`
	DiscoverTopics   []string           `json:"discoverTopics"`
	SkipForks        bool               `json:"skipForks"`
	RenovateConfig   yamlRenovateConfig `json:"renovateConfig"`
	Env              map[string]string  `json:"env"`
	Webhook          yamlWebhook        `json:"webhook"`
	Access           *yamlAccess        `json:"access"`
}

type yamlProvider struct {
	Name           string `json:"name"`
	Endpoint       string `json:"endpoint"`
	PublicEndpoint string `json:"publicEndpoint"`
}

type yamlSecretSource struct {
	FromEnv  string `json:"fromEnv"`
	FromFile string `json:"fromFile"`
}

type yamlRenovateConfig struct {
	Inline string `json:"inline"`
	File   string `json:"file"`
	JS     bool   `json:"js"`
}

type yamlWebhook struct {
	Enabled                 bool             `json:"enabled"`
	Secret                  yamlSecretSource `json:"secret"`
	Sync                    yamlWebhookSync  `json:"sync"`
	TriggerOnBaseBranchPush bool             `json:"triggerOnBaseBranchPush"`
	IgnorePushSenders       []string         `json:"ignorePushSenders"`
}

type yamlWebhookSync struct {
	Enabled bool `json:"enabled"`
}

type yamlAccess struct {
	ReaderGroups      []string `json:"readerGroups"`
	AdminGroups       []string `json:"adminGroups"`
	ReaderUsers       []string `json:"readerUsers"`
	AdminUsers        []string `json:"adminUsers"`
	AnonymousRead     *bool    `json:"anonymousRead"`
	AnonymousReadLogs *bool    `json:"anonymousReadLogs"`
}

// forbiddenJobFields are Kubernetes-only RenovateJob spec fields that have no
// meaning in standalone mode. Presence of any of them is a hard error.
var forbiddenJobFields = map[string]string{
	"image":                     "the standalone runner launches the local renovate CLI, not a pod image",
	"resources":                 "pod resource requests/limits require Kubernetes",
	"nodeSelector":              "pod scheduling requires Kubernetes",
	"affinity":                  "pod scheduling requires Kubernetes",
	"tolerations":               "pod scheduling requires Kubernetes",
	"topologySpreadConstraints": "pod scheduling requires Kubernetes",
	"priorityClassName":         "pod scheduling requires Kubernetes",
	"serviceAccount":            "service accounts require Kubernetes",
	"securityContext":           "pod/container security contexts require Kubernetes",
	"extraVolumes":              "pod volumes require Kubernetes; use dataDir and env instead",
	"extraVolumeMounts":         "pod volumes require Kubernetes; use dataDir and env instead",
	"imagePullSecrets":          "image pull secrets require Kubernetes",
	"dnsPolicy":                 "pod DNS policy requires Kubernetes",
	"runtimeClassName":          "pod runtime classes require Kubernetes",
	"scratchVolume":             "the scratch directory is dataDir/runs in standalone mode",
	"githubAppReference":        "GitHub App secret mounting is not supported in this slice; use token.fromEnv/fromFile",
	"secretRef":                 "Kubernetes Secret references are not available; use token.fromEnv/fromFile",
	"metadata":                  "pod metadata requires Kubernetes",
	"allowedGroups":             "deprecated Kubernetes field; use access.adminGroups",
	"extraEnv":                  "use env: (a map) instead",
	"extraEnvFrom":              "envFrom sources require Kubernetes; use env:",
}

// Load reads, validates and resolves the standalone configuration at path.
// webhookBaseURL is the process-env WEBHOOK_BASE_URL, threaded in because the
// per-job webhook advertises it but it is a process setting, not a file field.
func Load(path, webhookBaseURL string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading standalone config %s: %w", path, err)
	}
	return Parse(data, webhookBaseURL)
}

// Parse validates and resolves standalone configuration from raw YAML bytes.
func Parse(data []byte, webhookBaseURL string) (*Config, error) {
	if err := rejectForbiddenFields(data); err != nil {
		return nil, err
	}

	var root yamlRoot
	if err := yaml.UnmarshalStrict(data, &root); err != nil {
		return nil, fmt.Errorf("parsing standalone config: %w", err)
	}

	cfg := &Config{
		DataDir:   firstNonEmpty(root.DataDir, "/data"),
		Namespace: firstNonEmpty(root.Namespace, "standalone"),
	}
	webhookBaseURL = strings.TrimSuffix(webhookBaseURL, "/")

	if !filepath.IsAbs(cfg.DataDir) {
		return nil, fmt.Errorf("dataDir must be an absolute path, got %q", cfg.DataDir)
	}
	if len(root.Jobs) == 0 {
		return nil, fmt.Errorf("at least one job must be configured")
	}

	seen := make(map[string]struct{}, len(root.Jobs))
	for i := range root.Jobs {
		job, err := buildJob(cfg, root.Jobs[i], webhookBaseURL)
		if err != nil {
			return nil, fmt.Errorf("jobs[%d] (%q): %w", i, root.Jobs[i].Name, err)
		}
		if _, dup := seen[job.Model.Name]; dup {
			return nil, fmt.Errorf("jobs[%d]: duplicate job name %q", i, job.Model.Name)
		}
		seen[job.Model.Name] = struct{}{}
		cfg.Jobs = append(cfg.Jobs, job)
	}

	return cfg, nil
}

func buildJob(cfg *Config, y yamlJob, webhookBaseURL string) (Job, error) {
	if y.Name == "" {
		return Job{}, fmt.Errorf("name is required")
	}
	if strings.ContainsAny(y.Name, "/ \t") {
		return Job{}, fmt.Errorf("name %q must not contain whitespace or '/'", y.Name)
	}
	if y.Schedule == "" {
		return Job{}, fmt.Errorf("schedule is required")
	}
	if y.Provider.Name == "" {
		return Job{}, fmt.Errorf("provider.name is required")
	}
	if y.Provider.Endpoint == "" {
		return Job{}, fmt.Errorf("provider.endpoint is required in standalone mode (used as RENOVATE_ENDPOINT)")
	}

	token, err := resolveSecret(y.Token, "token")
	if err != nil {
		return Job{}, err
	}
	if token == "" {
		return Job{}, fmt.Errorf("token.fromEnv or token.fromFile must be set")
	}

	var webhookSecrets []string
	if y.Webhook.Secret.FromEnv != "" || y.Webhook.Secret.FromFile != "" {
		raw, err := resolveSecret(y.Webhook.Secret, "webhook.secret")
		if err != nil {
			return Job{}, err
		}
		webhookSecrets = splitSecrets(raw)
	}
	if y.Webhook.Enabled && len(webhookSecrets) == 0 {
		return Job{}, fmt.Errorf("webhook.enabled is true but no webhook.secret is configured: the standalone webhook receiver requires authentication (set webhook.secret.fromEnv or webhook.secret.fromFile)")
	}

	parallelism := y.Parallelism
	if parallelism <= 0 {
		parallelism = 1
	}

	// Renovate config file: at most one source; JSON is the default format.
	if y.RenovateConfig.Inline != "" && y.RenovateConfig.File != "" {
		return Job{}, fmt.Errorf("renovateConfig: set only one of inline or file")
	}
	renovateConfigPath := ""
	ext := ".json"
	if y.RenovateConfig.JS {
		ext = ".js"
	}
	switch {
	case y.RenovateConfig.File != "":
		// The path is passed verbatim to the Renovate child as
		// RENOVATE_CONFIG_FILE; require it to be absolute so it does not resolve
		// against the child's per-run working directory.
		if !filepath.IsAbs(y.RenovateConfig.File) {
			return Job{}, fmt.Errorf("renovateConfig.file must be an absolute path, got %q", y.RenovateConfig.File)
		}
		switch strings.ToLower(filepath.Ext(y.RenovateConfig.File)) {
		case ".js", ".cjs", ".mjs":
			if !y.RenovateConfig.JS {
				return Job{}, fmt.Errorf("renovateConfig.file %q is a JavaScript config; set renovateConfig.js: true to opt in", y.RenovateConfig.File)
			}
		}
		renovateConfigPath = y.RenovateConfig.File
	case y.RenovateConfig.Inline != "":
		renovateConfigPath = filepath.Join(cfg.DataDir, "config", y.Name+ext)
	case y.RenovateConfig.JS:
		return Job{}, fmt.Errorf("renovateConfig.js is set but no inline or file configuration is provided")
	}

	env := make(map[string]string, len(y.Env))
	for k, v := range y.Env {
		env[k] = os.Expand(v, os.Getenv)
	}

	spec := api.RenovateJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:      y.Name,
			Namespace: cfg.Namespace,
		},
		Spec: api.RenovateJobSpec{
			Schedule: y.Schedule,
			Provider: &api.RenovateProvider{
				Name:           y.Provider.Name,
				Endpoint:       y.Provider.Endpoint,
				PublicEndpoint: y.Provider.PublicEndpoint,
			},
			DiscoveryFilters: y.DiscoveryFilters,
			DiscoverTopics:   y.DiscoverTopics,
			SkipForks:        &y.SkipForks,
			Parallelism:      parallelism,
		},
	}

	if y.RenovateConfig.Inline != "" {
		spec.Spec.RenovateConfig = &api.RenovateJobConfig{
			Inline:   y.RenovateConfig.Inline,
			FileName: y.Name + ext,
		}
	}

	if y.Webhook.Enabled {
		spec.Spec.Webhook = &api.RenovateWebhook{
			Enabled: true,
			BaseURL: webhookBaseURL,
		}
		if len(webhookSecrets) > 0 {
			// SecretRef stays nil: the standalone store validates against the
			// resolved secrets it is given, keyed by job identity.
			spec.Spec.Webhook.Authentication = &api.RenovateWebhookAuth{Enabled: true}
		}
		if y.Webhook.Sync.Enabled {
			spec.Spec.Webhook.Sync = &api.RenovateWebhookSync{Enabled: true}
		}
	}

	if y.Access != nil {
		spec.Spec.Access = &api.RenovateJobAccess{
			ReaderGroups:      y.Access.ReaderGroups,
			AdminGroups:       y.Access.AdminGroups,
			ReaderUsers:       y.Access.ReaderUsers,
			AdminUsers:        y.Access.AdminUsers,
			AnonymousRead:     y.Access.AnonymousRead,
			AnonymousReadLogs: y.Access.AnonymousReadLogs,
		}
	}

	return Job{
		Model:                   spec,
		Token:                   token,
		WebhookSecrets:          webhookSecrets,
		RenovateConfigInline:    y.RenovateConfig.Inline,
		RenovateConfigFile:      y.RenovateConfig.File,
		RenovateConfigJS:        y.RenovateConfig.JS,
		RenovateConfigPath:      renovateConfigPath,
		Env:                     env,
		TriggerOnBaseBranchPush: y.Webhook.Enabled && y.Webhook.TriggerOnBaseBranchPush,
		IgnorePushSenders:       y.Webhook.IgnorePushSenders,
		WebhookSyncEnabled:      y.Webhook.Enabled && y.Webhook.Sync.Enabled,
	}, nil
}

func rejectForbiddenFields(data []byte) error {
	var probe struct {
		Jobs []map[string]any `json:"jobs"`
	}
	// Non-strict: we only want to inspect the raw job maps here.
	if err := yaml.Unmarshal(data, &probe); err != nil {
		return fmt.Errorf("parsing standalone config: %w", err)
	}
	for i, jm := range probe.Jobs {
		for k := range jm {
			if reason, bad := forbiddenJobFields[k]; bad {
				return fmt.Errorf("jobs[%d]: field %q is a Kubernetes-only setting and is not supported in standalone mode (%s)", i, k, reason)
			}
		}
	}
	return nil
}

func resolveSecret(s yamlSecretSource, what string) (string, error) {
	switch {
	case s.FromEnv != "" && s.FromFile != "":
		return "", fmt.Errorf("%s: set only one of fromEnv or fromFile", what)
	case s.FromEnv != "":
		v := strings.TrimSpace(os.Getenv(s.FromEnv))
		if v == "" {
			return "", fmt.Errorf("%s: environment variable %q is empty or unset", what, s.FromEnv)
		}
		return v, nil
	case s.FromFile != "":
		b, err := os.ReadFile(s.FromFile)
		if err != nil {
			return "", fmt.Errorf("%s: reading %s: %w", what, s.FromFile, err)
		}
		v := strings.TrimSpace(string(b))
		if v == "" {
			return "", fmt.Errorf("%s: file %s is empty", what, s.FromFile)
		}
		return v, nil
	default:
		return "", nil
	}
}

func splitSecrets(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func firstNonEmpty(v, fallback string) string {
	if v == "" {
		return fallback
	}
	return v
}
