package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const minimalYAML = `
dataDir: /data
jobs:
  - name: gitea
    schedule: "H * * * *"
    parallelism: 2
    provider:
      name: gitea
      endpoint: https://git.example.org
    token:
      fromEnv: GITEA_TOKEN
    renovateConfig:
      inline: |
        { "extends": ["config:recommended"] }
    webhook:
      enabled: true
      secret:
        fromEnv: WEBHOOK_SECRET
      triggerOnBaseBranchPush: true
`

func TestParseMinimal(t *testing.T) {
	t.Setenv("GITEA_TOKEN", "tok-123")
	t.Setenv("WEBHOOK_SECRET", "s1,s2")

	cfg, err := Parse([]byte(minimalYAML), "https://hooks.example.org")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if cfg.Namespace != "standalone" {
		t.Errorf("namespace = %q, want standalone", cfg.Namespace)
	}
	if len(cfg.Jobs) != 1 {
		t.Fatalf("jobs = %d, want 1", len(cfg.Jobs))
	}
	j := cfg.Jobs[0]
	if j.Token != "tok-123" {
		t.Errorf("token = %q", j.Token)
	}
	if len(j.WebhookSecrets) != 2 || j.WebhookSecrets[0] != "s1" || j.WebhookSecrets[1] != "s2" {
		t.Errorf("webhook secrets = %v", j.WebhookSecrets)
	}
	if !j.TriggerOnBaseBranchPush {
		t.Errorf("expected TriggerOnBaseBranchPush")
	}
	if j.Model.Spec.Parallelism != 2 {
		t.Errorf("parallelism = %d", j.Model.Spec.Parallelism)
	}
	if j.Model.Spec.Webhook == nil || j.Model.Spec.Webhook.Authentication == nil || !j.Model.Spec.Webhook.Authentication.Enabled {
		t.Errorf("webhook auth should be enabled when a secret is configured")
	}
	if j.Model.Spec.Webhook.BaseURL != "https://hooks.example.org" {
		t.Errorf("webhook BaseURL = %q, want the process WEBHOOK_BASE_URL", j.Model.Spec.Webhook.BaseURL)
	}
	wantPath := filepath.Join("/data", "config", "gitea.json")
	if j.RenovateConfigPath != wantPath {
		t.Errorf("RenovateConfigPath = %q, want %q", j.RenovateConfigPath, wantPath)
	}
}

func TestParseRejectsServerYAMLFields(t *testing.T) {
	t.Setenv("GITEA_TOKEN", "tok")
	t.Setenv("WEBHOOK_SECRET", "s")
	for _, block := range []string{
		"server:\n  port: 9000\n",
		"webhookServer:\n  enabled: false\n",
	} {
		y := block + minimalYAML
		if _, err := Parse([]byte(y), ""); err == nil {
			t.Errorf("%q: expected rejection of process-level YAML field, got nil", block)
		}
	}
}

func TestParseRejectsKubernetesFields(t *testing.T) {
	t.Setenv("GITEA_TOKEN", "tok")
	for _, field := range []string{"resources", "nodeSelector", "securityContext", "image", "githubAppReference", "secretRef", "extraEnv"} {
		y := strings.Replace(minimalYAML, "    parallelism: 2", "    parallelism: 2\n    "+field+": {}", 1)
		if _, err := Parse([]byte(y), "https://hooks.example.org"); err == nil {
			t.Errorf("field %q: expected rejection, got nil", field)
		} else if !strings.Contains(err.Error(), field) {
			t.Errorf("field %q: error does not name the field: %v", field, err)
		}
	}
}

func TestParseEnvExpansion(t *testing.T) {
	t.Setenv("GITEA_TOKEN", "tok")
	t.Setenv("WEBHOOK_SECRET", "s")
	t.Setenv("AUTHOR_EMAIL", "renovate@example.org")
	y := strings.Replace(minimalYAML, "      triggerOnBaseBranchPush: true",
		"      triggerOnBaseBranchPush: true\n    env:\n      RENOVATE_GIT_AUTHOR: \"Renovate <${AUTHOR_EMAIL}>\"", 1)
	cfg, err := Parse([]byte(y), "https://hooks.example.org")
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	if got := cfg.Jobs[0].Env["RENOVATE_GIT_AUTHOR"]; got != "Renovate <renovate@example.org>" {
		t.Errorf("env expansion = %q", got)
	}
}

func TestParseMissingToken(t *testing.T) {
	_ = os.Unsetenv("GITEA_TOKEN")
	if _, err := Parse([]byte(minimalYAML), "https://hooks.example.org"); err == nil {
		t.Fatal("expected error for unset token env var")
	}
}

func TestParseWebhookRequiresSecret(t *testing.T) {
	t.Setenv("GITEA_TOKEN", "tok")
	_ = os.Unsetenv("WEBHOOK_SECRET")
	y := strings.Replace(minimalYAML,
		"    webhook:\n      enabled: true\n      secret:\n        fromEnv: WEBHOOK_SECRET\n      triggerOnBaseBranchPush: true",
		"    webhook:\n      enabled: true\n      triggerOnBaseBranchPush: true", 1)
	_, err := Parse([]byte(y), "https://hooks.example.org")
	if err == nil || !strings.Contains(err.Error(), "webhook.secret") {
		t.Fatalf("expected webhook-secret-required error, got %v", err)
	}
}

func TestParseJSConfigRequiresSource(t *testing.T) {
	t.Setenv("GITEA_TOKEN", "tok")
	y := strings.Replace(minimalYAML,
		"    renovateConfig:\n      inline: |\n        { \"extends\": [\"config:recommended\"] }",
		"    renovateConfig:\n      js: true", 1)
	if _, err := Parse([]byte(y), "https://hooks.example.org"); err == nil {
		t.Fatal("expected error: js config with no source")
	}
}

func TestParseJSFileRequiresOptIn(t *testing.T) {
	t.Setenv("GITEA_TOKEN", "tok")
	t.Setenv("WEBHOOK_SECRET", "s")
	base := "    renovateConfig:\n      inline: |\n        { \"extends\": [\"config:recommended\"] }"

	for _, ext := range []string{".js", ".cjs", ".mjs"} {
		y := strings.Replace(minimalYAML, base, "    renovateConfig:\n      file: /config/renovate"+ext, 1)
		if _, err := Parse([]byte(y), "https://hooks.example.org"); err == nil || !strings.Contains(err.Error(), "js: true") {
			t.Errorf("%s without js: true: expected opt-in error, got %v", ext, err)
		}
		y = strings.Replace(minimalYAML, base, "    renovateConfig:\n      file: /config/renovate"+ext+"\n      js: true", 1)
		if _, err := Parse([]byte(y), "https://hooks.example.org"); err != nil {
			t.Errorf("%s with js: true: unexpected error %v", ext, err)
		}
	}

	// JSON file needs no opt-in.
	y := strings.Replace(minimalYAML, base, "    renovateConfig:\n      file: /config/renovate.json", 1)
	if _, err := Parse([]byte(y), "https://hooks.example.org"); err != nil {
		t.Errorf("json file: unexpected error %v", err)
	}
}

func TestParseRenovateConfigFileMustBeAbsolute(t *testing.T) {
	t.Setenv("GITEA_TOKEN", "tok")
	t.Setenv("WEBHOOK_SECRET", "s")
	base := "    renovateConfig:\n      inline: |\n        { \"extends\": [\"config:recommended\"] }"

	rel := strings.Replace(minimalYAML, base, "    renovateConfig:\n      file: config/renovate.json", 1)
	if _, err := Parse([]byte(rel), "https://hooks.example.org"); err == nil || !strings.Contains(err.Error(), "absolute path") {
		t.Fatalf("relative renovateConfig.file: expected absolute-path error, got %v", err)
	}

	abs := strings.Replace(minimalYAML, base, "    renovateConfig:\n      file: /config/renovate.json", 1)
	cfg, err := Parse([]byte(abs), "https://hooks.example.org")
	if err != nil {
		t.Fatalf("absolute renovateConfig.file: unexpected error %v", err)
	}
	if cfg.Jobs[0].RenovateConfigPath != "/config/renovate.json" {
		t.Fatalf("RenovateConfigPath = %q", cfg.Jobs[0].RenovateConfigPath)
	}
}

func TestParseDuplicateJobName(t *testing.T) {
	t.Setenv("GITEA_TOKEN", "tok")
	t.Setenv("WEBHOOK_SECRET", "s")
	y := minimalYAML + `
  - name: gitea
    schedule: "H * * * *"
    provider:
      name: gitea
      endpoint: https://git.example.org
    token:
      fromEnv: GITEA_TOKEN
`
	if _, err := Parse([]byte(y), "https://hooks.example.org"); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("expected duplicate-name error, got %v", err)
	}
}

func TestLoadFromFile(t *testing.T) {
	t.Setenv("GITEA_TOKEN", "tok")
	t.Setenv("WEBHOOK_SECRET", "s")
	p := filepath.Join(t.TempDir(), "standalone.yaml")
	if err := os.WriteFile(p, []byte(minimalYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(p, "https://hooks.example.org"); err != nil {
		t.Fatalf("Load: %v", err)
	}
}
