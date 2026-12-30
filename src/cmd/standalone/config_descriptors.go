package main

import (
	"fmt"
	"strconv"
	"time"

	api "renovate-operator/api/v1alpha1"
	"renovate-operator/config"
)

// configDescriptors is the standalone runtime's environment schema. It is a
// deliberately smaller list than the Kubernetes operator's: standalone has no
// WATCH_NAMESPACE, LEADER_ELECTION_ID, IMAGE_PULL_SECRETS, POD_LABEL_TEMPLATES,
// DELETE_SUCCESSFUL_JOBS, JOB_TTL_SECONDS_AFTER_FINISHED, JOB_BACKOFF_LIMIT,
// POLICY_*, VALKEY_FORWARD_CACHE_TO_JOBS or S3_*.
//
// Process-level settings stay env vars and reuse the existing key names; the
// per-job configuration is the standalone YAML.
func configDescriptors() []config.ConfigItemDescription {
	intValidator := func(key string) func(string) error {
		return func(v string) error {
			if _, err := strconv.Atoi(v); err != nil {
				return fmt.Errorf("'%s' must be an integer: %w", key, err)
			}
			return nil
		}
	}
	boolValidator := func(key string) func(string) error {
		return func(v string) error {
			if v != "true" && v != "false" {
				return fmt.Errorf("'%s' must be 'true' or 'false'", key)
			}
			return nil
		}
	}

	optional := func(key, def string) config.ConfigItemDescription {
		return config.ConfigItemDescription{Key: key, Optional: true, Default: def}
	}

	return []config.ConfigItemDescription{
		{Key: "STANDALONE_CONFIG", Optional: true, Default: "/config/standalone.yaml"},

		{Key: "SERVER_PORT", Optional: true, Default: "8081", Validate: intValidator("SERVER_PORT")},
		// Standalone always serves the webhook receiver on the UI router (there
		// is no second listener), so WEBHOOK_SERVER_PORT is not a knob. This
		// key stays declared because ui/auth.go consults it to exempt /webhook
		// paths from UI authentication; standalone cannot operate in
		// non-unified mode, so anything but "true" is rejected outright.
		{Key: "WEBHOOK_SERVER_UNIFIED_HOST", Optional: true, Default: "true", Validate: func(v string) error {
			if v != "true" {
				return fmt.Errorf("'WEBHOOK_SERVER_UNIFIED_HOST' must be 'true' in standalone mode (the webhook receiver shares the UI listener)")
			}
			return nil
		}},
		{Key: "WEBHOOK_SERVER_ENABLED", Optional: true, Default: "true", Validate: boolValidator("WEBHOOK_SERVER_ENABLED")},
		{Key: "WEBHOOK_TRIGGER_ON_EVENT", Optional: true, Default: "", Validate: func(v string) error {
			if _, err := api.ParseWebhookTriggerEvents(v); err != nil {
				return fmt.Errorf("'WEBHOOK_TRIGGER_ON_EVENT': %w", err)
			}
			return nil
		}},
		{Key: "BASE_PATH", Optional: true, Default: ""},
		{Key: "WEBHOOK_BASE_URL", Optional: true, Default: ""},

		{Key: "JOB_TIMEOUT_SECONDS", Optional: true, Default: "1800", Validate: intValidator("JOB_TIMEOUT_SECONDS")},
		{Key: "GLOBAL_PARALLELISM_LIMIT", Optional: true, Default: "0", Validate: func(v string) error {
			n, err := strconv.Atoi(v)
			if err != nil || n < 0 {
				return fmt.Errorf("'GLOBAL_PARALLELISM_LIMIT' must be 0 (unlimited) or a positive integer")
			}
			return nil
		}},

		// Observability.
		optional("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
		{Key: "OTEL_EXPORTER_OTLP_PROTOCOL", Optional: true, Default: "", Validate: func(v string) error {
			if v != "" && v != "grpc" {
				return fmt.Errorf("'OTEL_EXPORTER_OTLP_PROTOCOL' must be \"grpc\" or unset")
			}
			return nil
		}},
		optional("OTEL_SERVICE_NAMESPACE", ""),

		// Authentication (OIDC or GitHub OAuth); all optional — an unset block
		// leaves the UI unauthenticated, which is the recommended posture behind
		// a trusted reverse proxy.
		optional("AUTHORIZATION_ENABLED", "true"),
		optional("AUTHORIZATION_DEFAULT_READER_GROUPS", ""),
		optional("AUTHORIZATION_DEFAULT_ADMIN_GROUPS", ""),
		optional("AUTHORIZATION_DEFAULT_READER_USERS", ""),
		optional("AUTHORIZATION_DEFAULT_ADMIN_USERS", ""),
		optional("AUTHORIZATION_DEFAULT_ANONYMOUS_READ", "false"),
		optional("AUTHORIZATION_DEFAULT_ANONYMOUS_READ_LOGS", "false"),
		{Key: "AUTHORIZATION_SUSPEND_FROM_UI", Optional: true, Default: "false", Validate: boolValidator("AUTHORIZATION_SUSPEND_FROM_UI")},
		{Key: "SESSION_DURATION", Optional: true, Default: "24h", Validate: func(v string) error {
			d, err := time.ParseDuration(v)
			if err != nil {
				return fmt.Errorf("'SESSION_DURATION' must be a Go duration such as \"24h\" or \"168h\": %w", err)
			}
			if d <= 0 {
				return fmt.Errorf("'SESSION_DURATION' must be positive, got %q", v)
			}
			return nil
		}},

		optional("OIDC_ISSUER_URL", ""),
		optional("OIDC_CLIENT_ID", ""),
		optional("OIDC_CLIENT_SECRET", ""),
		optional("OIDC_REDIRECT_URL", ""),
		optional("OIDC_SESSION_SECRET", ""),
		optional("OIDC_INSECURE_SKIP_VERIFY", "false"),
		optional("OIDC_CA_CERT_PATH", ""),
		optional("OIDC_LOGOUT_URL", ""),
		optional("OIDC_ALLOWED_GROUP_PREFIX", ""),
		optional("OIDC_ALLOWED_GROUP_PATTERN", ""),
		optional("OIDC_ADDITIONAL_SCOPES", ""),
		optional("OIDC_FETCH_USERINFO_GROUPS", "false"),
		optional("OIDC_PKCE_ENABLED", "true"),
		optional("OIDC_GROUPS_CLAIM", "groups"),

		optional("GITHUB_CLIENT_ID", ""),
		optional("GITHUB_CLIENT_SECRET", ""),
		optional("GITHUB_REDIRECT_URL", ""),
		optional("GITHUB_SESSION_SECRET", ""),
		optional("GITHUB_ORG_GROUPS", "false"),

		// Optional Valkey-backed session store (cookie sessions otherwise).
		optional("VALKEY_URL", ""),
		optional("VALKEY_HOST", ""),
		optional("VALKEY_PORT", "6379"),
		optional("VALKEY_USERNAME", ""),
		optional("VALKEY_PASSWORD", ""),
		optional("VALKEY_TLS", "false"),
	}
}
