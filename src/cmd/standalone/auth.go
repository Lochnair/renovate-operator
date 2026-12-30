package main

import (
	"context"
	"strings"
	"time"

	"renovate-operator/assert"
	"renovate-operator/config"
	"renovate-operator/internal/kvstore"
	"renovate-operator/ui"

	"github.com/go-logr/logr"
)

type authSetup struct {
	provider       ui.AuthProvider
	accessDefaults ui.AccessDefaults
	cleanup        func()
}

func splitAndTrim(s, sep string) []string {
	parts := strings.Split(s, sep)
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func parseGroupList(value string) []string {
	if value == "" {
		return nil
	}
	groups := splitAndTrim(value, ",")
	out := make([]string, 0, len(groups))
	for _, g := range groups {
		out = append(out, strings.ToLower(g))
	}
	return out
}

// initAuth mirrors cmd/main.go's initAuth, trimmed to the standalone runtime.
// The whole ui/{auth,oidc,github_oauth,session_store,access}.go stack is reused
// unmodified.
func initAuth(log logr.Logger) authSetup {
	oidcIssuer := config.GetValue("OIDC_ISSUER_URL")
	oidcClientID := config.GetValue("OIDC_CLIENT_ID")
	oidcClientSecret := config.GetValue("OIDC_CLIENT_SECRET")
	githubClientID := config.GetValue("GITHUB_CLIENT_ID")
	githubClientSecret := config.GetValue("GITHUB_CLIENT_SECRET")

	oidcPKCE := config.GetValue("OIDC_PKCE_ENABLED") != "false"
	oidcEnabled := oidcIssuer != "" && oidcClientID != "" && (oidcClientSecret != "" || oidcPKCE)
	sessionDuration, _ := time.ParseDuration(config.GetValue("SESSION_DURATION"))

	var sessionSecret string
	if oidcEnabled {
		sessionSecret = config.GetValue("OIDC_SESSION_SECRET")
	} else if githubClientID != "" && githubClientSecret != "" {
		sessionSecret = config.GetValue("GITHUB_SESSION_SECRET")
	}

	encryptionKey, err := ui.ComputeEncryptionKey(sessionSecret)
	assert.NoError(err, "failed to compute session encryption key")
	cookieKey, storeKey := ui.DeriveSubKeys(encryptionKey)

	valkeyConf := kvstore.ConfigFromEnv(config.GetValue)
	kvStore, kvErr := kvstore.NewKVStore(valkeyConf, kvstore.UsageSessionStore)
	if kvErr != nil && kvErr != kvstore.ErrValkeyNotConfigured {
		assert.NoError(kvErr, "failed to initialize KV store")
	}
	sessionStore, storeErr := ui.NewSessionStore(kvStore, storeKey)
	assert.NoError(storeErr, "failed to initialize session store")

	cleanup := func() {
		if kvStore != nil {
			if err := kvStore.Close(); err != nil {
				log.Error(err, "failed to close KV store")
			}
		}
	}

	var provider ui.AuthProvider
	switch {
	case oidcEnabled:
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		oidcAuth, err := ui.NewOIDCAuth(ctx, ui.OIDCConfig{
			IssuerURL:           oidcIssuer,
			ClientID:            oidcClientID,
			ClientSecret:        oidcClientSecret,
			RedirectURL:         config.GetValue("OIDC_REDIRECT_URL"),
			InsecureSkipVerify:  config.GetValue("OIDC_INSECURE_SKIP_VERIFY") == "true",
			CACertPath:          config.GetValue("OIDC_CA_CERT_PATH"),
			LogoutURL:           config.GetValue("OIDC_LOGOUT_URL"),
			AllowedGroupPrefix:  config.GetValue("OIDC_ALLOWED_GROUP_PREFIX"),
			AllowedGroupPattern: config.GetValue("OIDC_ALLOWED_GROUP_PATTERN"),
			AdditionalScopes:    splitAndTrim(config.GetValue("OIDC_ADDITIONAL_SCOPES"), ","),
			FetchUserInfoGroups: config.GetValue("OIDC_FETCH_USERINFO_GROUPS") == "true",
			PKCEEnabled:         oidcPKCE,
			GroupsClaim:         config.GetValue("OIDC_GROUPS_CLAIM"),
			SessionDuration:     sessionDuration,
		}, cookieKey, log.WithName("oidc"), sessionStore)
		assert.NoError(err, "failed to initialize OIDC provider")
		provider = oidcAuth
		log.Info("OIDC authentication enabled", "issuer", oidcIssuer)
	case githubClientID != "" && githubClientSecret != "":
		ghAuth, err := ui.NewGitHubOAuth(ui.GitHubOAuthConfig{
			ClientID:        githubClientID,
			ClientSecret:    githubClientSecret,
			RedirectURL:     config.GetValue("GITHUB_REDIRECT_URL"),
			OrgGroups:       config.GetValue("GITHUB_ORG_GROUPS") == "true",
			SessionDuration: sessionDuration,
		}, cookieKey, log.WithName("github-oauth"), sessionStore)
		assert.NoError(err, "failed to initialize GitHub OAuth provider")
		provider = ghAuth
		log.Info("GitHub OAuth authentication enabled")
	default:
		log.Info("no authentication configured, UI access is unauthenticated")
	}

	return authSetup{
		provider:       provider,
		accessDefaults: parseAccessDefaults(log),
		cleanup:        cleanup,
	}
}

func parseAccessDefaults(_ logr.Logger) ui.AccessDefaults {
	return ui.AccessDefaults{
		ReaderGroups:          parseGroupList(config.GetValue("AUTHORIZATION_DEFAULT_READER_GROUPS")),
		AdminGroups:           parseGroupList(config.GetValue("AUTHORIZATION_DEFAULT_ADMIN_GROUPS")),
		ReaderUsers:           parseGroupList(config.GetValue("AUTHORIZATION_DEFAULT_READER_USERS")),
		AdminUsers:            parseGroupList(config.GetValue("AUTHORIZATION_DEFAULT_ADMIN_USERS")),
		AnonymousRead:         config.GetValue("AUTHORIZATION_DEFAULT_ANONYMOUS_READ") == "true",
		AnonymousReadLogs:     config.GetValue("AUTHORIZATION_DEFAULT_ANONYMOUS_READ_LOGS") == "true",
		AuthorizationDisabled: config.GetValue("AUTHORIZATION_ENABLED") == "false",
		SuspendFromUI:         config.GetValue("AUTHORIZATION_SUSPEND_FROM_UI") == "true",
	}
}
