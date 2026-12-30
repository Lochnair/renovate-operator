// Command standalone runs the Renovate Operator without Kubernetes: Renovate
// runs as local child processes, state persists in SQLite, and logs are NDJSON
// files. The Kubernetes operator (cmd/main.go) is unaffected.
//
// Standalone execution provides process separation, not a security boundary —
// see docs/standalone/README.md.
package main

import (
	"context"
	"flag"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	api "renovate-operator/api/v1alpha1"
	"renovate-operator/assert"
	"renovate-operator/config"
	"renovate-operator/health"
	standaloneconfig "renovate-operator/internal/standalone/config"
	standaloneexec "renovate-operator/internal/standalone/exec"
	"renovate-operator/internal/standalone/provider"
	"renovate-operator/internal/standalone/runner"
	"renovate-operator/internal/standalone/store"
	"renovate-operator/internal/standalone/webhookext"
	"renovate-operator/internal/telemetry"
	"renovate-operator/metricStore"
	"renovate-operator/scheduler"
	"renovate-operator/ui"
	"renovate-operator/webhook"

	"github.com/go-logr/logr"
	"github.com/gorilla/mux"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

// Version is overridden at build time.
var Version = "dev"

func main() {
	assert.NoError(config.InitializeConfigModule(configDescriptors()), "failed to initialize config module")

	zapOpts := zap.Options{}
	zapOpts.BindFlags(flag.CommandLine)
	flag.Parse()

	otelCleanup, logger := initObservability(&zapOpts)
	defer otelCleanup()
	ctrl.SetLogger(logger)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	cfg, err := standaloneconfig.Load(config.GetValue("STANDALONE_CONFIG"), config.GetValue("WEBHOOK_BASE_URL"))
	assert.NoError(err, "failed to load standalone config")
	assert.NoError(prepareDataDir(cfg), "failed to prepare data directory")

	metricStore.Register(ctrlmetrics.Registry)
	metricStore.SetPolicyEnabled(false)

	healthCheck := health.NewHealthCheck()
	providers := provider.NewFactory(cfg.Jobs)

	st, err := store.Open(ctx, filepath.Join(cfg.DataDir, "state.db"), cfg, store.Options{
		Logger:    logger.WithName("store"),
		Providers: providers,
	})
	assert.NoError(err, "failed to open state store")
	defer func() { _ = st.Close() }()

	timeoutSecs, _ := strconv.Atoi(config.GetValue("JOB_TIMEOUT_SECONDS"))
	globalParallelism, _ := strconv.Atoi(config.GetValue("GLOBAL_PARALLELISM_LIMIT"))

	rnr := runner.New(logger.WithName("runner"), 32)
	dispatcher := standaloneexec.New(standaloneexec.Options{
		Store:             st,
		Runner:            rnr,
		Jobs:              cfg.Jobs,
		DataDir:           cfg.DataDir,
		Timeout:           time.Duration(timeoutSecs) * time.Second,
		GlobalParallelism: globalParallelism,
		Logger:            logger.WithName("dispatch"),
		// Every child process runs under the operator-lifetime context, never a
		// per-request one: an HTTP handler returning must not cancel a run it
		// triggered, and operator shutdown must cancel every run.
		ExecContext: ctx,
	})

	cronManager := scheduler.NewScheduler(logger.WithName("scheduler"), healthCheck)
	auth := initAuth(logger.WithName("auth"))
	defer auth.cleanup()

	uiServer := ui.NewServer(st, discoveryShim{d: dispatcher}, cronManager,
		logger.WithName("ui"), healthCheck, Version, auth.provider, auth.accessDefaults,
		ui.SetupEnvironment{LogStorageConfigured: true})

	pushJobs := buildPushConfig(ctx, cfg, logger)

	if config.GetValue("WEBHOOK_SERVER_ENABLED") != "false" {
		triggerEvents, err := api.ParseWebhookTriggerEvents(config.GetValue("WEBHOOK_TRIGGER_ON_EVENT"))
		assert.NoError(err, "invalid WEBHOOK_TRIGGER_ON_EVENT")
		webhookServer := webhook.NewWebookServer(st, discoveryShim{d: dispatcher}, logger.WithName("webhook")).
			WithTriggerEvents(triggerEvents)
		inner := mux.NewRouter()
		webhook.RegisterWebhookRoutes(inner, webhookServer)
		push := webhookext.NewPushHandler(st, logger.WithName("webhook-push"), pushJobs)
		webhookext.RegisterRoutes(uiServer.Router, inner, push, st, logger.WithName("webhook-filter"))
	}

	uiServer.Router.Handle("/metrics", promhttp.HandlerFor(ctrlmetrics.Registry, promhttp.HandlerOpts{}))

	// Disable the Kubernetes first-run setup guide: standalone jobs come from
	// standalone.yaml and never reference Kubernetes Secrets, so the guide's
	// Secret check would stay permanently blocked when UI auth is delegated to
	// a reverse proxy. Registering before uiServer.Run() shadows ui/setup.go
	// without modifying upstream packages.
	setupPrefix := ui.BasePath() + "/api/v1/setup"
	uiServer.Router.HandleFunc(setupPrefix+"/status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"visible":false}` + "\n"))
	}).Methods(http.MethodGet)
	uiServer.Router.HandleFunc(setupPrefix+"/secret", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "not found", http.StatusNotFound)
	}).Methods(http.MethodGet)

	for i := range cfg.Jobs {
		j := cfg.Jobs[i]
		jobKey := key(j.Model.Namespace, j.Model.Name)
		schedule := j.Model.Spec.Schedule
		if err := cronManager.AddSchedule(schedule, j.Model.Namespace, j.Model.Name, func() error {
			if err := dispatcher.TriggerDiscovery(ctx, jobKey, true); err != nil {
				logger.Error(err, "scheduled discovery failed", "job", j.Model.Name)
				return err
			}
			return nil
		}); err != nil {
			assert.NoError(err, "invalid schedule for job "+j.Model.Name)
		}
	}

	cronManager.Start()
	go dispatcher.Run(ctx)
	uiServer.Run()

	logger.Info("standalone runtime started",
		"jobs", len(cfg.Jobs), "uiPort", config.GetValue("SERVER_PORT"), "dataDir", cfg.DataDir)

	// Cold-start discovery so the dashboard is populated before the first
	// scheduled run.
	for i := range cfg.Jobs {
		jobKey := key(cfg.Jobs[i].Model.Namespace, cfg.Jobs[i].Model.Name)
		if err := dispatcher.TriggerDiscovery(ctx, jobKey, true); err != nil {
			logger.Error(err, "initial discovery failed", "job", cfg.Jobs[i].Model.Name)
		}
	}

	<-ctx.Done()
	logger.Info("shutting down")
	cronManager.Stop()

	// ctx cancellation already told the runner to SIGTERM every child process
	// group (20s grace, then SIGKILL). DrainAndStop blocks new dispatches and
	// then waits for every in-flight run to terminate AND its terminal Result
	// to be persisted before returning the result consumer — bounded by
	// shutdownTimeout.
	const shutdownTimeout = 30 * time.Second
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancelDrain()
	if left := dispatcher.DrainAndStop(drainCtx); left > 0 {
		logger.Info("shutdown timeout reached with runs still active", "active", left)
	} else {
		logger.Info("all runs drained")
	}
}

func prepareDataDir(cfg *standaloneconfig.Config) error {
	for _, sub := range []string{"", "logs", "runs", "cache", "config"} {
		if err := os.MkdirAll(filepath.Join(cfg.DataDir, sub), 0o755); err != nil {
			return err
		}
	}
	for _, j := range cfg.Jobs {
		if j.RenovateConfigInline == "" {
			continue
		}
		if err := os.MkdirAll(filepath.Dir(j.RenovateConfigPath), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(j.RenovateConfigPath, []byte(j.RenovateConfigInline), 0o644); err != nil {
			return err
		}
	}
	return nil
}

// buildPushConfig assembles the per-job base-branch push configuration,
// auto-detecting the bot login for the ignore list when none is configured.
func buildPushConfig(ctx context.Context, cfg *standaloneconfig.Config, logger logr.Logger) map[string]webhookext.PushConfig {
	out := make(map[string]webhookext.PushConfig, len(cfg.Jobs))
	for _, j := range cfg.Jobs {
		k := key(j.Model.Namespace, j.Model.Name)
		ignore := map[string]struct{}{}
		for _, s := range j.IgnorePushSenders {
			ignore[strings.ToLower(s)] = struct{}{}
		}
		if !j.TriggerOnBaseBranchPush {
			out[k] = webhookext.PushConfig{Enabled: false, IgnoreSenders: ignore}
			continue
		}
		if len(ignore) == 0 {
			detectCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
			login, err := provider.DetectBotLogin(detectCtx, j)
			cancel()
			if err != nil {
				logger.Error(err, "could not auto-detect bot login for push filtering; pushes by the bot will not be ignored", "job", j.Model.Name)
			} else if login != "" {
				ignore[strings.ToLower(login)] = struct{}{}
				logger.Info("base-branch push filtering will ignore the bot account", "job", j.Model.Name, "login", login)
			}
		}
		out[k] = webhookext.PushConfig{Enabled: true, IgnoreSenders: ignore}
	}
	return out
}

func initObservability(zapOpts *zap.Options) (func(), logr.Logger) {
	initCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	otelShutdown, otelEnabled, otelErr := telemetry.SetupOTelSDK(initCtx, Version)

	zapLogger := zap.New(zap.UseFlagOptions(zapOpts))
	logger := logr.Logger(zapLogger)
	if otelEnabled && otelErr == nil {
		tee := telemetry.NewTeeLogSink(zapLogger.GetSink(), telemetry.NewOTelLogSink("renovate-operator-standalone"))
		logger = logr.New(tee)
	}
	if otelErr != nil {
		logger.Error(otelErr, "failed to initialize OpenTelemetry")
	}

	if !otelEnabled || otelErr != nil {
		return func() {}, logger
	}
	return func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		if err := otelShutdown(shutdownCtx); err != nil {
			logger.Error(err, "failed to shut down OpenTelemetry")
		}
	}, logger
}
