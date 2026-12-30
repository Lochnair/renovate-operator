# Standalone (non-Kubernetes) runtime

The standalone runtime runs Renovate Operator as a **single container with no
Kubernetes**. Renovate runs as local child processes, state persists in SQLite,
and Renovate logs are stored as NDJSON files. The Kubernetes operator is
unchanged and unaffected — standalone is a second binary
(`src/cmd/standalone`) and a second image (`Dockerfile.standalone`).

It reuses the existing web UI, scheduler, metrics, log parser, Gitea provider
support, the issue/PR webhook handlers and the project-status state machine.

## Security: process separation, not a security boundary

> Standalone execution provides process separation, not a security boundary.
> Renovate runs as a child process of the operator at the same uid. Anyone who
> controls the Renovate configuration or a repository's trusted configuration
> should be considered able to read anything the operator process can read. Use
> standalone mode only where repository and configuration administration is
> trusted.

Concretely, code executing under Renovate can read `/proc/1/environ`, the SQLite
database, the run logs, the generated Renovate config, and any secret file
mounted into the container. The explicit child-environment allowlist is defence
in depth and good hygiene — it keeps secrets out of the obvious places and out
of subprocess inheritance — but it is not an isolation boundary.

What is kept and is genuinely worth keeping:

- explicit child-environment allowlist
- JSON Renovate config by default (`.js` is opt-in, and warned against)
- **no `docker.sock`** — the design intentionally avoids it. Handing Renovate
  the Docker socket is equivalent to handing it the whole host, alongside the
  Gitea instance it is meant to update.
- non-root container, no added capabilities, no host PID namespace

Stronger sandboxing (a second uid for the child) is deferred, not designed in.

## What this slice supports

- scheduled (hourly by default) discovery, kept active even with webhooks on
- queued repository runs with per-job `parallelism` and priority ordering
- a single Gitea **SYSTEM** webhook (organisation webhook as a fallback)
- Dependency Dashboard / PR checkbox triggers (unchanged upstream handlers)
- default-branch push triggers (standalone-only handler)
- state that survives a container restart, with no project left stuck Running

Deferred: live log tailing, UI cancellation, log retention/pruning, automatic
per-repository webhook sync, OIDC-specific polish.

## Configuration

Two layers:

1. **Process settings** — environment variables, reusing the operator's key
   names: `SERVER_PORT`, `BASE_PATH`, `WEBHOOK_BASE_URL`, `JOB_TIMEOUT_SECONDS`,
   `GLOBAL_PARALLELISM_LIMIT`, the `OIDC_*` / `GITHUB_*` / `AUTHORIZATION_*`
   block, `OTEL_*`. `STANDALONE_CONFIG` points at the YAML file
   (default `/config/standalone.yaml`). These are the **only** source of
   process/server settings — a `server:` or `webhookServer:` block in the YAML
   is rejected.

   `RENOVATE_GITHUB_COM_TOKEN` (github.com release notes / version lookups) is
   passed through to every Renovate child process when set here; it can also be
   supplied per job via an `env:` `${...}` reference (see below).

2. **Per-job settings** — the standalone YAML (`standalone.example.yaml` in this
   directory). This is *not* the CRD spec: pod-shaped fields (`resources`,
   `nodeSelector`, `securityContext`, `image`, `serviceAccount`, volumes,
   `githubAppReference`, `secretRef`, …) are **rejected with a named error**,
   not silently ignored.

```yaml
dataDir: /data
namespace: standalone          # cosmetic; labels the UI/webhook routing
jobs:
  - name: gitea
    schedule: "H * * * *"      # go-cron hash syntax works
    parallelism: 2
    provider:
      name: gitea
      endpoint: https://git.example.org
    token:
      fromEnv: GITEA_TOKEN     # or fromFile: /run/secrets/gitea_token
    discoveryFilters: ["myorg/*"]
    skipForks: true
    renovateConfig:
      inline: |               # written to <dataDir>/config/<job>.json — JSON by default
        { "extends": ["config:recommended"], "rebaseWhen": "behind-base-branch" }
      # file: /config/renovate.json
      # js: true               # explicit opt-in; see the security note above
    env:
      RENOVATE_GIT_AUTHOR: "Renovate <renovate@example.org>"
      RENOVATE_GITHUB_COM_TOKEN: "${GITHUB_COM_TOKEN}"  # ${ENV} ref, not a literal
    webhook:
      enabled: true
      secret:
        fromEnv: WEBHOOK_SECRET
      sync:
        enabled: false                 # prefer a Gitea SYSTEM webhook
      triggerOnBaseBranchPush: true
      ignorePushSenders: []            # empty = auto-detect the token's own account
    access:
      adminUsers: ["me@example.org"]
```

Credentials never appear in the file — only `fromEnv` / `fromFile`. `${VAR}`
references inside `env:` values are expanded.

## Required tokens / secrets

| Secret | Purpose | Permissions |
|---|---|---|
| `GITEA_TOKEN` (job `token`) | Renovate platform token: clone, read/write PRs and issues | Code, Issues, Pull Requests. **No** hook-management scope needed with a SYSTEM webhook. |
| `WEBHOOK_SECRET` (job `webhook.secret`) | shared secret the Gitea webhook signs deliveries with | — |

## Docker Compose

```bash
cp docs/standalone/standalone.example.yaml ./standalone.yaml
# edit ./standalone.yaml
export GITEA_TOKEN=... WEBHOOK_SECRET=...
docker compose -f compose.standalone.yaml up -d --build
```

`compose.standalone.yaml` sets `init: true` (tini at PID 1 reaps orphaned
grandchildren), persists `/data`, exposes only the UI/webhook port, and sets
`no-new-privileges`. It does **not** mount `docker.sock`, run privileged, share
the host PID namespace, or add capabilities.

## Gitea SYSTEM webhook setup (recommended)

A SYSTEM webhook delivers every selected event for the whole instance to one
URL. Because the receiver routes purely on `repository.full_name` and the
standalone filter turns events for unmanaged repositories into a successful
`{"message":"event ignored"}` response (not a 404), one hook covers every
organisation and repository Renovate discovers, now and later.

1. As an instance admin: **Site Administration → Webhooks → Add Webhook →
   Gitea**.
2. **Target URL**: `https://renovate.example.org/webhook/v1/gitea`
3. **HTTP Method**: POST, **Content Type**: `application/json`
4. **Secret**: the same value as `WEBHOOK_SECRET`
5. **Trigger On → Custom Events**: select **Issues**, **Pull Request**, and
   **Push**.
6. Save. Use "Test Delivery" to confirm a `200`.

The Renovate bot token needs **no hook-management privilege** with this setup.

### Fallbacks

- **Organisation webhook** — same settings, scoped to one organisation. Use it
  when you do not have instance admin.
- **Per-repository automatic sync** (`webhook.sync.enabled: true`) is **off by
  default** and **not implemented in this slice** — enabling it returns a
  clear not-implemented error. It requires an admin-scoped token to create a
  hook on every repository.

## Default-branch push behaviour

With `webhook.triggerOnBaseBranchPush: true`, a push is turned into a prompt
targeted Renovate run only when **both**:

- `ref == refs/heads/<repository.default_branch>` — so Renovate's own
  `renovate/*` branch updates never trigger a run, and
- `sender.login` is not on the ignore list — which by default contains the
  token's own account (auto-detected via `GET /api/v1/user`), so an automerge
  commit landed on the default branch by the bot never triggers a run.

A trigger that arrives while the repository is already running does not disturb
its status; the run is re-scheduled exactly once when it finishes.

## Scheduled discovery fallback

Each job registers its `schedule` with the scheduler. Scheduled discovery stays
active even when webhooks are enabled: it is the safety net that picks up new
repositories and reconciles any missed events. Discovery also runs once at
startup so the dashboard is populated before the first scheduled run.

## Dashboard

The web UI is served on the UI port (`:8081` by default), lists discovered
repositories with their statuses, and serves completed-run logs. `/metrics`
exposes the Prometheus metrics; `/health` the health state.
