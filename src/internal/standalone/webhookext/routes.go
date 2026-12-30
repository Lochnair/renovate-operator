package webhookext

import (
	"net/http"

	"github.com/go-logr/logr"
	"github.com/gorilla/mux"
)

// RegisterRoutes wires the standalone webhook composition onto parent, in this
// order:
//
//  1. the standalone Gitea push route, header-matched so only push events reach
//     it;
//  2. all other /webhook/v1/gitea traffic through the unmanaged-repository
//     firehose filter and then to the unchanged upstream Gitea receiver;
//  3. every other /webhook/v1/* path straight to the unchanged upstream
//     receivers, with no filtering.
//
// The KnownRepoFilter peeks a Gitea/GitHub-shaped `repository.full_name`, which
// is meaningless for the GitLab/Bitbucket payloads on the other routes, so it is
// scoped to the Gitea path only. (The standalone deployment story is Gitea via a
// single SYSTEM webhook; the other receivers are kept intact and unfiltered
// rather than removed.)
//
// The caller must register the UI catch-all AFTER calling this (ui.Server.Run
// does that), so the "/" PathPrefix does not swallow the webhook routes.
func RegisterRoutes(parent *mux.Router, inner http.Handler, push *PushHandler, store Store, logger logr.Logger) {
	parent.Handle("/webhook/v1/gitea", push).
		Methods(http.MethodPost).
		Headers("X-Gitea-Event", "push")

	parent.PathPrefix("/webhook/v1/gitea").Handler(KnownRepoFilter(store, logger, inner))

	parent.PathPrefix("/webhook/v1").Handler(inner)
}
