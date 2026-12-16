package apiserver

import (
	"crypto/subtle"
	"errors"
	"net/http"
)

var errMissingOrInvalidAPIKey = errors.New("missing or invalid X-API-Key header")

// requireAPIKey wraps next so every request must carry
// `X-API-Key: <apiKey>` or be rejected with 401. apiKey == "" (the
// default - no auth configured) makes this a no-op passthrough, so the
// documented zero-config "curl it and go" workflow in README.md keeps
// working unless an operator deliberately opts into auth (see
// deployments/helm's api.auth.enabled). Comparison is constant-time
// (crypto/subtle) so a timing side-channel can't be used to guess the key
// one byte at a time - a correctness requirement for anything calling
// itself an auth check, not just a nice-to-have.
//
// Deliberately scoped to the public read endpoints only, not the internal
// ingest endpoint collectors POST to: that boundary is a cluster-internal
// trust boundary (enforced by a NetworkPolicy restricting who can reach
// it - see README.md's "Production hardening" section), not something
// that should need distributing this same key to every collector too.
func requireAPIKey(apiKey string, next http.Handler) http.Handler {
	if apiKey == "" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := r.Header.Get("X-API-Key")
		if subtle.ConstantTimeCompare([]byte(got), []byte(apiKey)) != 1 {
			writeError(w, http.StatusUnauthorized, errMissingOrInvalidAPIKey)
			return
		}
		next.ServeHTTP(w, r)
	})
}
