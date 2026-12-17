package apiserver

import (
	"context"
	"crypto/subtle"
	"errors"
	"log/slog"
	"net/http"
	"strings"

	"gputelemetry/internal/oidc"
)

var (
	errMissingOrInvalidAPIKey = errors.New("missing or invalid X-API-Key header")
	errMissingCredentials     = errors.New("missing credentials: send an X-API-Key header or an Authorization: Bearer token")
	errInvalidToken           = errors.New("invalid bearer token")
)

// TokenVerifier validates a bearer token. *oidc.Verifier implements it.
type TokenVerifier interface {
	Verify(ctx context.Context, token string) (*oidc.Claims, error)
}

type claimsKey struct{}

// ClaimsFrom returns the validated token claims of an authenticated request,
// or nil if the request was authenticated by API key (or auth is off).
func ClaimsFrom(ctx context.Context) *oidc.Claims {
	c, _ := ctx.Value(claimsKey{}).(*oidc.Claims)
	return c
}

// requireAuth wraps next with the configured authentication:
//
//   - neither apiKey nor bearer configured (the default): a no-op
//     passthrough, so the documented zero-config "curl it and go" workflow
//     in README.md keeps working unless an operator deliberately opts in.
//   - apiKey only: every request must carry `X-API-Key: <apiKey>`,
//     compared in constant time (crypto/subtle) so a timing side-channel
//     can't recover the key a byte at a time.
//   - bearer only: every request must carry `Authorization: Bearer <jwt>`
//     that bearer.Verify accepts (issuer, audience, expiry, signature
//     against the IdP's JWKS - see internal/oidc).
//   - both: either credential is accepted. A presented-but-invalid
//     credential is rejected outright rather than falling through to the
//     other, so a bad token is never silently masked by a valid key header
//     (or vice versa) in logs. This is how a migration from a shared key to
//     per-user OIDC tokens can run without a flag day.
//
// Failures are 401 with a WWW-Authenticate challenge when bearer auth is on
// (RFC 6750); the reason is logged at WARN but the response body stays
// generic, so it can't be used as a token-validation oracle.
//
// Deliberately scoped to the public read endpoints only, not the internal
// ingest endpoint collectors POST to: that boundary is a cluster-internal
// trust boundary, enforced by the chart's opt-in NetworkPolicy (see
// deployments/helm networkPolicy.enabled) rather than by distributing a
// credential to every collector. See docs/DESIGN_ANALYSIS.md "Security".
func requireAuth(apiKey string, bearer TokenVerifier, next http.Handler) http.Handler {
	if apiKey == "" && bearer == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		unauthorized := func(err error, reason string) {
			if bearer != nil {
				challenge := `Bearer realm="gpu-telemetry"`
				if reason != "" {
					challenge += `, error="invalid_token"`
				}
				w.Header().Set("WWW-Authenticate", challenge)
			}
			if reason != "" {
				slog.Warn("authentication failed", "path", r.URL.Path, "remote", r.RemoteAddr, "reason", reason)
			}
			writeError(w, http.StatusUnauthorized, err)
		}

		if key := r.Header.Get("X-API-Key"); key != "" && apiKey != "" {
			if subtle.ConstantTimeCompare([]byte(key), []byte(apiKey)) != 1 {
				unauthorized(errMissingOrInvalidAPIKey, "invalid api key")
				return
			}
			next.ServeHTTP(w, r)
			return
		}

		if bearer != nil {
			authz := r.Header.Get("Authorization")
			if token, ok := strings.CutPrefix(authz, "Bearer "); ok && token != "" {
				claims, err := bearer.Verify(r.Context(), strings.TrimSpace(token))
				if err != nil {
					unauthorized(errInvalidToken, err.Error())
					return
				}
				slog.Debug("authenticated", "sub", claims.Subject, "path", r.URL.Path)
				next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), claimsKey{}, claims)))
				return
			}
		}

		if bearer == nil {
			unauthorized(errMissingOrInvalidAPIKey, "")
			return
		}
		unauthorized(errMissingCredentials, "")
	})
}
