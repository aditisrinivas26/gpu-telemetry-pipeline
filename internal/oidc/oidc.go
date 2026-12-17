// Package oidc validates OAuth 2.0 / OpenID Connect JWT bearer access tokens
// against an identity provider's published signing keys (JWKS), using only
// the standard library - in keeping with this module's zero-dependency
// go.mod.
//
// What it checks, in order, for every token:
//
//  1. Structure: three base64url segments, at most MaxTokenBytes long.
//  2. Algorithm: the header's alg must be one of the asymmetric algorithms
//     in Config.Algorithms (default RS256, RS384, RS512, PS256, ES256,
//     ES384). "none" and every HMAC (HS*) algorithm are always rejected -
//     an HS256 token "signed" with the provider's *public* key is the
//     classic JWT algorithm-confusion attack, and it is impossible here
//     because no code path ever treats a key as an HMAC secret.
//  3. Key: looked up by the header's kid in the cached JWKS; an unknown kid
//     triggers one rate-limited JWKS refresh (key rotation), then fails.
//     The key's kty (and its alg, if the JWKS entry declares one) must be
//     compatible with the token's alg.
//  4. Signature.
//  5. Claims: iss must equal Config.Issuer exactly; aud (string or array)
//     must contain Config.Audience; exp is required and must be in the
//     future; nbf and iat, if present, must not be in the future - all
//     with Config.Leeway of clock-skew tolerance. Optionally, every scope
//     in Config.RequiredScopes must appear in the space-separated scope
//     (or scp) claim.
//
// Keys are fetched lazily on first use rather than at construction, so an
// API process starting while the IdP is briefly unreachable still starts
// (and serves /healthz, and API-key clients if configured) instead of
// crash-looping on a dependency outside the cluster.
package oidc

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rsa"
	_ "crypto/sha256" // register SHA-256 for crypto.Hash.New
	_ "crypto/sha512" // register SHA-384/512 for crypto.Hash.New
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"
)

// MaxTokenBytes bounds the size of a token Verify will even attempt to
// parse, so a pathological Authorization header can't make the server
// base64-decode and JSON-parse megabytes per request.
const MaxTokenBytes = 16 << 10

// DefaultAlgorithms are the signing algorithms accepted when
// Config.Algorithms is empty: the asymmetric algorithms OIDC providers
// actually use. HS* and none are never accepted (see package doc).
var DefaultAlgorithms = []string{"RS256", "RS384", "RS512", "PS256", "ES256", "ES384"}

// Errors returned by Verify, wrapped with detail. Callers map all of them
// to 401; they're distinct so tests and logs can tell them apart.
var (
	ErrMalformed    = errors.New("oidc: malformed token")
	ErrAlgorithm    = errors.New("oidc: disallowed signing algorithm")
	ErrUnknownKey   = errors.New("oidc: no matching signing key")
	ErrSignature    = errors.New("oidc: invalid signature")
	ErrIssuer       = errors.New("oidc: issuer mismatch")
	ErrAudience     = errors.New("oidc: audience mismatch")
	ErrExpired      = errors.New("oidc: token expired")
	ErrNotYetValid  = errors.New("oidc: token not yet valid")
	ErrMissingScope = errors.New("oidc: required scope missing")
	ErrKeysUnavail  = errors.New("oidc: signing keys unavailable")
)

// Config configures a Verifier.
type Config struct {
	// Issuer is the exact expected iss claim, e.g.
	// "https://login.example.com/realms/gpu". Required.
	Issuer string
	// Audience must appear in the token's aud claim, e.g. "gpu-telemetry-api".
	// Required: accepting any audience would let a token minted for a
	// different application at the same IdP be replayed against this API.
	Audience string
	// JWKSURL is where signing keys are fetched from. Empty means discover
	// it from Issuer + "/.well-known/openid-configuration" (jwks_uri).
	JWKSURL string
	// RequiredScopes, if non-empty, must all be present in the token's
	// scope/scp claim (e.g. "telemetry:read").
	RequiredScopes []string
	// Algorithms overrides DefaultAlgorithms. HS* and none are rejected by
	// New even if listed.
	Algorithms []string
	// Leeway is the clock-skew tolerance for exp/nbf/iat. Default 60s.
	Leeway time.Duration
	// MinRefreshInterval rate-limits JWKS refetches triggered by unknown
	// kids, so a flood of tokens with random kids can't turn this server
	// into an amplifier against the IdP. Default 30s.
	MinRefreshInterval time.Duration
	// MaxKeyAge forces a periodic refetch even if every kid is known, so
	// revoked keys stop being trusted eventually. Default 1h.
	MaxKeyAge time.Duration
	// HTTPClient fetches discovery/JWKS documents. Default: 10s timeout.
	HTTPClient *http.Client
	// Now overrides the clock (tests). Default time.Now.
	Now func() time.Time
}

// Claims are the validated claims of an accepted token.
type Claims struct {
	Issuer    string
	Subject   string
	Audience  []string
	Expiry    time.Time
	NotBefore time.Time
	IssuedAt  time.Time
	Scopes    []string
	// Raw holds every claim as decoded JSON, for callers needing more.
	Raw map[string]any
}

// Verifier validates tokens for one issuer/audience. Safe for concurrent use.
type Verifier struct {
	cfg  Config
	algs map[string]bool

	mu          sync.Mutex
	jwksURL     string
	keys        map[string]jwk // by kid ("" allowed when the set has one key)
	fetchedAt   time.Time
	lastAttempt time.Time
}

// New validates cfg and returns a Verifier. It does no network I/O.
func New(cfg Config) (*Verifier, error) {
	if cfg.Issuer == "" {
		return nil, errors.New("oidc: issuer is required")
	}
	if cfg.Audience == "" {
		return nil, errors.New("oidc: audience is required")
	}
	if cfg.Leeway == 0 {
		cfg.Leeway = 60 * time.Second
	}
	if cfg.MinRefreshInterval == 0 {
		cfg.MinRefreshInterval = 30 * time.Second
	}
	if cfg.MaxKeyAge == 0 {
		cfg.MaxKeyAge = time.Hour
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 10 * time.Second}
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	algList := cfg.Algorithms
	if len(algList) == 0 {
		algList = DefaultAlgorithms
	}
	algs := map[string]bool{}
	for _, a := range algList {
		a = strings.TrimSpace(a)
		if a == "" {
			continue
		}
		if strings.EqualFold(a, "none") || strings.HasPrefix(strings.ToUpper(a), "HS") {
			return nil, fmt.Errorf("oidc: algorithm %q is not allowed (only asymmetric algorithms are supported)", a)
		}
		if _, ok := algHash(a); !ok {
			return nil, fmt.Errorf("oidc: unsupported algorithm %q", a)
		}
		algs[a] = true
	}
	return &Verifier{cfg: cfg, algs: algs, jwksURL: cfg.JWKSURL}, nil
}

// Verify validates token and returns its claims, or an error wrapping one of
// the Err* sentinels.
func (v *Verifier) Verify(ctx context.Context, token string) (*Claims, error) {
	if len(token) > MaxTokenBytes {
		return nil, fmt.Errorf("%w: token exceeds %d bytes", ErrMalformed, MaxTokenBytes)
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, fmt.Errorf("%w: want 3 segments, got %d", ErrMalformed, len(parts))
	}
	var hdr struct {
		Alg string `json:"alg"`
		Kid string `json:"kid"`
		Typ string `json:"typ"`
	}
	if err := decodeSegment(parts[0], &hdr); err != nil {
		return nil, fmt.Errorf("%w: header: %v", ErrMalformed, err)
	}
	if !v.algs[hdr.Alg] {
		return nil, fmt.Errorf("%w: %q", ErrAlgorithm, hdr.Alg)
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, fmt.Errorf("%w: signature encoding: %v", ErrMalformed, err)
	}

	key, err := v.key(ctx, hdr.Kid)
	if err != nil {
		return nil, err
	}
	if key.Alg != "" && key.Alg != hdr.Alg {
		return nil, fmt.Errorf("%w: key %q is for %s, token uses %s", ErrAlgorithm, hdr.Kid, key.Alg, hdr.Alg)
	}
	if err := verifySignature(hdr.Alg, key, []byte(parts[0]+"."+parts[1]), sig); err != nil {
		return nil, err
	}

	// Only now - after the signature checks out - is the payload trusted
	// enough to parse for anything but structure.
	var raw map[string]any
	if err := decodeSegment(parts[1], &raw); err != nil {
		return nil, fmt.Errorf("%w: payload: %v", ErrMalformed, err)
	}
	return v.validateClaims(raw)
}

func (v *Verifier) validateClaims(raw map[string]any) (*Claims, error) {
	c := &Claims{Raw: raw}
	c.Issuer, _ = raw["iss"].(string)
	c.Subject, _ = raw["sub"].(string)
	if c.Issuer != v.cfg.Issuer {
		return nil, fmt.Errorf("%w: got %q", ErrIssuer, c.Issuer)
	}
	switch aud := raw["aud"].(type) {
	case string:
		c.Audience = []string{aud}
	case []any:
		for _, a := range aud {
			if s, ok := a.(string); ok {
				c.Audience = append(c.Audience, s)
			}
		}
	}
	if !contains(c.Audience, v.cfg.Audience) {
		return nil, fmt.Errorf("%w: %v does not contain %q", ErrAudience, c.Audience, v.cfg.Audience)
	}

	now := v.cfg.Now()
	exp, ok := numericDate(raw["exp"])
	if !ok {
		return nil, fmt.Errorf("%w: missing exp", ErrMalformed)
	}
	c.Expiry = exp
	if !now.Before(exp.Add(v.cfg.Leeway)) {
		return nil, fmt.Errorf("%w: at %s", ErrExpired, exp.UTC().Format(time.RFC3339))
	}
	if nbf, ok := numericDate(raw["nbf"]); ok {
		c.NotBefore = nbf
		if now.Add(v.cfg.Leeway).Before(nbf) {
			return nil, fmt.Errorf("%w: nbf %s", ErrNotYetValid, nbf.UTC().Format(time.RFC3339))
		}
	}
	if iat, ok := numericDate(raw["iat"]); ok {
		c.IssuedAt = iat
		if now.Add(v.cfg.Leeway).Before(iat) {
			return nil, fmt.Errorf("%w: iat %s is in the future", ErrNotYetValid, iat.UTC().Format(time.RFC3339))
		}
	}

	scope, _ := raw["scope"].(string)
	c.Scopes = strings.Fields(scope)
	if scp, ok := raw["scp"].([]any); ok { // Azure AD / Okta style
		for _, s := range scp {
			if str, ok := s.(string); ok {
				c.Scopes = append(c.Scopes, str)
			}
		}
	}
	for _, want := range v.cfg.RequiredScopes {
		if !contains(c.Scopes, want) {
			return nil, fmt.Errorf("%w: %q", ErrMissingScope, want)
		}
	}
	return c, nil
}

// key returns the signing key for kid, (re)fetching the JWKS when the cache
// is empty, older than MaxKeyAge, or missing kid - subject to
// MinRefreshInterval between fetch attempts.
func (v *Verifier) key(ctx context.Context, kid string) (jwk, error) {
	v.mu.Lock()
	defer v.mu.Unlock()

	now := v.cfg.Now()
	k, found := v.lookupLocked(kid)
	stale := v.keys == nil || now.Sub(v.fetchedAt) > v.cfg.MaxKeyAge
	if found && !stale {
		return k, nil
	}
	if v.keys == nil || now.Sub(v.lastAttempt) >= v.cfg.MinRefreshInterval {
		v.lastAttempt = now
		if err := v.refreshLocked(ctx); err != nil {
			if found { // keep serving a known key through an IdP blip
				return k, nil
			}
			return jwk{}, fmt.Errorf("%w: %v", ErrKeysUnavail, err)
		}
		k, found = v.lookupLocked(kid)
	}
	if !found {
		return jwk{}, fmt.Errorf("%w: kid %q", ErrUnknownKey, kid)
	}
	return k, nil
}

func (v *Verifier) lookupLocked(kid string) (jwk, bool) {
	if k, ok := v.keys[kid]; ok {
		return k, true
	}
	if kid == "" && len(v.keys) == 1 {
		for _, k := range v.keys {
			return k, true
		}
	}
	return jwk{}, false
}

func (v *Verifier) refreshLocked(ctx context.Context) error {
	if v.jwksURL == "" {
		var disc struct {
			Issuer  string `json:"issuer"`
			JWKSURI string `json:"jwks_uri"`
		}
		url := strings.TrimRight(v.cfg.Issuer, "/") + "/.well-known/openid-configuration"
		if err := v.getJSON(ctx, url, &disc); err != nil {
			return fmt.Errorf("discovery: %w", err)
		}
		// OIDC Discovery 1.0 sec. 4.3: the document's issuer must match.
		if disc.Issuer != v.cfg.Issuer {
			return fmt.Errorf("discovery: issuer %q does not match configured %q", disc.Issuer, v.cfg.Issuer)
		}
		if disc.JWKSURI == "" {
			return errors.New("discovery: no jwks_uri")
		}
		v.jwksURL = disc.JWKSURI
	}
	var set struct {
		Keys []json.RawMessage `json:"keys"`
	}
	if err := v.getJSON(ctx, v.jwksURL, &set); err != nil {
		return fmt.Errorf("jwks: %w", err)
	}
	keys := map[string]jwk{}
	for _, rawKey := range set.Keys {
		k, err := parseJWK(rawKey)
		if err != nil {
			continue // skip keys we can't use (e.g. enc keys, unknown kty)
		}
		keys[k.Kid] = k
	}
	if len(keys) == 0 {
		return errors.New("jwks: no usable signing keys")
	}
	v.keys = keys
	v.fetchedAt = v.cfg.Now()
	return nil
}

func (v *Verifier) getJSON(ctx context.Context, url string, dst any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := v.cfg.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(dst)
}

type jwk struct {
	Kid string
	Alg string
	pub crypto.PublicKey
}

func parseJWK(raw json.RawMessage) (jwk, error) {
	var k struct {
		Kty string `json:"kty"`
		Kid string `json:"kid"`
		Use string `json:"use"`
		Alg string `json:"alg"`
		N   string `json:"n"`
		E   string `json:"e"`
		Crv string `json:"crv"`
		X   string `json:"x"`
		Y   string `json:"y"`
	}
	if err := json.Unmarshal(raw, &k); err != nil {
		return jwk{}, err
	}
	if k.Use != "" && k.Use != "sig" {
		return jwk{}, errors.New("not a signing key")
	}
	out := jwk{Kid: k.Kid, Alg: k.Alg}
	switch k.Kty {
	case "RSA":
		n, err1 := b64Int(k.N)
		e, err2 := b64Int(k.E)
		if err1 != nil || err2 != nil || !e.IsInt64() {
			return jwk{}, errors.New("bad RSA key")
		}
		if n.BitLen() < 2048 {
			return jwk{}, errors.New("RSA key shorter than 2048 bits")
		}
		out.pub = &rsa.PublicKey{N: n, E: int(e.Int64())}
	case "EC":
		var curve elliptic.Curve
		switch k.Crv {
		case "P-256":
			curve = elliptic.P256()
		case "P-384":
			curve = elliptic.P384()
		default:
			return jwk{}, fmt.Errorf("unsupported curve %q", k.Crv)
		}
		x, err1 := b64Int(k.X)
		y, err2 := b64Int(k.Y)
		if err1 != nil || err2 != nil {
			return jwk{}, errors.New("bad EC key")
		}
		pub := &ecdsa.PublicKey{Curve: curve, X: x, Y: y}
		// ECDH() validates that (x, y) is a point on the curve - the
		// non-deprecated way to reject an invalid-curve key.
		if _, err := pub.ECDH(); err != nil {
			return jwk{}, errors.New("EC point not on curve")
		}
		out.pub = pub
	default:
		return jwk{}, fmt.Errorf("unsupported kty %q", k.Kty)
	}
	return out, nil
}

func algHash(alg string) (crypto.Hash, bool) {
	switch alg {
	case "RS256", "PS256", "ES256":
		return crypto.SHA256, true
	case "RS384", "ES384":
		return crypto.SHA384, true
	case "RS512":
		return crypto.SHA512, true
	}
	return 0, false
}

func verifySignature(alg string, key jwk, signingInput, sig []byte) error {
	hash, _ := algHash(alg)
	h := hash.New()
	h.Write(signingInput)
	digest := h.Sum(nil)

	switch pub := key.pub.(type) {
	case *rsa.PublicKey:
		var err error
		switch {
		case strings.HasPrefix(alg, "RS"):
			err = rsa.VerifyPKCS1v15(pub, hash, digest, sig)
		case strings.HasPrefix(alg, "PS"):
			err = rsa.VerifyPSS(pub, hash, digest, sig, &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash})
		default:
			return fmt.Errorf("%w: %s with an RSA key", ErrAlgorithm, alg)
		}
		if err != nil {
			return ErrSignature
		}
		return nil
	case *ecdsa.PublicKey:
		if !strings.HasPrefix(alg, "ES") {
			return fmt.Errorf("%w: %s with an EC key", ErrAlgorithm, alg)
		}
		size := (pub.Curve.Params().BitSize + 7) / 8
		if (alg == "ES256" && size != 32) || (alg == "ES384" && size != 48) {
			return fmt.Errorf("%w: %s with curve %s", ErrAlgorithm, alg, pub.Curve.Params().Name)
		}
		// JWS ECDSA signatures are the fixed-width concatenation r||s
		// (RFC 7518 sec. 3.4), not the ASN.1 DER encoding crypto/ecdsa's
		// VerifyASN1 expects.
		if len(sig) != 2*size {
			return ErrSignature
		}
		r := new(big.Int).SetBytes(sig[:size])
		s := new(big.Int).SetBytes(sig[size:])
		if !ecdsa.Verify(pub, digest, r, s) {
			return ErrSignature
		}
		return nil
	}
	return fmt.Errorf("%w: unsupported key type", ErrAlgorithm)
}

func decodeSegment(seg string, dst any) error {
	b, err := base64.RawURLEncoding.DecodeString(seg)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, dst)
}

func b64Int(s string) (*big.Int, error) {
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(b) == 0 {
		return nil, errors.New("bad base64url integer")
	}
	return new(big.Int).SetBytes(b), nil
}

func numericDate(v any) (time.Time, bool) {
	f, ok := v.(float64)
	if !ok {
		return time.Time{}, false
	}
	sec := int64(f)
	return time.Unix(sec, int64((f-float64(sec))*1e9)), true
}

func contains(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}
