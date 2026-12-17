package oidc

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// testIdP is a minimal OIDC provider: discovery + JWKS, with rotatable keys.
type testIdP struct {
	srv       *httptest.Server
	mu        sync.Mutex
	keys      []map[string]any
	jwksHits  atomic.Int64
	discovery atomic.Int64
}

func newTestIdP(t *testing.T) *testIdP {
	idp := &testIdP{}
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		idp.discovery.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]string{"issuer": idp.srv.URL, "jwks_uri": idp.srv.URL + "/jwks"})
	})
	mux.HandleFunc("/jwks", func(w http.ResponseWriter, r *http.Request) {
		idp.jwksHits.Add(1)
		idp.mu.Lock()
		defer idp.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": idp.keys})
	})
	idp.srv = httptest.NewServer(mux)
	t.Cleanup(idp.srv.Close)
	return idp
}

func (idp *testIdP) setKeys(keys ...map[string]any) {
	idp.mu.Lock()
	defer idp.mu.Unlock()
	idp.keys = keys
}

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func rsaJWK(kid string, k *rsa.PrivateKey) map[string]any {
	return map[string]any{"kty": "RSA", "kid": kid, "use": "sig", "n": b64(k.N.Bytes()), "e": b64(big.NewInt(int64(k.E)).Bytes())}
}

func ecJWK(kid string, k *ecdsa.PrivateKey) map[string]any {
	size := (k.Curve.Params().BitSize + 7) / 8
	x, y := make([]byte, size), make([]byte, size)
	k.X.FillBytes(x)
	k.Y.FillBytes(y)
	return map[string]any{"kty": "EC", "kid": kid, "crv": k.Curve.Params().Name, "x": b64(x), "y": b64(y)}
}

func sign(t *testing.T, alg, kid string, key crypto.Signer, claims map[string]any) string {
	t.Helper()
	hdr, _ := json.Marshal(map[string]string{"alg": alg, "kid": kid, "typ": "JWT"})
	body, _ := json.Marshal(claims)
	input := b64(hdr) + "." + b64(body)
	h, _ := algHash(alg)
	hh := h.New()
	hh.Write([]byte(input))
	digest := hh.Sum(nil)
	var sig []byte
	var err error
	switch k := key.(type) {
	case *rsa.PrivateKey:
		if strings.HasPrefix(alg, "PS") {
			sig, err = rsa.SignPSS(rand.Reader, k, h, digest, &rsa.PSSOptions{SaltLength: rsa.PSSSaltLengthEqualsHash})
		} else {
			sig, err = rsa.SignPKCS1v15(rand.Reader, k, h, digest)
		}
	case *ecdsa.PrivateKey:
		var r, s *big.Int
		r, s, err = ecdsa.Sign(rand.Reader, k, digest)
		size := (k.Curve.Params().BitSize + 7) / 8
		sig = make([]byte, 2*size)
		r.FillBytes(sig[:size])
		s.FillBytes(sig[size:])
	}
	if err != nil {
		t.Fatal(err)
	}
	return input + "." + b64(sig)
}

type fixture struct {
	idp    *testIdP
	rsaKey *rsa.PrivateKey
	ecKey  *ecdsa.PrivateKey
	v      *Verifier
	now    time.Time
}

func newFixture(t *testing.T, mutate func(*Config)) *fixture {
	t.Helper()
	idp := newTestIdP(t)
	rk, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	ek, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	idp.setKeys(rsaJWK("rsa-1", rk), ecJWK("ec-1", ek))
	f := &fixture{idp: idp, rsaKey: rk, ecKey: ek, now: time.Unix(1_800_000_000, 0)}
	cfg := Config{Issuer: idp.srv.URL, Audience: "gpu-telemetry-api", Now: func() time.Time { return f.now }}
	if mutate != nil {
		mutate(&cfg)
	}
	f.v, err = New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *fixture) claims() map[string]any {
	return map[string]any{
		"iss": f.idp.srv.URL, "sub": "alice", "aud": "gpu-telemetry-api",
		"exp": f.now.Add(time.Hour).Unix(), "iat": f.now.Unix(), "nbf": f.now.Unix(),
		"scope": "openid telemetry:read",
	}
}

func TestVerifyAcceptsValidTokens(t *testing.T) {
	f := newFixture(t, nil)
	ctx := context.Background()
	for _, tc := range []struct {
		alg, kid string
		key      crypto.Signer
	}{
		{"RS256", "rsa-1", f.rsaKey},
		{"PS256", "rsa-1", f.rsaKey},
		{"RS512", "rsa-1", f.rsaKey},
		{"ES256", "ec-1", f.ecKey},
	} {
		c, err := f.v.Verify(ctx, sign(t, tc.alg, tc.kid, tc.key, f.claims()))
		if err != nil {
			t.Fatalf("%s: %v", tc.alg, err)
		}
		if c.Subject != "alice" || len(c.Scopes) != 2 {
			t.Fatalf("%s: unexpected claims %+v", tc.alg, c)
		}
	}
	if f.idp.discovery.Load() != 1 || f.idp.jwksHits.Load() != 1 {
		t.Fatalf("keys should be discovered and fetched once and cached: discovery=%d jwks=%d", f.idp.discovery.Load(), f.idp.jwksHits.Load())
	}
}

func TestVerifyRejects(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.RequiredScopes = []string{"telemetry:read"} })
	ctx := context.Background()
	good := func(mut func(map[string]any)) string {
		c := f.claims()
		mut(c)
		return sign(t, "RS256", "rsa-1", f.rsaKey, c)
	}
	otherKey, _ := rsa.GenerateKey(rand.Reader, 2048)

	valid := good(func(map[string]any) {})
	parts := strings.Split(valid, ".")
	tamperedPayload, _ := json.Marshal(map[string]any{"iss": f.idp.srv.URL, "sub": "mallory", "aud": "gpu-telemetry-api", "exp": f.now.Add(time.Hour).Unix(), "scope": "telemetry:read"})

	// alg confusion: HS256 "signed" with the RSA public key's bytes as the secret.
	hsHdr, _ := json.Marshal(map[string]string{"alg": "HS256", "kid": "rsa-1"})
	hsBody, _ := json.Marshal(f.claims())
	hsInput := b64(hsHdr) + "." + b64(hsBody)
	mac := hmac.New(sha256.New, f.rsaKey.N.Bytes())
	mac.Write([]byte(hsInput))
	hsToken := hsInput + "." + b64(mac.Sum(nil))

	noneHdr, _ := json.Marshal(map[string]string{"alg": "none"})
	noneToken := b64(noneHdr) + "." + b64(hsBody) + "."

	cases := []struct {
		name  string
		token string
		want  error
	}{
		{"garbage", "not-a-jwt", ErrMalformed},
		{"oversized", strings.Repeat("a", MaxTokenBytes+1), ErrMalformed},
		{"alg none", noneToken, ErrAlgorithm},
		{"alg confusion HS256", hsToken, ErrAlgorithm},
		{"tampered payload", parts[0] + "." + b64(tamperedPayload) + "." + parts[2], ErrSignature},
		{"signed by unknown key, known kid", sign(t, "RS256", "rsa-1", otherKey, f.claims()), ErrSignature},
		{"RS256 with EC kid", sign(t, "RS256", "ec-1", f.rsaKey, f.claims()), ErrAlgorithm},
		{"wrong issuer", good(func(c map[string]any) { c["iss"] = "https://evil.example" }), ErrIssuer},
		{"wrong audience", good(func(c map[string]any) { c["aud"] = "another-app" }), ErrAudience},
		{"missing audience", good(func(c map[string]any) { delete(c, "aud") }), ErrAudience},
		{"expired", good(func(c map[string]any) { c["exp"] = f.now.Add(-2 * time.Minute).Unix() }), ErrExpired},
		{"missing exp", good(func(c map[string]any) { delete(c, "exp") }), ErrMalformed},
		{"nbf in future", good(func(c map[string]any) { c["nbf"] = f.now.Add(5 * time.Minute).Unix() }), ErrNotYetValid},
		{"iat in future", good(func(c map[string]any) { c["iat"] = f.now.Add(5 * time.Minute).Unix() }), ErrNotYetValid},
		{"missing scope", good(func(c map[string]any) { c["scope"] = "openid" }), ErrMissingScope},
	}
	for _, tc := range cases {
		_, err := f.v.Verify(ctx, tc.token)
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
	}

	// Within leeway is accepted (clock skew between IdP and API).
	if _, err := f.v.Verify(ctx, good(func(c map[string]any) { c["exp"] = f.now.Add(-30 * time.Second).Unix() })); err != nil {
		t.Errorf("exp within leeway rejected: %v", err)
	}
	// aud as an array containing ours is accepted; scp array is honored.
	if _, err := f.v.Verify(ctx, good(func(c map[string]any) {
		c["aud"] = []string{"other", "gpu-telemetry-api"}
		delete(c, "scope")
		c["scp"] = []string{"telemetry:read"}
	})); err != nil {
		t.Errorf("aud array / scp array rejected: %v", err)
	}
}

func TestKeyRotationRefreshesOncePerInterval(t *testing.T) {
	f := newFixture(t, nil)
	ctx := context.Background()
	if _, err := f.v.Verify(ctx, sign(t, "RS256", "rsa-1", f.rsaKey, f.claims())); err != nil {
		t.Fatal(err)
	}
	if f.idp.jwksHits.Load() != 1 {
		t.Fatalf("jwks hits = %d", f.idp.jwksHits.Load())
	}

	// IdP rotates to a new key the verifier hasn't seen. Inside
	// MinRefreshInterval the unknown kid is refused without a refetch, so
	// random kids can't be used to hammer the IdP.
	newKey, _ := rsa.GenerateKey(rand.Reader, 2048)
	f.idp.setKeys(rsaJWK("rsa-2", newKey))
	rotated := sign(t, "RS256", "rsa-2", newKey, f.claims())
	if _, err := f.v.Verify(ctx, rotated); !errors.Is(err, ErrUnknownKey) {
		t.Fatalf("inside refresh interval: got %v", err)
	}
	if f.idp.jwksHits.Load() != 1 {
		t.Fatal("refetched inside MinRefreshInterval")
	}

	f.now = f.now.Add(31 * time.Second)
	if _, err := f.v.Verify(ctx, sign(t, "RS256", "rsa-2", newKey, f.claims())); err != nil {
		t.Fatalf("after refresh interval, rotated key should verify: %v", err)
	}
	if f.idp.jwksHits.Load() != 2 {
		t.Fatalf("jwks hits = %d, want 2", f.idp.jwksHits.Load())
	}
	// The old key is gone from the IdP's set, so it's no longer trusted.
	if _, err := f.v.Verify(ctx, sign(t, "RS256", "rsa-1", f.rsaKey, f.claims())); !errors.Is(err, ErrUnknownKey) {
		t.Fatalf("retired key still accepted: %v", err)
	}
}

func TestIdPUnavailable(t *testing.T) {
	f := newFixture(t, nil)
	tok := sign(t, "RS256", "rsa-1", f.rsaKey, f.claims())
	f.idp.srv.Close()
	if _, err := f.v.Verify(context.Background(), tok); !errors.Is(err, ErrKeysUnavail) {
		t.Fatalf("got %v, want ErrKeysUnavail", err)
	}
}

func TestExplicitJWKSURLSkipsDiscovery(t *testing.T) {
	f := newFixture(t, func(c *Config) { c.JWKSURL = c.Issuer + "/jwks" })
	if _, err := f.v.Verify(context.Background(), sign(t, "ES256", "ec-1", f.ecKey, f.claims())); err != nil {
		t.Fatal(err)
	}
	if f.idp.discovery.Load() != 0 {
		t.Fatal("discovery used despite explicit JWKS URL")
	}
}

func TestNewValidatesConfig(t *testing.T) {
	for _, cfg := range []Config{
		{Audience: "a"},
		{Issuer: "i"},
		{Issuer: "i", Audience: "a", Algorithms: []string{"HS256"}},
		{Issuer: "i", Audience: "a", Algorithms: []string{"none"}},
		{Issuer: "i", Audience: "a", Algorithms: []string{"EdDSA"}},
	} {
		if _, err := New(cfg); err == nil {
			t.Errorf("New(%+v) accepted an invalid config", cfg)
		}
	}
	// A restricted algorithm list is enforced.
	f := newFixture(t, func(c *Config) { c.Algorithms = []string{"ES256"} })
	if _, err := f.v.Verify(context.Background(), sign(t, "RS256", "rsa-1", f.rsaKey, f.claims())); !errors.Is(err, ErrAlgorithm) {
		t.Fatalf("RS256 accepted with Algorithms=[ES256]: %v", err)
	}
}
