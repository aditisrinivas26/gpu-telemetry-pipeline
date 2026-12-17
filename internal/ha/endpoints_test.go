package ha

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// labelValueRE is the API server's label-value validation.
var labelValueRE = regexp.MustCompile(`^(([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9])?$`)

// fakeSlices implements GET/POST/PUT for discovery.k8s.io/v1 EndpointSlices.
type fakeSlices struct {
	mu     sync.Mutex
	slices map[string]*endpointSlice
	rv     int
	writes int
}

func (f *fakeSlices) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !strings.Contains(r.URL.Path, "/apis/discovery.k8s.io/v1/namespaces/ns/endpointslices") {
		http.Error(w, "wrong path "+r.URL.Path, 400)
		return
	}
	name := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
	switch r.Method {
	case http.MethodGet:
		s, ok := f.slices[name]
		if !ok {
			http.Error(w, "nf", 404)
			return
		}
		_ = json.NewEncoder(w).Encode(s)
	case http.MethodPost, http.MethodPut:
		var s endpointSlice
		_ = json.NewDecoder(r.Body).Decode(&s)
		for k, v := range s.Metadata.Labels {
			if !labelValueRE.MatchString(v) || len(v) > 63 {
				http.Error(w, "invalid label value for "+k+": "+v, http.StatusUnprocessableEntity)
				return
			}
		}
		if r.Method == http.MethodPut && (f.slices[name] == nil || f.slices[name].Metadata.ResourceVersion != s.Metadata.ResourceVersion) {
			http.Error(w, "conflict", 409)
			return
		}
		f.rv++
		f.writes++
		s.Metadata.ResourceVersion = strconv.Itoa(f.rv)
		f.slices[s.Metadata.Name] = &s
		_ = json.NewEncoder(w).Encode(s)
	}
}

func TestPublishLeaderEndpoint(t *testing.T) {
	fs := &fakeSlices{slices: map[string]*endpointSlice{}}
	srv := httptest.NewServer(fs)
	defer srv.Close()
	e, err := NewLeaseElector(Config{Namespace: "ns", Name: "l", Identity: "a", Host: srv.URL, Token: "t", HTTPClient: srv.Client(),
		LeaseDuration: time.Second, RenewDeadline: 500 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := e.PublishLeaderEndpoint(ctx, "broker", "10.0.0.1", "mq", 9090); err != nil {
		t.Fatal(err)
	}
	s := fs.slices["broker-leader"]
	if s == nil || s.Metadata.Labels["kubernetes.io/service-name"] != "broker" || s.Endpoints[0].Addresses[0] != "10.0.0.1" ||
		!s.Endpoints[0].Conditions.Ready || s.Ports[0].Port != 9090 || s.Ports[0].Name != "mq" || s.AddressType != "IPv4" {
		t.Fatalf("created slice wrong: %+v", s)
	}
	// Idempotent: re-publishing the same leader writes nothing.
	if err := e.PublishLeaderEndpoint(ctx, "broker", "10.0.0.1", "mq", 9090); err != nil || fs.writes != 1 {
		t.Fatalf("re-publish wrote again (writes=%d, err=%v)", fs.writes, err)
	}
	// A new leader replaces the address.
	if err := e.PublishLeaderEndpoint(ctx, "broker", "10.0.0.2", "mq", 9090); err != nil {
		t.Fatal(err)
	}
	if got := fs.slices["broker-leader"].Endpoints[0].Addresses[0]; got != "10.0.0.2" || fs.writes != 2 {
		t.Fatalf("after failover slice points at %s (writes=%d)", got, fs.writes)
	}
}
