package ha

import (
	"context"
	"fmt"
	"net/http"
	"strings"
)

// LeaderEndpointManagedBy labels EndpointSlices this package writes. It is
// a label *value*, so it may not contain '/' (the API server rejects the
// object with 422 - caught on a real cluster, not by the fake API server,
// which now validates label values too).
const LeaderEndpointManagedBy = "leader-election.gpu-telemetry.io"

// endpointSlice is the subset of discovery.k8s.io/v1 EndpointSlice used to
// route a selector-less Service to the current leader.
type endpointSlice struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Metadata   struct {
		Name            string            `json:"name"`
		Namespace       string            `json:"namespace"`
		ResourceVersion string            `json:"resourceVersion,omitempty"`
		Labels          map[string]string `json:"labels"`
	} `json:"metadata"`
	AddressType string `json:"addressType"`
	Ports       []struct {
		Name     string `json:"name"`
		Port     int    `json:"port"`
		Protocol string `json:"protocol"`
	} `json:"ports"`
	Endpoints []struct {
		Addresses  []string `json:"addresses"`
		Conditions struct {
			Ready bool `json:"ready"`
		} `json:"conditions"`
	} `json:"endpoints"`
}

// PublishLeaderEndpoint points the selector-less Service `service` at
// ip:port by writing its EndpointSlice (named service+"-leader"), creating
// it if needed and doing nothing if it already says exactly that.
//
// This is how broker clients reach only the leader while every broker pod -
// leader or synced standby - reports Ready: readiness keeps meaning
// "healthy", so Deployment rollouts and PodDisruptionBudgets work normally
// (routing by readiness instead would leave the standby permanently
// unready, which stalls every rollout), and the leader alone decides where
// traffic goes. The leader re-asserts it on every renewal, so a stale slice
// left by a crashed leader is corrected by the next one within a retry
// period of taking over.
func (e *LeaseElector) PublishLeaderEndpoint(ctx context.Context, service, ip, portName string, port int) error {
	name := service + "-leader"
	url := fmt.Sprintf("%s/apis/discovery.k8s.io/v1/namespaces/%s/endpointslices", strings.TrimRight(e.cfg.Host, "/"), e.cfg.Namespace)
	var want endpointSlice
	want.APIVersion, want.Kind = "discovery.k8s.io/v1", "EndpointSlice"
	want.Metadata.Name, want.Metadata.Namespace = name, e.cfg.Namespace
	want.Metadata.Labels = map[string]string{"kubernetes.io/service-name": service, "endpointslice.kubernetes.io/managed-by": LeaderEndpointManagedBy}
	want.AddressType = "IPv4"
	want.Ports = []struct {
		Name     string `json:"name"`
		Port     int    `json:"port"`
		Protocol string `json:"protocol"`
	}{{Name: portName, Port: port, Protocol: "TCP"}}
	ep := struct {
		Addresses  []string `json:"addresses"`
		Conditions struct {
			Ready bool `json:"ready"`
		} `json:"conditions"`
	}{Addresses: []string{ip}}
	ep.Conditions.Ready = true
	want.Endpoints = append(want.Endpoints, ep)

	var cur endpointSlice
	status, err := e.doJSON(ctx, http.MethodGet, url+"/"+name, nil, &cur)
	if status == http.StatusNotFound {
		_, err = e.doJSON(ctx, http.MethodPost, url, want, nil)
		return err
	}
	if err != nil {
		return err
	}
	if len(cur.Endpoints) == 1 && len(cur.Endpoints[0].Addresses) == 1 && cur.Endpoints[0].Addresses[0] == ip &&
		cur.Endpoints[0].Conditions.Ready && len(cur.Ports) == 1 && cur.Ports[0].Port == port {
		return nil // already correct
	}
	want.Metadata.ResourceVersion = cur.Metadata.ResourceVersion
	_, err = e.doJSON(ctx, http.MethodPut, url+"/"+name, want, nil)
	return err
}
