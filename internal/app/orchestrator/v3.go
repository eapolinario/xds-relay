package orchestrator

import (
	"context"
	"strings"
	"sync"

	// Register v3 resource types so Any.UnmarshalNew resolves resource names for subscription filtering.
	_ "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	_ "github.com/envoyproxy/go-control-plane/envoy/config/endpoint/v3"
	_ "github.com/envoyproxy/go-control-plane/envoy/config/listener/v3"
	_ "github.com/envoyproxy/go-control-plane/envoy/config/route/v3"
	discovery "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	gcpv3 "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	"github.com/envoyproxy/xds-relay/internal/app/transport"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

var _ gcpv3.Cache = &V3{}

// V3 cache wraps a shared cache
type V3 struct {
	orchestrator Orchestrator
}

// NewV3 creates a shared cache for v3 requests.
func NewV3(o Orchestrator) *V3 {
	return &V3{
		orchestrator: o,
	}
}

// CreateWatch is the grpc backed xds handler
func (v *V3) CreateWatch(r *gcpv3.Request, sub gcpv3.Subscription, out chan gcpv3.Response) (func(), error) {
	req := transport.NewRequestV3(r)
	var (
		w           transport.Watch
		cancelWatch func()
	)
	if o, ok := v.orchestrator.(*orchestrator); ok {
		w, cancelWatch = o.createWatch(req, sub)
	} else {
		w, cancelWatch = v.orchestrator.CreateWatch(req)
	}
	if w == nil {
		return nil, status.Error(codes.Unavailable, "failed to create watch")
	}

	done := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		in := w.GetChannel().V3
		var pending gcpv3.Response
		var send chan gcpv3.Response
		failed := false
		for {
			if failed && pending == nil {
				select {
				case out <- nil:
				case <-done:
				}
				return
			}
			select {
			case <-done:
				return
			case response, ok := <-in:
				if !ok {
					failed = true
					in = nil
					continue
				}
				discoveryResponse, err := response.GetDiscoveryResponse()
				if err != nil || discoveryResponse == nil {
					failed = true
					in = nil
					continue
				}
				// The server assigns a nonce to the response; each watch needs its own copy.
				pending = buildPassthroughResponse(r, sub, discoveryResponse)
				send = out
			case send <- pending:
				pending = nil
				send = nil
			}
		}
	}()

	var once sync.Once
	return func() {
		once.Do(func() {
			close(done)
			if cancelWatch != nil {
				cancelWatch()
			}
			<-stopped
		})
	}, nil
}

func buildPassthroughResponse(
	r *gcpv3.Request,
	sub gcpv3.Subscription,
	response *discovery.DiscoveryResponse,
) *gcpv3.PassthroughResponse {
	cloned := proto.Clone(response).(*discovery.DiscoveryResponse)
	if sub == nil {
		return &gcpv3.PassthroughResponse{
			Request:           r,
			DiscoveryResponse: cloned,
		}
	}

	wildcard := sub.IsWildcard()
	subscribed := sub.SubscribedResources()
	prefixes := sub.SubscribedPrefixes()
	returned := make(map[string]string, len(cloned.Resources))
	version := cloned.GetVersionInfo()

	if wildcard {
		for _, wire := range cloned.Resources {
			if name, ok := resourceName(wire); ok {
				returned[name] = version
			}
		}
	} else {
		filtered := make([]*anypb.Any, 0, len(cloned.Resources))
		for _, wire := range cloned.Resources {
			name, ok := resourceName(wire)
			if !ok {
				filtered = append(filtered, wire)
				continue
			}
			if matchesSubscription(name, subscribed, prefixes) {
				filtered = append(filtered, wire)
				returned[name] = version
			}
		}
		cloned.Resources = filtered
	}

	return &gcpv3.PassthroughResponse{
		Request:           r,
		DiscoveryResponse: cloned,
		ReturnedResources: returned,
	}
}

func hasUnreturnedSubscribedResource(resp transport.Response, sub gcpv3.Subscription) bool {
	returned := sub.ReturnedResources()
	wildcard := sub.IsWildcard()
	subscribed := sub.SubscribedResources()
	prefixes := sub.SubscribedPrefixes()
	for _, wire := range resp.GetResources() {
		name, ok := resourceName(wire)
		if !ok {
			continue
		}
		if !wildcard && !matchesSubscription(name, subscribed, prefixes) {
			continue
		}
		if _, alreadyReturned := returned[name]; !alreadyReturned {
			return true
		}
	}
	return false
}

func resourceName(wire *anypb.Any) (string, bool) {
	if wire == nil {
		return "", false
	}
	msg, err := wire.UnmarshalNew()
	if err != nil {
		return "", false
	}
	name := gcpv3.GetResourceName(msg)
	return name, name != ""
}

func matchesSubscription(name string, subscribed, prefixes map[string]struct{}) bool {
	if _, ok := subscribed[name]; ok {
		return true
	}
	for prefix := range prefixes {
		if strings.HasPrefix(name, prefix) {
			return true
		}
	}
	return false
}

// CreateDeltaWatch rejects incremental xDS, which the relay does not support.
func (v *V3) CreateDeltaWatch(*gcpv3.DeltaRequest, gcpv3.Subscription, chan gcpv3.DeltaResponse) (func(), error) {
	return nil, status.Error(codes.Unimplemented, "delta xDS is not supported")
}

// Fetch implements the polling method of the config cache using a non-empty request.
func (v *V3) Fetch(context.Context, *discovery.DiscoveryRequest) (gcpv3.Response, error) {
	return nil, status.Error(codes.Unimplemented, "fetch is not supported")
}
