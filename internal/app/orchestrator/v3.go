package orchestrator

import (
	"context"
	"sync"

	discovery "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	gcpv3 "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	"github.com/envoyproxy/xds-relay/internal/app/transport"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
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
func (v *V3) CreateWatch(r *gcpv3.Request, _ gcpv3.Subscription, out chan gcpv3.Response) (func(), error) {
	req := transport.NewRequestV3(r)
	w, cancelWatch := v.orchestrator.CreateWatch(req)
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
				pending = &gcpv3.PassthroughResponse{
					Request:           r,
					DiscoveryResponse: proto.Clone(discoveryResponse).(*discovery.DiscoveryResponse),
				}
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

// CreateDeltaWatch rejects incremental xDS, which the relay does not support.
func (v *V3) CreateDeltaWatch(*gcpv3.DeltaRequest, gcpv3.Subscription, chan gcpv3.DeltaResponse) (func(), error) {
	return nil, status.Error(codes.Unimplemented, "delta xDS is not supported")
}

// Fetch implements the polling method of the config cache using a non-empty request.
func (v *V3) Fetch(context.Context, *discovery.DiscoveryRequest) (gcpv3.Response, error) {
	return nil, status.Error(codes.Unimplemented, "fetch is not supported")
}
