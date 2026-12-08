package transport

import (
	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	any "google.golang.org/protobuf/types/known/anypb"
)

// ResponseVersion holds a v3 DiscoveryResponse.
type ResponseVersion struct {
	V3 *discoveryv3.DiscoveryResponse
}

// Response is the generic response interface
type Response interface {
	GetPayloadVersion() string
	GetNonce() string
	GetTypeURL() string
	GetRequest() *RequestVersion
	Get() *ResponseVersion
	GetResources() []*any.Any
}
