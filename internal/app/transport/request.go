package transport

import (
	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	"github.com/uber-go/tally/v4"
	status "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

// RequestVersion holds a v3 DiscoveryRequest.
type RequestVersion struct {
	V3 *discoveryv3.DiscoveryRequest
}

// Locality contains the locality fields used by the mapper.
type Locality struct {
	Region  string
	Zone    string
	SubZone string
}

// Request is the interface for a discovery request.
type Request interface {
	GetResourceNames() []string
	GetTypeURL() string
	GetVersionInfo() string
	GetNodeID() string
	GetNodeMetadata() *structpb.Struct
	GetCluster() string
	GetError() *status.Status
	GetLocality() *Locality
	GetResponseNonce() string
	GetRaw() *RequestVersion
	CreateWatch(scope tally.Scope) Watch
}
