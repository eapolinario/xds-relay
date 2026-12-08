package transport

import (
	"testing"

	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/types/known/anypb"
)

func TestResponseV3(t *testing.T) {
	response := &discoveryv3.DiscoveryResponse{
		VersionInfo: resourceVersion,
		TypeUrl:     "typeUrl",
		Resources:   []*anypb.Any{},
		Nonce:       "nonce",
	}
	wrapped := NewResponseV3(&requestV3, response)
	assert.Equal(t, resourceVersion, wrapped.GetPayloadVersion())
	assert.Equal(t, "nonce", wrapped.GetNonce())
	assert.Equal(t, "typeUrl", wrapped.GetTypeURL())
	assert.Equal(t, &requestV3, wrapped.GetRequest().V3)
	assert.Equal(t, response, wrapped.Get().V3)
	assert.Equal(t, response.Resources, wrapped.GetResources())
}
