package stringify

import (
	"testing"

	core "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	discovery "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	"github.com/stretchr/testify/assert"
)

func TestInterfaceToString(t *testing.T) {
	testRequest := discovery.DiscoveryRequest{
		VersionInfo: "version_A",
		Node: &core.Node{
			Id:      "id_A",
			Cluster: "cluster_A",
		},
		ResourceNames: []string{"resource_A"},
		TypeUrl:       "typeURL_A",
		ResponseNonce: "nonce_A",
	}
	requestString, err := InterfaceToString(&testRequest)
	assert.NoError(t, err)
	assert.Equal(t, `{
  "version_info": "version_A",
  "node": {
    "id": "id_A",
    "cluster": "cluster_A",
    "UserAgentVersionType": null
  },
  "resource_names": [
    "resource_A"
  ],
  "type_url": "typeURL_A",
  "response_nonce": "nonce_A"
}`, requestString)
}

func TestInterfaceToString_UnknownTypeError(t *testing.T) {
	requestMapString, err := InterfaceToString(make(chan int))
	assert.EqualError(t, err, "json: unsupported type: chan int")
	assert.Equal(t, "", requestMapString)
}
