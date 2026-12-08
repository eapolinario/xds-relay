package transport

import (
	"testing"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	"github.com/envoyproxy/xds-relay/internal/pkg/stats"
	"github.com/stretchr/testify/assert"
	"google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/types/known/structpb"
)

const (
	nodeID          = "1"
	resourceName    = "route"
	resourceVersion = "version"
	cluster         = "cluster"
	region          = "region"
	zone            = "zone"
	subzone         = "subzone"
)

var requestV3 = discoveryv3.DiscoveryRequest{
	Node: &corev3.Node{
		Id:       nodeID,
		Metadata: &structpb.Struct{Fields: map[string]*structpb.Value{"a": nil}},
		Cluster:  cluster,
		Locality: &corev3.Locality{Region: region, Zone: zone, SubZone: subzone},
	},
	ResourceNames: []string{resourceName},
	TypeUrl:       "typeUrl",
	VersionInfo:   resourceVersion,
	ErrorDetail:   &status.Status{Code: 0},
	ResponseNonce: "1",
}

func TestRequestV3(t *testing.T) {
	request := NewRequestV3(&requestV3)
	assert.Equal(t, []string{resourceName}, request.GetResourceNames())
	assert.Equal(t, "typeUrl", request.GetTypeURL())
	assert.Equal(t, resourceVersion, request.GetVersionInfo())
	assert.Equal(t, nodeID, request.GetNodeID())
	assert.Equal(t, requestV3.Node.Metadata, request.GetNodeMetadata())
	assert.Equal(t, cluster, request.GetCluster())
	assert.Equal(t, requestV3.ErrorDetail, request.GetError())
	assert.Equal(t, &Locality{Region: region, Zone: zone, SubZone: subzone}, request.GetLocality())
	assert.Equal(t, "1", request.GetResponseNonce())
	assert.Equal(t, &requestV3, request.GetRaw().V3)
	assert.NotNil(t, request.CreateWatch(stats.NewMockScope("mockwatch")).GetChannel().V3)
}
