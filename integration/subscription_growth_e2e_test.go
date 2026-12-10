//go:build end2end && docker

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	endpointservice "github.com/envoyproxy/go-control-plane/envoy/service/endpoint/v3"
	routeservice "github.com/envoyproxy/go-control-plane/envoy/service/route/v3"
	"github.com/envoyproxy/go-control-plane/pkg/cache/types"
	gcpcachev3 "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	resourcev3 "github.com/envoyproxy/go-control-plane/pkg/resource/v3"
	testresourcev3 "github.com/envoyproxy/go-control-plane/pkg/test/resource/v3"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func TestSotWSubscriptionGrowthPreservesExistingResources(t *testing.T) {
	for _, api := range []struct {
		kind    string
		service *grpc.ServiceDesc
	}{
		{resourcev3.EndpointType, &endpointservice.EndpointDiscoveryService_ServiceDesc},
		{resourcev3.RouteType, &routeservice.RouteDiscoveryService_ServiceDesc},
	} {
		t.Run(api.kind, func(t *testing.T) {
			// Rapid reduced the generated failure to the two-name transition [A] -> [A, B].
			runSotWSubscriptionGrowth(t, api.kind, api.service, []string{"item-00", "item-04"})
		})
	}
}

func runSotWSubscriptionGrowth(t *testing.T, kind string, service *grpc.ServiceDesc, names []string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	origin := startManagementServer(t)
	client := &http.Client{Timeout: 500 * time.Millisecond}
	t.Cleanup(client.CloseIdleConnections)
	relay := startRelayInstance(t, ctx, origin.address)
	relay.waitReady(t, ctx, client)
	connections := make([]*grpc.ClientConn, 2)
	for i, address := range []string{origin.address, relay.address()} {
		connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		connections[i] = connection
		t.Cleanup(func() { require.NoError(t, connection.Close()) })
	}

	node := &corev3.Node{Id: "subscription-growth", Cluster: "subscription-growth"}
	initialVersion, expandedVersion := "subscription-v1", "subscription-v2"
	publish := func(version string) map[string]proto.Message {
		resources := map[resourcev3.Type][]types.Resource{kind: {}}
		expected := make(map[string]proto.Message, len(names))
		for i, name := range names {
			resource := makeSubscriptionResource(kind, name, i+int(version[len(version)-1]-'0'))
			resources[kind] = append(resources[kind], resource)
			expected[name] = proto.Clone(resource)
		}
		snapshot, err := gcpcachev3.NewSnapshot(version, resources)
		require.NoError(t, err)
		require.NoError(t, origin.cache.SetSnapshot(ctx, node.Id, snapshot))
		return expected
	}
	initialExpected := publish(initialVersion)

	streams := make([]grpc.ClientStream, len(connections))
	initialResponses := make([]*discoveryv3.DiscoveryResponse, len(connections))
	for i, connection := range connections {
		streams[i], initialResponses[i] = openSubscriptionGrowthStream(t, ctx, connection, service, kind, node, names[:1])
		require.Equal(t, initialVersion, initialResponses[i].VersionInfo)
		require.NoError(t, compareSotWResources(initialResponses[i], map[string]proto.Message{
			names[0]: initialExpected[names[0]],
		}))
	}

	for i, stream := range streams {
		require.NoError(t, stream.SendMsg(&discoveryv3.DiscoveryRequest{
			Node: node, TypeUrl: kind, ResourceNames: names,
			VersionInfo: initialResponses[i].VersionInfo, ResponseNonce: initialResponses[i].Nonce,
		}))
	}

	// Both a direct client and a relayed client should receive newly subscribed
	// resources without waiting for an origin update. ACK both responses so the
	// next checkpoint tests the complete expanded set on a subsequent version.
	directAddition := new(discoveryv3.DiscoveryResponse)
	require.NoError(t, streams[0].RecvMsg(directAddition))
	require.Equal(t, initialVersion, directAddition.VersionInfo)
	require.NoError(t, compareSotWResources(directAddition, resourceSubset(initialExpected, names[1:])))
	require.NoError(t, streams[0].SendMsg(&discoveryv3.DiscoveryRequest{
		Node: node, TypeUrl: kind, ResourceNames: names,
		VersionInfo: directAddition.VersionInfo, ResponseNonce: directAddition.Nonce,
	}))

	relayExpansion := new(discoveryv3.DiscoveryResponse)
	require.NoError(t, streams[1].RecvMsg(relayExpansion))
	require.Equal(t, initialVersion, relayExpansion.VersionInfo)
	require.NoError(t, compareSotWResources(relayExpansion, initialExpected))
	require.NoError(t, streams[1].SendMsg(&discoveryv3.DiscoveryRequest{
		Node: node, TypeUrl: kind, ResourceNames: names,
		VersionInfo: relayExpansion.VersionInfo, ResponseNonce: relayExpansion.Nonce,
	}))

	// A narrow subscriber sharing the same aggregated key must receive only its
	// own requested subset, and expanding it must be served directly from cache.
	narrowStream, narrowInitial := openSubscriptionGrowthStream(t, ctx, connections[1], service, kind, node, names[:1])
	require.Equal(t, initialVersion, narrowInitial.VersionInfo)
	require.NoError(t, compareSotWResources(narrowInitial, resourceSubset(initialExpected, names[:1])))
	require.NoError(t, narrowStream.SendMsg(&discoveryv3.DiscoveryRequest{
		Node: node, TypeUrl: kind, ResourceNames: names[:1],
		VersionInfo: narrowInitial.VersionInfo, ResponseNonce: narrowInitial.Nonce,
	}))

	cachedExpandedStream, cachedExpandedResp := openSubscriptionGrowthStream(
		t, ctx, connections[1], service, kind, node, names[:1])
	require.Equal(t, initialVersion, cachedExpandedResp.VersionInfo)
	require.NoError(t, compareSotWResources(cachedExpandedResp, resourceSubset(initialExpected, names[:1])))
	require.NoError(t, cachedExpandedStream.SendMsg(&discoveryv3.DiscoveryRequest{
		Node: node, TypeUrl: kind, ResourceNames: names,
		VersionInfo: cachedExpandedResp.VersionInfo, ResponseNonce: cachedExpandedResp.Nonce,
	}))
	cachedExpansion := new(discoveryv3.DiscoveryResponse)
	require.NoError(t, cachedExpandedStream.RecvMsg(cachedExpansion))
	require.Equal(t, initialVersion, cachedExpansion.VersionInfo)
	require.NoError(t, compareSotWResources(cachedExpansion, initialExpected))
	require.NoError(t, cachedExpandedStream.SendMsg(&discoveryv3.DiscoveryRequest{
		Node: node, TypeUrl: kind, ResourceNames: names,
		VersionInfo: cachedExpansion.VersionInfo, ResponseNonce: cachedExpansion.Nonce,
	}))

	// Do not race a snapshot update against the relay's processing of the
	// changed subscription. The admin cache exposes the actual registered request.
	waitUntil(t, ctx, "relay to register the expanded subscription", []*managedProcess{relay.process}, func() error {
		_, payload, err := readHTTP(client, http.MethodGet, relay.adminURL+"/cache?verbose=true")
		if err != nil {
			return err
		}
		var dump struct {
			Cache []struct {
				Requests []discoveryv3.DiscoveryRequest
			}
		}
		if len(payload) > 0 {
			if err := json.Unmarshal(payload, &dump); err != nil {
				return err
			}
		}
		for _, entry := range dump.Cache {
			for i := range entry.Requests {
				request := &entry.Requests[i]
				if request.TypeUrl == kind && slices.Equal(request.ResourceNames, names) {
					return nil
				}
			}
		}
		return fmt.Errorf("expanded subscription %v not registered", names)
	})

	expandedExpected := publish(expandedVersion)
	for i, stream := range append(streams, cachedExpandedStream) {
		response := recvSubscriptionGrowthVersion(t, stream, kind, expandedVersion, names, initialExpected)
		require.NoError(t, compareSotWResources(response, expandedExpected),
			"subscriber %d must receive every requested resource, including the newly added names", i)
		require.NoError(t, stream.SendMsg(&discoveryv3.DiscoveryRequest{
			Node: node, TypeUrl: kind, ResourceNames: names,
			VersionInfo: response.VersionInfo, ResponseNonce: response.Nonce,
		}))
	}

	narrowUpdated := recvSubscriptionGrowthVersion(
		t, narrowStream, kind, expandedVersion, names[:1], resourceSubset(initialExpected, names[:1]))
	require.NoError(t, compareSotWResources(narrowUpdated, resourceSubset(expandedExpected, names[:1])),
		"narrow subscriber must receive only its requested subset after upstream expansion")
	require.NoError(t, narrowStream.SendMsg(&discoveryv3.DiscoveryRequest{
		Node: node, TypeUrl: kind, ResourceNames: names[:1],
		VersionInfo: narrowUpdated.VersionInfo, ResponseNonce: narrowUpdated.Nonce,
	}))
}

func openSubscriptionGrowthStream(
	t *testing.T, ctx context.Context, connection *grpc.ClientConn, service *grpc.ServiceDesc,
	kind string, node *corev3.Node, names []string,
) (grpc.ClientStream, *discoveryv3.DiscoveryResponse) {
	t.Helper()
	for _, method := range service.Streams {
		if !strings.HasPrefix(method.StreamName, "Stream") {
			continue
		}
		stream, err := connection.NewStream(ctx, &method, "/"+service.ServiceName+"/"+method.StreamName)
		require.NoError(t, err)
		require.NoError(t, stream.SendMsg(&discoveryv3.DiscoveryRequest{
			Node: node, TypeUrl: kind, ResourceNames: names,
		}))
		response := new(discoveryv3.DiscoveryResponse)
		require.NoError(t, stream.RecvMsg(response))
		return stream, response
	}
	t.Fatal("discovery service has no SotW stream")
	return nil, nil
}

func recvSubscriptionGrowthVersion(
	t *testing.T, stream grpc.ClientStream, kind, version string, names []string,
	previousExpected map[string]proto.Message,
) *discoveryv3.DiscoveryResponse {
	t.Helper()
	for {
		response := new(discoveryv3.DiscoveryResponse)
		require.NoError(t, stream.RecvMsg(response), "waiting for %s version %s", kind, version)
		require.Equal(t, kind, response.TypeUrl)
		require.NotEmpty(t, response.Nonce)
		if response.VersionInfo == version {
			return response
		}
		require.Equal(t, "subscription-v1", response.VersionInfo, "unexpected version regression")
		require.NoError(t, compareSotWResources(response, previousExpected), "unexpected old-version response")
		require.NoError(t, stream.SendMsg(&discoveryv3.DiscoveryRequest{
			TypeUrl: kind, ResourceNames: names, VersionInfo: response.VersionInfo, ResponseNonce: response.Nonce,
		}))
	}
}

func makeSubscriptionResource(kind, name string, generation int) proto.Message {
	switch kind {
	case resourcev3.EndpointType:
		return testresourcev3.MakeEndpoint(name, checkedPort(10000+generation))
	case resourcev3.RouteType:
		return testresourcev3.MakeRouteConfig(name, fmt.Sprintf("cluster-%d", generation))
	default:
		panic("unsupported subscription-growth resource type")
	}
}

func resourceSubset(resources map[string]proto.Message, names []string) map[string]proto.Message {
	subset := make(map[string]proto.Message, len(names))
	for _, name := range names {
		subset[name] = resources[name]
	}
	return subset
}

func compareSotWResources(response *discoveryv3.DiscoveryResponse, expected map[string]proto.Message) error {
	if len(response.Resources) != len(expected) {
		return fmt.Errorf("received %d resources, want %d", len(response.Resources), len(expected))
	}
	seen := make(map[string]bool, len(expected))
	for _, wire := range response.Resources {
		resource, err := wire.UnmarshalNew()
		if err != nil {
			return err
		}
		name := gcpcachev3.GetResourceName(resource)
		want, ok := expected[name]
		if !ok || seen[name] {
			return fmt.Errorf("unexpected or duplicate resource %q", name)
		}
		seen[name] = true
		if !proto.Equal(want, resource) {
			return fmt.Errorf("resource %q has the wrong payload", name)
		}
	}
	return nil
}
