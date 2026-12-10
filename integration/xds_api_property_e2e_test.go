//go:build end2end && docker

package integration

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	clusterservice "github.com/envoyproxy/go-control-plane/envoy/service/cluster/v3"
	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	endpointservice "github.com/envoyproxy/go-control-plane/envoy/service/endpoint/v3"
	extensionservice "github.com/envoyproxy/go-control-plane/envoy/service/extension/v3"
	listenerservice "github.com/envoyproxy/go-control-plane/envoy/service/listener/v3"
	routeservice "github.com/envoyproxy/go-control-plane/envoy/service/route/v3"
	runtimeservice "github.com/envoyproxy/go-control-plane/envoy/service/runtime/v3"
	secretservice "github.com/envoyproxy/go-control-plane/envoy/service/secret/v3"
	"github.com/envoyproxy/go-control-plane/pkg/cache/types"
	gcpcachev3 "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	resourcev3 "github.com/envoyproxy/go-control-plane/pkg/resource/v3"
	testresourcev3 "github.com/envoyproxy/go-control-plane/pkg/test/resource/v3"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"pgregory.net/rapid"
)

const (
	apiPropertyResourceLimit = 12
	apiPropertyFirstName     = "item-00"
)

var propertyDiscoveryAPIs = []struct {
	kind    string
	service *grpc.ServiceDesc
}{
	{resourcev3.ClusterType, &clusterservice.ClusterDiscoveryService_ServiceDesc},
	{resourcev3.EndpointType, &endpointservice.EndpointDiscoveryService_ServiceDesc},
	{resourcev3.RouteType, &routeservice.RouteDiscoveryService_ServiceDesc},
	{resourcev3.ListenerType, &listenerservice.ListenerDiscoveryService_ServiceDesc},
}

type apiPropertyUpdate struct {
	counts [4]int
	offset int
}

func TestXdsSotWResourceMembership(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		var grow, shrink apiPropertyUpdate
		for i := range grow.counts {
			grow.counts[i] = rapid.IntRange(2, apiPropertyResourceLimit).Draw(t, "growCount")
			shrink.counts[i] = rapid.IntRange(0, grow.counts[i]-1).Draw(t, "shrinkCount")
		}
		grow.offset = rapid.IntRange(0, apiPropertyResourceLimit-1).Draw(t, "membershipOffset")
		shrink.offset = grow.offset
		updates := []apiPropertyUpdate{{}, grow, shrink, grow}
		for range rapid.IntRange(0, 8).Draw(t, "additionalUpdates") {
			update := apiPropertyUpdate{offset: rapid.IntRange(0, apiPropertyResourceLimit-1).Draw(t, "offset")}
			for i := range update.counts {
				update.counts[i] = rapid.IntRange(0, apiPropertyResourceLimit).Draw(t, "count")
			}
			updates = append(updates, update)
		}
		updates = append(updates, apiPropertyUpdate{})
		runAPIPropertyTrace(rapidFleetTest{t}, updates)
	})
}

func TestXdsSotWEmptyResourceSet(t *testing.T) {
	runAPIPropertyTrace(t, []apiPropertyUpdate{{}, {counts: [4]int{2, 2, 2, 2}}, {}})
}

type apiPropertySubscriber struct {
	stream  grpc.ClientStream
	request *discoveryv3.DiscoveryRequest
	cancel  context.CancelFunc
	target  string
	last    *apiPropertyAcceptedResponse
}

type apiPropertyAcceptedResponse struct {
	version   string
	resources map[string]proto.Message
}

func runAPIPropertyTrace(t testHarness, updates []apiPropertyUpdate) {
	t.Helper()
	passed := false
	t.Cleanup(func() {
		// Rapid checks nonfatal errors before cleanup; surface late process errors without masking a trace failure.
		if passed && t.Failed() {
			t.Fatal("API property cleanup failed")
		}
	})
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	management := startManagementServer(t)
	client := &http.Client{Timeout: 500 * time.Millisecond}
	t.Cleanup(client.CloseIdleConnections)
	relay := startRelayInstance(t, ctx, management.address)
	relay.waitReady(t, ctx, client)
	connections := []*grpc.ClientConn{
		newAPIPropertyConnection(t, relay.address()),
		newAPIPropertyConnection(t, relay.address()),
		newAPIPropertyConnection(t, management.address),
	}
	node := &corev3.Node{Id: "api-property", Cluster: "api-property"}
	var subscribers [4][]apiPropertySubscriber
	for i, api := range propertyDiscoveryAPIs {
		for _, connection := range connections {
			subscribers[i] = append(subscribers[i], openAPIPropertySubscriber(t, ctx, connection, node, i))
		}
		t.Logf("checking %s", api.kind)
	}
	for step, update := range updates {
		version := fmt.Sprintf("opaque-%d", step)
		t.Logf("update %d counts CDS/EDS/RDS/LDS=%v offset=%d", step, update.counts, update.offset)
		resources := make(map[resourcev3.Type][]types.Resource)
		var expected [4]map[string]proto.Message
		for i, api := range propertyDiscoveryAPIs {
			resources[api.kind] = nil
			expected[i] = make(map[string]proto.Message)
			for item := range update.counts[i] {
				name := fmt.Sprintf("item-%02d", (item+update.offset)%apiPropertyResourceLimit)
				resource := makeAPIPropertyResource(i, name, step)
				resources[api.kind] = append(resources[api.kind], resource)
				expected[i][name] = proto.Clone(resource)
			}
		}
		// Independent resource bags test wire-level pass-through, not cross-type
		// Envoy dependencies. The real-Envoy property supplies consistent snapshots.
		snapshot, err := gcpcachev3.NewSnapshot(version, resources)
		require.NoError(t, err)
		require.NoError(t, management.cache.SetSnapshot(ctx, node.Id, snapshot))
		for i, api := range propertyDiscoveryAPIs {
			for _, subscriber := range subscribers[i] {
				assertAPIPropertyResponse(t, subscriber, api.kind, version, expected[i])
			}
		}
		// Reconnecting a downstream subscriber must return exactly the cached set,
		// including an empty set after deleting the last resource.
		for i := range subscribers {
			subscribers[i][0].cancel()
			subscribers[i][0] = openAPIPropertySubscriber(t, ctx, connections[0], node, i)
			assertAPIPropertyResponse(t, subscribers[i][0], propertyDiscoveryAPIs[i].kind, version, expected[i])
		}
	}
	passed = !t.Failed()
}

func assertAPIPropertyResponse(
	t testHarness, subscriber apiPropertySubscriber, kind, version string, expected map[string]proto.Message,
) {
	t.Helper()
	for {
		response := new(discoveryv3.DiscoveryResponse)
		require.NoError(t, subscriber.stream.RecvMsg(response), "receiving %s", kind)
		require.Equal(t, kind, response.TypeUrl)
		require.NotEmpty(t, response.Nonce)
		current, err := validateAPIPropertyResponse(response, version, expected, *subscriber.last)
		if err != nil {
			t.Logf("response from %s for %s: got %q, waiting for %q, last accepted %q: %v",
				subscriber.target, kind, response.VersionInfo, version, subscriber.last.version, err)
			t.Fatal("discovery resource correctness failure")
		}
		ack := proto.Clone(subscriber.request).(*discoveryv3.DiscoveryRequest)
		ack.VersionInfo, ack.ResponseNonce = response.VersionInfo, response.Nonce
		require.NoError(t, subscriber.stream.SendMsg(ack))
		if current {
			*subscriber.last = apiPropertyAcceptedResponse{version: version, resources: expected}
			return
		}
		t.Logf("identical last-version retransmission from %s for %s: %q", subscriber.target, kind, response.VersionInfo)
	}
}

func validateAPIPropertyResponse(
	response *discoveryv3.DiscoveryResponse, version string, expected map[string]proto.Message,
	last apiPropertyAcceptedResponse,
) (bool, error) {
	switch response.VersionInfo {
	case version:
		return true, compareAPIPropertyResources(response, expected)
	case last.version:
		if last.version != "" {
			// A queued copy of the last accepted response is not a regression.
			// Still check its entire payload; never skip arbitrary old versions.
			return false, compareAPIPropertyResources(response, last.resources)
		}
	}
	return false, fmt.Errorf("unexpected version %q after %q", response.VersionInfo, last.version)
}

func newAPIPropertyConnection(t testHarness, address string) *grpc.ClientConn {
	t.Helper()
	connection, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, connection.Close()) })
	return connection
}

func openAPIPropertySubscriber(
	t testHarness, parent context.Context, connection *grpc.ClientConn, node *corev3.Node, index int,
) apiPropertySubscriber {
	t.Helper()
	api := propertyDiscoveryAPIs[index]
	ctx, cancel := context.WithCancel(parent)
	t.Cleanup(cancel)
	request := &discoveryv3.DiscoveryRequest{Node: node, TypeUrl: api.kind}
	if api.kind == resourcev3.EndpointType || api.kind == resourcev3.RouteType {
		for i := range apiPropertyResourceLimit {
			request.ResourceNames = append(request.ResourceNames, fmt.Sprintf("item-%02d", i))
		}
	}
	for _, method := range api.service.Streams {
		if !strings.HasPrefix(method.StreamName, "Stream") {
			continue
		}
		stream, err := connection.NewStream(ctx, &method, "/"+api.service.ServiceName+"/"+method.StreamName)
		require.NoError(t, err)
		require.NoError(t, stream.SendMsg(request))
		return apiPropertySubscriber{
			stream: stream, request: request, cancel: cancel, target: connection.Target(),
			last: &apiPropertyAcceptedResponse{},
		}
	}
	t.Fatal("no state-of-the-world stream in discovery descriptor")
	return apiPropertySubscriber{}
}

func makeAPIPropertyResource(index int, name string, step int) proto.Message {
	state := propertyTenantState{propertyConfig: propertyConfig{paddingBytes: (step % 3) * 1024}, version: step}
	switch propertyDiscoveryAPIs[index].kind {
	case resourcev3.ClusterType:
		resource := testresourcev3.MakeCluster(testresourcev3.Xds, name)
		resource.Metadata = propertyMetadata(state)
		return resource
	case resourcev3.EndpointType:
		resource := testresourcev3.MakeEndpoint(name, checkedPort(10000+step))
		resource.Endpoints[0].LbEndpoints[0].Metadata = propertyMetadata(state)
		return resource
	case resourcev3.RouteType:
		resource := testresourcev3.MakeRouteConfig(name, fmt.Sprintf("target-%d", step))
		resource.Metadata = propertyMetadata(state)
		return resource
	default:
		resource := testresourcev3.MakeRouteHTTPListener(testresourcev3.Xds, name, checkedPort(10000+step), name)
		resource.Metadata = propertyMetadata(state)
		return resource
	}
}

func compareAPIPropertyResources(response *discoveryv3.DiscoveryResponse, expected map[string]proto.Message) error {
	if len(response.Resources) != len(expected) {
		return fmt.Errorf("received %d resources, want %d", len(response.Resources), len(expected))
	}
	seen := make(map[string]bool)
	for _, wire := range response.Resources {
		resource, err := wire.UnmarshalNew()
		if err != nil {
			return err
		}
		name := gcpcachev3.GetResourceName(resource)
		want, exists := expected[name]
		if !exists || seen[name] {
			return fmt.Errorf("unexpected or duplicate resource %q", name)
		}
		seen[name] = true
		if !proto.Equal(want, resource) {
			return fmt.Errorf("resource %q payload differs from independently saved publication", name)
		}
	}
	return nil
}

func TestAPIPropertyOracleRejectsCorruption(t *testing.T) {
	for index, api := range propertyDiscoveryAPIs {
		t.Run(api.service.ServiceName, func(t *testing.T) {
			first := makeAPIPropertyResource(index, apiPropertyFirstName, 0)
			second := makeAPIPropertyResource(index, "item-01", 0)
			expected := map[string]proto.Message{apiPropertyFirstName: first, "item-01": second}
			firstWire, err := anypb.New(first)
			require.NoError(t, err)
			secondWire, err := anypb.New(second)
			require.NoError(t, err)
			staleWire, err := anypb.New(makeAPIPropertyResource(index, apiPropertyFirstName, 1))
			require.NoError(t, err)
			require.NoError(t, compareAPIPropertyResources(
				&discoveryv3.DiscoveryResponse{Resources: []*anypb.Any{secondWire, firstWire}}, expected))
			for _, mutation := range []struct {
				name      string
				resources []*anypb.Any
			}{
				{name: "lost item", resources: []*anypb.Any{firstWire}},
				{name: "retained removed item", resources: []*anypb.Any{firstWire, secondWire, staleWire}},
				{name: "duplicate item", resources: []*anypb.Any{firstWire, firstWire}},
				{name: "wrong payload", resources: []*anypb.Any{staleWire, secondWire}},
			} {
				t.Run(mutation.name, func(t *testing.T) {
					response := &discoveryv3.DiscoveryResponse{Resources: mutation.resources}
					require.Error(t, compareAPIPropertyResources(response, expected))
				})
			}
		})
	}
}

func TestAPIPropertyVersionOracle(t *testing.T) {
	resource := makeAPIPropertyResource(0, apiPropertyFirstName, 1)
	wire, err := anypb.New(resource)
	require.NoError(t, err)
	last := apiPropertyAcceptedResponse{
		version: "opaque-1", resources: map[string]proto.Message{apiPropertyFirstName: resource},
	}
	response := &discoveryv3.DiscoveryResponse{VersionInfo: last.version, Resources: []*anypb.Any{wire}}
	current, err := validateAPIPropertyResponse(response, "opaque-2", nil, last)
	require.NoError(t, err)
	require.False(t, current, "a duplicate must not satisfy the checkpoint for the next update")
	response.Resources = nil
	_, err = validateAPIPropertyResponse(response, "opaque-2", nil, last)
	require.Error(t, err, "same-version payload corruption must not be hidden as a duplicate")
	response.VersionInfo = "opaque-0"
	_, err = validateAPIPropertyResponse(response, "opaque-2", nil, last)
	require.Error(t, err, "a regression behind the last accepted version must fail")
	response.VersionInfo = "opaque-2"
	current, err = validateAPIPropertyResponse(response, "opaque-2", nil, last)
	require.NoError(t, err)
	require.True(t, current, "the current empty set must satisfy the deletion checkpoint")
}

func TestXdsDiscoveryAPISurface(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	management := startManagementServer(t)
	client := &http.Client{Timeout: time.Second}
	t.Cleanup(client.CloseIdleConnections)
	relay := startRelayInstance(t, ctx, management.address)
	relay.waitReady(t, ctx, client)
	connection := newAPIPropertyConnection(t, relay.address())
	for _, api := range propertyDiscoveryAPIs {
		checkUnsupportedDiscoveryMethods(t, ctx, connection, api.service, api.kind, true)
	}
	for _, service := range []*grpc.ServiceDesc{
		&discoveryv3.AggregatedDiscoveryService_ServiceDesc,
		&endpointservice.LocalityEndpointDiscoveryService_ServiceDesc,
		&routeservice.ScopedRoutesDiscoveryService_ServiceDesc,
		&routeservice.VirtualHostDiscoveryService_ServiceDesc,
		&secretservice.SecretDiscoveryService_ServiceDesc,
		&runtimeservice.RuntimeDiscoveryService_ServiceDesc,
		&extensionservice.ExtensionConfigDiscoveryService_ServiceDesc,
	} {
		checkUnsupportedDiscoveryMethods(t, ctx, connection, service, resourcev3.ClusterType, false)
	}
}

func checkUnsupportedDiscoveryMethods(
	t *testing.T, ctx context.Context, connection *grpc.ClientConn,
	service *grpc.ServiceDesc, kind string, hasSotW bool,
) {
	t.Helper()
	request := &discoveryv3.DiscoveryRequest{
		Node: &corev3.Node{Id: "api-surface"}, TypeUrl: kind, ResourceNames: []string{apiPropertyFirstName},
	}
	for _, method := range service.Methods {
		t.Run(service.ServiceName+"/"+method.MethodName, func(t *testing.T) {
			response := new(discoveryv3.DiscoveryResponse)
			err := connection.Invoke(ctx, "/"+service.ServiceName+"/"+method.MethodName, request, response)
			require.Equal(t, codes.Unimplemented, status.Code(err))
		})
	}
	for _, method := range service.Streams {
		if hasSotW && strings.HasPrefix(method.StreamName, "Stream") {
			continue
		}
		t.Run(service.ServiceName+"/"+method.StreamName, func(t *testing.T) {
			stream, err := connection.NewStream(ctx, &method, "/"+service.ServiceName+"/"+method.StreamName)
			require.NoError(t, err)
			var message proto.Message = request
			var response proto.Message = new(discoveryv3.DiscoveryResponse)
			if strings.HasPrefix(method.StreamName, "Delta") {
				message = &discoveryv3.DeltaDiscoveryRequest{
					Node: request.Node, TypeUrl: kind, ResourceNamesSubscribe: request.ResourceNames,
				}
				response = new(discoveryv3.DeltaDiscoveryResponse)
			}
			err = stream.SendMsg(message)
			if err != io.EOF {
				require.NoError(t, err)
			}
			require.Equal(t, codes.Unimplemented, status.Code(stream.RecvMsg(response)))
		})
	}
}
