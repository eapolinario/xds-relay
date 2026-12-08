//go:build integration

package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	resourcev3 "github.com/envoyproxy/go-control-plane/pkg/resource/v3"
	testresourcev3 "github.com/envoyproxy/go-control-plane/pkg/test/resource/v3"
	"github.com/envoyproxy/xds-relay/internal/app/transport"
	"github.com/envoyproxy/xds-relay/internal/app/upstream"
	"github.com/envoyproxy/xds-relay/internal/pkg/log"
	"github.com/envoyproxy/xds-relay/internal/pkg/stats"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally/v4"
	"google.golang.org/grpc/connectivity"
)

const nodeID = "node-id"

func TestXdsClientGetsIncrementalResponsesFromUpstreamServer(t *testing.T) {
	management := startManagementServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	scope := stats.NewMockScope("mock")
	client := newUpstreamClient(t, ctx, management.address, scope)
	responses, shutdown := client.OpenStream(clusterRequest(), "aggregated_key")
	t.Cleanup(shutdown)

	initial := waitForClusterRequest(t, ctx, management, "")
	require.Equal(t, nodeID, initial.GetNode().GetId())
	require.Empty(t, initial.GetResponseNonce())

	for i := 0; i < 2; i++ {
		version := fmt.Sprintf("v%d", i)
		setClusterSnapshot(t, ctx, management, version)
		response := waitForResponse(t, ctx, responses)
		require.Equal(t, version, response.GetPayloadVersion())
		require.NotEmpty(t, response.GetNonce())
		require.NotEmpty(t, response.GetResources())
		ack := waitForClusterRequest(t, ctx, management, version)
		require.Equal(t, response.GetNonce(), ack.GetResponseNonce())
		require.Nil(t, ack.GetErrorDetail())
	}

	verifyConnectivityLevel(t, scope, float64(connectivity.Ready))
}

func TestXdsClientShutdownShouldCloseTheResponseChannel(t *testing.T) {
	management := startManagementServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	client := newUpstreamClient(t, ctx, management.address, stats.NewMockScope("mock"))
	responses, shutdown := client.OpenStream(clusterRequest(), "aggregated_key")
	t.Cleanup(shutdown)

	waitForClusterRequest(t, ctx, management, "")
	setClusterSnapshot(t, ctx, management, "v0")
	require.Equal(t, "v0", waitForResponse(t, ctx, responses).GetPayloadVersion())
	shutdown()
	waitForStreamClose(t, ctx, responses)
}

func TestServerShutdownShouldCloseResponseChannel(t *testing.T) {
	management := startManagementServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	scope := stats.NewMockScope("mock")
	client := newUpstreamClient(t, ctx, management.address, scope)
	responses, shutdown := client.OpenStream(clusterRequest(), "aggregated_key")
	t.Cleanup(shutdown)

	waitForClusterRequest(t, ctx, management, "")
	verifyConnectivityLevel(t, scope, float64(connectivity.Ready))
	management.stop(t)
	cancel()
	waitForStreamClose(t, context.Background(), responses)
	verifyConnectivityLevel(t, scope, 100)
}

func TestClientContextCancellationShouldCloseAllResponseChannels(t *testing.T) {
	management := startManagementServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	scope := stats.NewMockScope("mock")
	client := newUpstreamClient(t, ctx, management.address, scope)
	first, shutdownFirst := client.OpenStream(clusterRequest(), "first")
	second, shutdownSecond := client.OpenStream(clusterRequest(), "second")
	t.Cleanup(shutdownFirst)
	t.Cleanup(shutdownSecond)

	waitForClusterRequest(t, ctx, management, "")
	waitForClusterRequest(t, ctx, management, "")
	setClusterSnapshot(t, ctx, management, "v0")
	require.Equal(t, "v0", waitForResponse(t, ctx, first).GetPayloadVersion())
	require.Equal(t, "v0", waitForResponse(t, ctx, second).GetPayloadVersion())
	cancel()
	waitForStreamClose(t, context.Background(), first)
	waitForStreamClose(t, context.Background(), second)
	verifyConnectivityLevel(t, scope, 100)
}

func newUpstreamClient(t *testing.T, ctx context.Context, address string, scope tally.Scope) upstream.Client {
	t.Helper()
	client, err := upstream.New(ctx, address, upstream.CallOptions{SendTimeout: time.Second}, log.MockLogger, scope)
	require.NoError(t, err)
	return client
}

func clusterRequest() transport.Request {
	return transport.NewRequestV3(&discoveryv3.DiscoveryRequest{
		TypeUrl: resourcev3.ClusterType,
		Node:    &corev3.Node{Id: nodeID},
	})
}

func setClusterSnapshot(t *testing.T, ctx context.Context, management *managementServer, version string) {
	t.Helper()
	snapshot := (&testresourcev3.TestSnapshot{
		Xds:          "xds",
		Version:      version,
		UpstreamPort: 18080,
		BasePort:     9000,
		NumClusters:  2,
	}).Generate()
	require.NoError(t, snapshot.Consistent())
	require.NoError(t, management.cache.SetSnapshot(ctx, nodeID, snapshot))
}

func waitForClusterRequest(
	t *testing.T, ctx context.Context, management *managementServer, version string,
) *discoveryv3.DiscoveryRequest {
	t.Helper()
	for {
		select {
		case request := <-management.requests:
			if request.GetTypeUrl() == resourcev3.ClusterType && request.GetVersionInfo() == version {
				return request
			}
		case <-ctx.Done():
			t.Fatalf("waiting for cluster request version %q: %v", version, ctx.Err())
		}
	}
}

func waitForResponse(t *testing.T, ctx context.Context, responses <-chan transport.Response) transport.Response {
	t.Helper()
	select {
	case response, ok := <-responses:
		require.True(t, ok, "upstream response channel closed")
		return response
	case <-ctx.Done():
		t.Fatalf("waiting for upstream response: %v", ctx.Err())
		return nil
	}
}

func waitForStreamClose(t *testing.T, parent context.Context, responses <-chan transport.Response) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	for {
		select {
		case _, ok := <-responses:
			if !ok {
				return
			}
		case <-ctx.Done():
			t.Fatalf("waiting for upstream stream to close: %v", ctx.Err())
		}
	}
}

func verifyConnectivityLevel(t *testing.T, scope tally.TestScope, expected float64) {
	t.Helper()
	require.Eventually(t, func() bool {
		gauge := scope.Snapshot().Gauges()["mock.upstream.connected+"]
		return gauge != nil && gauge.Value() == expected
	}, 5*time.Second, 10*time.Millisecond, "connectivity gauge did not reach %v", expected)
}
