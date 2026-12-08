//go:build integration || (end2end && docker)

package integration

import (
	"context"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	clusterservice "github.com/envoyproxy/go-control-plane/envoy/service/cluster/v3"
	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	endpointservice "github.com/envoyproxy/go-control-plane/envoy/service/endpoint/v3"
	listenerservice "github.com/envoyproxy/go-control-plane/envoy/service/listener/v3"
	routeservice "github.com/envoyproxy/go-control-plane/envoy/service/route/v3"
	gcpcachev3 "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	gcpserverv3 "github.com/envoyproxy/go-control-plane/pkg/server/v3"
	"github.com/envoyproxy/xds-relay/internal/pkg/log"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type managementServer struct {
	address       string
	cache         gcpcachev3.SnapshotCache
	requests      chan *discoveryv3.DiscoveryRequest
	cancel        context.CancelFunc
	server        *grpc.Server
	done          chan error
	stopOnce      sync.Once
	mu            sync.Mutex
	streams       map[string]map[int64]struct{}
	activeStreams map[string]map[int64]struct{}
}

func startManagementServer(t *testing.T) *managementServer {
	t.Helper()
	return startManagementServerAt(t, "127.0.0.1:0")
}

func startManagementServerAt(t *testing.T, address string) *managementServer {
	t.Helper()
	listener, err := net.Listen("tcp", address)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	m := &managementServer{
		address:       listener.Addr().String(),
		cache:         gcpcachev3.NewSnapshotCache(false, gcpcachev3.IDHash{}, gcpLogger{logger: log.New("warn", os.Stderr)}),
		requests:      make(chan *discoveryv3.DiscoveryRequest, 512),
		cancel:        cancel,
		server:        grpc.NewServer(),
		done:          make(chan error, 1),
		streams:       make(map[string]map[int64]struct{}),
		activeStreams: make(map[string]map[int64]struct{}),
	}
	callbacks := gcpserverv3.CallbackFuncs{
		StreamRequestFunc: func(_ context.Context, streamID int64, request *discoveryv3.DiscoveryRequest) error {
			m.mu.Lock()
			if m.streams[request.GetTypeUrl()] == nil {
				m.streams[request.GetTypeUrl()] = make(map[int64]struct{})
				m.activeStreams[request.GetTypeUrl()] = make(map[int64]struct{})
			}
			m.streams[request.GetTypeUrl()][streamID] = struct{}{}
			m.activeStreams[request.GetTypeUrl()][streamID] = struct{}{}
			m.mu.Unlock()
			select {
			case m.requests <- proto.Clone(request).(*discoveryv3.DiscoveryRequest):
			default:
			}
			return nil
		},
		StreamClosedFunc: func(_ context.Context, streamID int64, _ *corev3.Node) {
			m.mu.Lock()
			defer m.mu.Unlock()
			for _, streams := range m.activeStreams {
				delete(streams, streamID)
			}
		},
	}
	xds := gcpserverv3.NewServer(ctx, m.cache, callbacks)
	clusterservice.RegisterClusterDiscoveryServiceServer(m.server, xds)
	endpointservice.RegisterEndpointDiscoveryServiceServer(m.server, xds)
	listenerservice.RegisterListenerDiscoveryServiceServer(m.server, xds)
	routeservice.RegisterRouteDiscoveryServiceServer(m.server, xds)

	go func() { m.done <- m.server.Serve(listener) }()
	t.Cleanup(func() { m.stop(t) })
	return m
}

func (m *managementServer) streamCount(typeURL string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.streams[typeURL])
}

func (m *managementServer) activeStreamCount(typeURL string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.activeStreams[typeURL])
}

func (m *managementServer) stop(t *testing.T) {
	t.Helper()
	m.stopOnce.Do(func() {
		m.cancel()
		m.server.Stop()
		select {
		case err := <-m.done:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Error("timed out stopping the management server")
		}
	})
}
