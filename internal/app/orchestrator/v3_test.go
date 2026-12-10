package orchestrator

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	endpointv3 "github.com/envoyproxy/go-control-plane/envoy/config/endpoint/v3"
	discovery "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	cache "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	resourcev3 "github.com/envoyproxy/go-control-plane/pkg/resource/v3"
	streamv3 "github.com/envoyproxy/go-control-plane/pkg/server/stream/v3"
	relaycache "github.com/envoyproxy/xds-relay/internal/app/cache"
	"github.com/envoyproxy/xds-relay/internal/app/transport"
	"github.com/envoyproxy/xds-relay/internal/pkg/log"
	"github.com/envoyproxy/xds-relay/internal/pkg/stats"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally/v4"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
)

const (
	testTypeURL = "type"
	testItem0   = "item-00"
	testItem4   = "item-04"
)

type watchOrchestrator struct {
	Orchestrator
	watch  transport.Watch
	cancel func()
}

type testWatch struct{ in chan cache.Response }

func (w *testWatch) Close() {}
func (w *testWatch) GetChannel() *transport.ChannelVersion {
	return &transport.ChannelVersion{V3: w.in}
}
func (w *testWatch) Send(transport.Response) error { return nil }

func (o *watchOrchestrator) CreateWatch(transport.Request) (transport.Watch, func()) {
	return o.watch, o.cancel
}

func TestV3WatchForwardsIndependentResponse(t *testing.T) {
	request := &discovery.DiscoveryRequest{TypeUrl: testTypeURL}
	watch := transport.NewRequestV3(request).CreateWatch(tally.NoopScope)
	var cancellations atomic.Int32
	adapter := NewV3(&watchOrchestrator{watch: watch, cancel: func() {
		cancellations.Add(1)
		watch.Close()
	}})
	out := make(chan cache.Response, 1)
	cancel, err := adapter.CreateWatch(request, nil, out)
	require.NoError(t, err)

	original := &discovery.DiscoveryResponse{TypeUrl: testTypeURL, VersionInfo: "1"}
	require.NoError(t, watch.Send(transport.NewResponseV3(&discovery.DiscoveryRequest{}, original)))
	select {
	case response := <-out:
		require.Same(t, request, response.GetRequest())
		forwarded, err := response.GetDiscoveryResponse()
		require.NoError(t, err)
		forwarded.Nonce = "downstream"
		require.Empty(t, original.Nonce)
	case <-time.After(time.Second):
		t.Fatal("response not forwarded")
	}
	cancel()
	cancel()
	require.EqualValues(t, 1, cancellations.Load())
	require.NoError(t, watch.Send(transport.NewResponseV3(request, original)))
	select {
	case <-out:
		t.Fatal("response forwarded after cancellation")
	default:
	}
}

func TestV3WatchCopiesSharedResponses(t *testing.T) {
	request := &discovery.DiscoveryRequest{TypeUrl: testTypeURL}
	original := &discovery.DiscoveryResponse{TypeUrl: testTypeURL, VersionInfo: "1"}
	response := transport.NewResponseV3(request, original)
	var forwarded []*discovery.DiscoveryResponse
	for range 2 {
		watch := transport.NewRequestV3(request).CreateWatch(tally.NoopScope)
		out := make(chan cache.Response, 1)
		cancel, err := NewV3(&watchOrchestrator{watch: watch, cancel: watch.Close}).CreateWatch(request, nil, out)
		require.NoError(t, err)
		require.NoError(t, watch.Send(response))
		select {
		case result := <-out:
			copy, err := result.GetDiscoveryResponse()
			require.NoError(t, err)
			forwarded = append(forwarded, copy)
		case <-time.After(time.Second):
			t.Fatal("response not forwarded")
		}
		cancel()
	}
	forwarded[0].Nonce = "first"
	forwarded[1].Nonce = "second"
	require.NotSame(t, forwarded[0], forwarded[1])
	require.Empty(t, original.Nonce)
}

func TestV3WatchReplacesPendingResponses(t *testing.T) {
	request := &discovery.DiscoveryRequest{TypeUrl: testTypeURL}
	watch := &testWatch{in: make(chan cache.Response)}
	out := make(chan cache.Response)
	cancel, err := NewV3(&watchOrchestrator{watch: watch}).CreateWatch(request, nil, out)
	require.NoError(t, err)
	defer cancel()
	for _, version := range []string{"1", "2", "3"} {
		watch.in <- &cache.PassthroughResponse{
			Request:           request,
			DiscoveryResponse: &discovery.DiscoveryResponse{VersionInfo: version},
		}
	}
	select {
	case response := <-out:
		require.Equal(t, "3", response.GetResponseVersion())
	case <-time.After(time.Second):
		t.Fatal("response not forwarded")
	}
}

func TestV3WatchCloseAndBlockedCancellation(t *testing.T) {
	request := &discovery.DiscoveryRequest{TypeUrl: testTypeURL}
	t.Run("closed watch reports unavailable", func(t *testing.T) {
		watch := transport.NewRequestV3(request).CreateWatch(tally.NoopScope)
		watch.Close()
		out := make(chan cache.Response, 1)
		cancel, err := NewV3(&watchOrchestrator{watch: watch}).CreateWatch(request, nil, out)
		require.NoError(t, err)
		defer cancel()
		select {
		case response := <-out:
			require.Nil(t, response)
		case <-time.After(time.Second):
			t.Fatal("closed watch not reported")
		}
	})
	t.Run("cancellation unblocks forwarding", func(t *testing.T) {
		watch := transport.NewRequestV3(request).CreateWatch(tally.NoopScope)
		out := make(chan cache.Response)
		cancel, err := NewV3(&watchOrchestrator{watch: watch, cancel: watch.Close}).CreateWatch(request, nil, out)
		require.NoError(t, err)
		require.NoError(t, watch.Send(transport.NewResponseV3(request, &discovery.DiscoveryResponse{})))
		done := make(chan struct{})
		go func() { cancel(); close(done) }()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("cancellation blocked")
		}
	})
}

func TestV3RejectsUnsupportedOperations(t *testing.T) {
	adapter := NewV3(nil)
	_, err := adapter.CreateDeltaWatch(nil, nil, nil)
	require.Equal(t, codes.Unimplemented, status.Code(err))
	_, err = adapter.Fetch(context.Background(), nil)
	require.Equal(t, codes.Unimplemented, status.Code(err))
}

type staticKeyMapper string

func (m staticKeyMapper) GetKey(transport.Request) (string, error) {
	return string(m), nil
}

func makeTestEndpointAny(t *testing.T, name string) *anypb.Any {
	t.Helper()
	wire, err := anypb.New(&endpointv3.ClusterLoadAssignment{ClusterName: name})
	require.NoError(t, err)
	return wire
}

func TestV3WatchFiltersExplicitSubscriptionAndTracksReturnedResources(t *testing.T) {
	item0 := makeTestEndpointAny(t, testItem0)
	item4 := makeTestEndpointAny(t, testItem4)
	original := &discovery.DiscoveryResponse{
		TypeUrl:     resourcev3.EndpointType,
		VersionInfo: "v1",
		Resources:   []*anypb.Any{item0, item4},
	}

	t.Run("explicit subscription receives only requested resources", func(t *testing.T) {
		request := &discovery.DiscoveryRequest{
			TypeUrl:       resourcev3.EndpointType,
			ResourceNames: []string{testItem0},
		}
		watch := transport.NewRequestV3(request).CreateWatch(tally.NoopScope)
		out := make(chan cache.Response, 1)
		sub := streamv3.NewSotwSubscription([]string{testItem0}, false)
		cancel, err := NewV3(&watchOrchestrator{watch: watch, cancel: watch.Close}).CreateWatch(request, sub, out)
		require.NoError(t, err)
		defer cancel()

		require.NoError(t, watch.Send(transport.NewResponseV3(request, original)))
		select {
		case result := <-out:
			got, err := result.GetDiscoveryResponse()
			require.NoError(t, err)
			require.Len(t, got.Resources, 1)
			msg, err := got.Resources[0].UnmarshalNew()
			require.NoError(t, err)
			require.Equal(t, testItem0, cache.GetResourceName(msg))
			require.Equal(t, map[string]string{testItem0: "v1"}, result.GetReturnedResources())
			require.Len(t, original.Resources, 2, "filtering must not mutate the shared response")
		case <-time.After(time.Second):
			t.Fatal("filtered response not forwarded")
		}
	})

	t.Run("wildcard subscription preserves all resources", func(t *testing.T) {
		request := &discovery.DiscoveryRequest{TypeUrl: resourcev3.EndpointType}
		watch := transport.NewRequestV3(request).CreateWatch(tally.NoopScope)
		out := make(chan cache.Response, 1)
		sub := streamv3.NewSotwSubscription(nil, true)
		cancel, err := NewV3(&watchOrchestrator{watch: watch, cancel: watch.Close}).CreateWatch(request, sub, out)
		require.NoError(t, err)
		defer cancel()

		require.NoError(t, watch.Send(transport.NewResponseV3(request, original)))
		select {
		case result := <-out:
			got, err := result.GetDiscoveryResponse()
			require.NoError(t, err)
			require.Len(t, got.Resources, 2)
			require.Equal(t, map[string]string{testItem0: "v1", testItem4: "v1"}, result.GetReturnedResources())
		case <-time.After(time.Second):
			t.Fatal("wildcard response not forwarded")
		}
	})
}

func TestV3WatchServesSameVersionCacheOnSubscriptionExpansion(t *testing.T) {
	scope := stats.NewMockScope("v3_same_version_expansion")
	upstreamClient := &recordingUpstreamClient{opened: make(chan *recordedUpstreamStream, 4)}
	o := &orchestrator{
		logger:                log.MockLogger,
		scope:                 scope,
		mapper:                staticKeyMapper("eds-key"),
		upstreamClient:        upstreamClient,
		downstreamResponseMap: newDownstreamResponseMap(),
		upstreamResponseMap:   newUpstreamResponseMap(),
	}
	innerCache, err := relaycache.NewCache(100, o.onCacheEvicted, 0, log.MockLogger, scope)
	require.NoError(t, err)
	o.cache = innerCache
	defer o.upstreamResponseMap.deleteAll()

	adapter := NewV3(o)

	// First subscriber opens upstream with [item-00, item-04] and populates cache at v1.
	seedReq := &discovery.DiscoveryRequest{
		TypeUrl:       resourcev3.EndpointType,
		ResourceNames: []string{testItem0, testItem4},
	}
	seedSub := streamv3.NewSotwSubscription(seedReq.ResourceNames, false)
	seedOut := make(chan cache.Response, 1)
	cancelSeed, err := adapter.CreateWatch(seedReq, seedSub, seedOut)
	require.NoError(t, err)
	defer cancelSeed()

	s0 := <-upstreamClient.opened
	require.Equal(t, []string{testItem0, testItem4}, s0.names)
	s0.channel <- transport.NewResponseV3(seedReq, &discovery.DiscoveryResponse{
		TypeUrl:     resourcev3.EndpointType,
		VersionInfo: "v1",
		Resources:   []*anypb.Any{makeTestEndpointAny(t, testItem0), makeTestEndpointAny(t, testItem4)},
	})
	<-seedOut

	// Second subscriber expands [item-00] -> [item-00, item-04] while still at v1;
	// it must receive the expanded cached set immediately without reopening upstream.
	sub := streamv3.NewSotwSubscription([]string{testItem0}, false)
	sub.SetReturnedResources(map[string]string{testItem0: "v1"})
	sub.SetResourceSubscription([]string{testItem0, testItem4})

	expandReq := &discovery.DiscoveryRequest{
		TypeUrl:       resourcev3.EndpointType,
		VersionInfo:   "v1",
		ResourceNames: []string{testItem0, testItem4},
	}
	out := make(chan cache.Response, 1)
	cancelExpand, err := adapter.CreateWatch(expandReq, sub, out)
	require.NoError(t, err)
	defer cancelExpand()

	var delivered cache.Response
	select {
	case delivered = <-out:
		got, err := delivered.GetDiscoveryResponse()
		require.NoError(t, err)
		require.Equal(t, "v1", got.VersionInfo)
		require.Len(t, got.Resources, 2)
		require.Equal(t, map[string]string{testItem0: "v1", testItem4: "v1"}, delivered.GetReturnedResources())
	case <-time.After(time.Second):
		t.Fatal("same-version expanded subscription was not served from cache")
	}

	// Once returned resources are recorded (after ACK), re-watching at v1 must not loop.
	sub.SetReturnedResources(delivered.GetReturnedResources())
	ackOut := make(chan cache.Response, 1)
	cancelAck, err := adapter.CreateWatch(expandReq, sub, ackOut)
	require.NoError(t, err)
	defer cancelAck()
	select {
	case unexpected := <-ackOut:
		t.Fatalf("unexpected duplicate cached response %q after ACK", unexpected.GetResponseVersion())
	case <-time.After(50 * time.Millisecond):
	}
}
