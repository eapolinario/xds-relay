package orchestrator

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	discovery "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	cache "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	"github.com/envoyproxy/xds-relay/internal/app/transport"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally/v4"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const testTypeURL = "type"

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
