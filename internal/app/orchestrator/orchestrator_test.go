package orchestrator

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	core "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	discovery "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	gcp "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	"github.com/envoyproxy/xds-relay/internal/app/cache"
	"github.com/envoyproxy/xds-relay/internal/app/mapper"
	"github.com/envoyproxy/xds-relay/internal/app/transport"
	"github.com/envoyproxy/xds-relay/internal/app/upstream"
	"github.com/envoyproxy/xds-relay/internal/pkg/log"
	"github.com/envoyproxy/xds-relay/internal/pkg/stats"
	"github.com/envoyproxy/xds-relay/internal/pkg/util/testutils"
	aggregationv1 "github.com/envoyproxy/xds-relay/pkg/api/aggregation/v1"
	bootstrapv1 "github.com/envoyproxy/xds-relay/pkg/api/bootstrap/v1"
	"github.com/stretchr/testify/assert"
	"github.com/uber-go/tally/v4"
	"go.uber.org/goleak"
	"google.golang.org/genproto/googleapis/rpc/status"
	any "google.golang.org/protobuf/types/known/anypb"
	duration "google.golang.org/protobuf/types/known/durationpb"
)

const (
	listenerTypeURL = "type.googleapis.com/envoy.config.listener.v3.Listener"
	clusterTypeURL  = "type.googleapis.com/envoy.config.cluster.v3.Cluster"
)

type mockSimpleUpstreamClient struct {
	responseChan <-chan transport.Response
}

func (m mockSimpleUpstreamClient) OpenStream(req transport.Request, key string) (<-chan transport.Response, func()) {
	return m.responseChan, func() {}
}

type mockMultiStreamUpstreamClient struct {
	ldsResponseChan <-chan transport.Response
	cdsResponseChan <-chan transport.Response

	t      *testing.T
	mapper mapper.Mapper
}

func (m mockMultiStreamUpstreamClient) OpenStream(
	req transport.Request, key string,
) (<-chan transport.Response, func()) {
	aggregatedKey, err := m.mapper.GetKey(req)
	assert.NoError(m.t, err)

	switch aggregatedKey {
	case "lds":
		return m.ldsResponseChan, func() {}
	case "cds":
		return m.cdsResponseChan, func() {}
	}

	m.t.Errorf("Unsupported aggregated key, %s", aggregatedKey)
	return nil, func() {}
}

func newMockOrchestrator(t *testing.T, mockScope tally.Scope, mapper mapper.Mapper,
	upstreamClient upstream.Client) *orchestrator {
	orchestrator := &orchestrator{
		logger:                log.MockLogger,
		scope:                 mockScope,
		mapper:                mapper,
		upstreamClient:        upstreamClient,
		downstreamResponseMap: newDownstreamResponseMap(),
		upstreamResponseMap:   newUpstreamResponseMap(),
	}

	cache, err := cache.NewCache(1000, orchestrator.onCacheEvicted, 10*time.Second, log.MockLogger, mockScope)
	assert.NoError(t, err)
	orchestrator.cache = cache

	return orchestrator
}

func assertEqualResponse(t *testing.T, got gcp.Response, expected *discovery.DiscoveryResponse, req *gcp.Request) {
	gotDiscoveryResponse, err := got.GetDiscoveryResponse()
	assert.NoError(t, err)
	assert.Equal(t, expected, gotDiscoveryResponse)
	assert.Equal(t, req, got.GetRequest())
}

func TestMain(m *testing.M) {
	defer goleak.VerifyTestMain(m)
}

func TestNew(t *testing.T) {
	// Trivial test to ensure orchestrator instantiates.
	ctx, cancel := context.WithCancel(context.Background())
	upstreamClient := upstream.NewMockV3(
		context.Background(),
		upstream.CallOptions{},
		nil,
		nil,
		nil,
		nil,
		nil,
		func(m interface{}) error { return nil },
		stats.NewMockScope("mock"),
	)

	config := aggregationv1.KeyerConfiguration{
		Fragments: []*aggregationv1.KeyerConfiguration_Fragment{
			{
				Rules: []*aggregationv1.KeyerConfiguration_Fragment_Rule{},
			},
		},
	}
	requestMapper := mapper.New(&config, stats.NewMockScope(""))

	cacheConfig := bootstrapv1.Cache{
		Ttl: &duration.Duration{
			Seconds: 10,
		},
		MaxEntries: 10,
	}

	orchestrator := New(ctx, log.MockLogger, tally.NewTestScope("prefix",
		make(map[string]string)), requestMapper, upstreamClient, &cacheConfig)
	cancel()
	assert.NotNil(t, orchestrator)
}

func TestGoldenPath(t *testing.T) {
	upstreamResponseChannel := make(chan transport.Response)
	mapper := mapper.NewMock(t)
	mockScope := stats.NewMockScope("mock_orchestrator")
	orchestrator := newMockOrchestrator(
		t,
		mockScope,
		mapper,
		mockSimpleUpstreamClient{
			responseChan: upstreamResponseChannel,
		},
	)
	assert.NotNil(t, orchestrator)

	req := gcp.Request{
		TypeUrl: listenerTypeURL,
	}
	aggregatedKey, err := mapper.GetKey(transport.NewRequestV3(&req))
	assert.NoError(t, err)

	respChannel, cancelWatch := orchestrator.CreateWatch(transport.NewRequestV3(&req))
	countersSnapshot := mockScope.Snapshot().Counters()
	assert.EqualValues(
		t, 1, countersSnapshot[fmt.Sprintf("mock_orchestrator.watch.created+key=%v", aggregatedKey)].Value())
	assert.NotNil(t, respChannel)
	assert.Equal(t, 1, len(orchestrator.downstreamResponseMap.watches))
	testutils.AssertSyncMapLen(t, 1, orchestrator.upstreamResponseMap.internal)
	orchestrator.upstreamResponseMap.internal.Range(func(key, val interface{}) bool {
		assert.Equal(t, "lds", key.(string))
		return true
	})

	resp := discovery.DiscoveryResponse{
		VersionInfo: "1",
		TypeUrl:     listenerTypeURL,
		Resources: []*any.Any{
			{
				Value: []byte("lds resource"),
			},
		},
	}
	upstreamResponseChannel <- transport.NewResponseV3(&req, &resp)

	gotResponse := <-respChannel.GetChannel().V3
	assertEqualResponse(t, gotResponse, &resp, &req)

	fanoutCounter := fmt.Sprintf("mock_orchestrator.watch.fanout+key=%v", aggregatedKey)
	assert.Eventually(t, func() bool {
		counter, ok := mockScope.Snapshot().Counters()[fanoutCounter]
		return ok && counter.Value() == 1
	}, time.Second, time.Millisecond, "fanout metric was not recorded")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	orchestrator.shutdown(ctx)
	testutils.AssertSyncMapLen(t, 0, orchestrator.upstreamResponseMap.internal)

	cancelWatch()

	countersSnapshot = mockScope.Snapshot().Counters()
	assert.EqualValues(
		t, 1, countersSnapshot[fmt.Sprintf("mock_orchestrator.watch.canceled+key=%v", aggregatedKey)].Value())
	assert.Equal(t, 0, len(orchestrator.downstreamResponseMap.watches))
}

func TestUnaggregatedKey(t *testing.T) {
	upstreamResponseChannel := make(chan transport.Response)
	mapper := mapper.NewMock(t)
	mockScope := stats.NewMockScope("mock_orchestrator")
	orchestrator := newMockOrchestrator(
		t,
		mockScope,
		mapper,
		mockSimpleUpstreamClient{
			responseChan: upstreamResponseChannel,
		},
	)
	assert.NotNil(t, orchestrator)
	req := transport.NewRequestV3(
		&gcp.Request{
			TypeUrl: "type.googleapis.com/envoy.api.v2.UnsupportedType",
		},
	)
	// assert this request will not map to an aggregated key.
	_, err := mapper.GetKey(req)
	assert.Error(t, err)

	respChannel, _ := orchestrator.CreateWatch(req)
	assert.NotNil(t, respChannel)
	assert.Equal(t, 0, len(orchestrator.downstreamResponseMap.watches))
	_, more := <-respChannel.GetChannel().V3
	assert.False(t, more)
}

func TestCachedResponse(t *testing.T) {
	upstreamResponseChannel := make(chan transport.Response)
	mapper := mapper.NewMock(t)
	mockScope := stats.NewMockScope("prefix")
	orchestrator := newMockOrchestrator(
		t,
		mockScope,
		mapper,
		mockSimpleUpstreamClient{
			responseChan: upstreamResponseChannel,
		},
	)
	assert.NotNil(t, orchestrator)

	// Test scenario with different request and response versions.
	// Version is different, so we expect a response.
	req := gcp.Request{
		VersionInfo: "0",
		TypeUrl:     listenerTypeURL,
	}

	aggregatedKey, err := mapper.GetKey(transport.NewRequestV3(&req))
	assert.NoError(t, err)
	mockResponse := discovery.DiscoveryResponse{
		VersionInfo: "1",
		TypeUrl:     listenerTypeURL,
		Resources: []*any.Any{
			{
				Value: []byte("lds resource"),
			},
		},
	}
	watchers, err := orchestrator.cache.SetResponse(aggregatedKey, transport.NewResponseV3(&req, &mockResponse))
	assert.NoError(t, err)
	assert.Equal(t, 0, getLength(watchers))

	respChannel, cancelWatch := orchestrator.CreateWatch(transport.NewRequestV3(&req))
	assert.NotNil(t, respChannel)
	assert.Equal(t, 1, len(orchestrator.downstreamResponseMap.watches))
	testutils.AssertSyncMapLen(t, 1, orchestrator.upstreamResponseMap.internal)
	orchestrator.upstreamResponseMap.internal.Range(func(key, val interface{}) bool {
		assert.Equal(t, "lds", key.(string))
		return true
	})

	gotResponse := <-respChannel.GetChannel().V3
	assertEqualResponse(t, gotResponse, &mockResponse, &req)

	// Attempt pushing a more recent response from upstream.
	resp := discovery.DiscoveryResponse{
		VersionInfo: "2",
		TypeUrl:     listenerTypeURL,
		Resources: []*any.Any{
			{
				Value: []byte("some other lds resource"),
			},
		},
	}

	upstreamResponseChannel <- transport.NewResponseV3(&req, &resp)
	gotResponse = <-respChannel.GetChannel().V3
	assertEqualResponse(t, gotResponse, &resp, &req)
	testutils.AssertSyncMapLen(t, 1, orchestrator.upstreamResponseMap.internal)
	orchestrator.upstreamResponseMap.internal.Range(func(key, val interface{}) bool {
		assert.Contains(t, "lds", key.(string))
		return true
	})

	// Test scenario with same request and response version.
	// We expect a watch to be open but no response.
	req2 := gcp.Request{
		VersionInfo: "2",
		TypeUrl:     listenerTypeURL,
	}

	respChannel2, cancelWatch2 := orchestrator.CreateWatch(transport.NewRequestV3(&req2))
	assert.NotNil(t, respChannel2)
	assert.Equal(t, 2, len(orchestrator.downstreamResponseMap.watches))
	testutils.AssertSyncMapLen(t, 1, orchestrator.upstreamResponseMap.internal)
	orchestrator.upstreamResponseMap.internal.Range(func(key, val interface{}) bool {
		assert.Contains(t, "lds", key.(string))
		return true
	})

	// If we pass this point, it's safe to assume the respChannel2 is empty,
	// otherwise the test would block and not complete.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	orchestrator.shutdown(ctx)
	testutils.AssertSyncMapLen(t, 0, orchestrator.upstreamResponseMap.internal)

	cancelWatch()
	assert.Equal(t, 1, len(orchestrator.downstreamResponseMap.watches))
	cancelWatch2()
	assert.Equal(t, 0, len(orchestrator.downstreamResponseMap.watches))
}

func TestMultipleWatchersAndUpstreams(t *testing.T) {
	upstreamResponseChannelLDS := make(chan transport.Response)
	upstreamResponseChannelCDS := make(chan transport.Response)
	mapper := mapper.NewMock(t)
	mockScope := stats.NewMockScope("prefix")
	orchestrator := newMockOrchestrator(
		t,
		mockScope,
		mapper,
		mockMultiStreamUpstreamClient{
			ldsResponseChan: upstreamResponseChannelLDS,
			cdsResponseChan: upstreamResponseChannelCDS,
			mapper:          mapper,
			t:               t,
		},
	)
	assert.NotNil(t, orchestrator)

	req1 := gcp.Request{
		TypeUrl: listenerTypeURL,
		Node: &core.Node{
			Id: "req1",
		},
	}
	req2 := gcp.Request{
		TypeUrl: listenerTypeURL,
		Node: &core.Node{
			Id: "req2",
		},
	}
	req3 := gcp.Request{
		TypeUrl: clusterTypeURL,
		Node: &core.Node{
			Id: "req3",
		},
	}

	respChannel1, cancelWatch1 := orchestrator.CreateWatch(transport.NewRequestV3(&req1))
	assert.NotNil(t, respChannel1)
	respChannel2, cancelWatch2 := orchestrator.CreateWatch(transport.NewRequestV3(&req2))
	assert.NotNil(t, respChannel2)
	respChannel3, cancelWatch3 := orchestrator.CreateWatch(transport.NewRequestV3(&req3))
	assert.NotNil(t, respChannel3)

	upstreamResponseLDS := discovery.DiscoveryResponse{
		VersionInfo: "1",
		TypeUrl:     listenerTypeURL,
		Resources: []*any.Any{
			{
				Value: []byte("lds resource"),
			},
		},
	}
	upstreamResponseCDS := discovery.DiscoveryResponse{
		VersionInfo: "1",
		TypeUrl:     clusterTypeURL,
		Resources: []*any.Any{
			{
				Value: []byte("cds resource"),
			},
		},
	}

	upstreamResponseChannelLDS <- transport.NewResponseV3(&req1, &upstreamResponseLDS)
	upstreamResponseChannelCDS <- transport.NewResponseV3(&req3, &upstreamResponseCDS)

	gotResponseFromChannel1 := <-respChannel1.GetChannel().V3
	gotResponseFromChannel2 := <-respChannel2.GetChannel().V3
	gotResponseFromChannel3 := <-respChannel3.GetChannel().V3

	assert.Equal(t, 3, len(orchestrator.downstreamResponseMap.watches))
	testutils.AssertSyncMapLen(t, 2, orchestrator.upstreamResponseMap.internal)
	orchestrator.upstreamResponseMap.internal.Range(func(key, val interface{}) bool {
		assert.Contains(t, []string{"lds", "cds"}, key.(string))
		return true
	})

	assertEqualResponse(t, gotResponseFromChannel1, &upstreamResponseLDS, &req1)
	assertEqualResponse(t, gotResponseFromChannel2, &upstreamResponseLDS, &req1)
	assertEqualResponse(t, gotResponseFromChannel3, &upstreamResponseCDS, &req3)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	orchestrator.shutdown(ctx)
	testutils.AssertSyncMapLen(t, 0, orchestrator.upstreamResponseMap.internal)

	cancelWatch1()
	cancelWatch2()
	cancelWatch3()
	assert.Equal(t, 0, len(orchestrator.downstreamResponseMap.watches))
}

func TestUpstreamFailure(t *testing.T) {
	upstreamResponseChannel := make(chan transport.Response)
	mapper := mapper.NewMock(t)
	mockScope := stats.NewMockScope("mock_orchestrator")
	orchestrator := newMockOrchestrator(
		t,
		mockScope,
		mapper,
		mockSimpleUpstreamClient{
			responseChan: upstreamResponseChannel,
		},
	)
	assert.NotNil(t, orchestrator)

	req := gcp.Request{
		TypeUrl: listenerTypeURL,
	}
	aggregatedKey, err := mapper.GetKey(transport.NewRequestV3(&req))
	assert.NoError(t, err)

	respChannel, cancelWatch := orchestrator.CreateWatch(transport.NewRequestV3(&req))

	// close upstream channel. This happens when upstream client receives an error
	close(upstreamResponseChannel)

	_, more := <-respChannel.GetChannel().V3
	assert.False(t, more)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	orchestrator.shutdown(ctx)
	testutils.AssertSyncMapLen(t, 0, orchestrator.upstreamResponseMap.internal)

	cancelWatch()

	countersSnapshot := mockScope.Snapshot().Counters()
	assert.EqualValues(
		t, 1, countersSnapshot[fmt.Sprintf("mock_orchestrator.watch.errors.upstream+key=%v", aggregatedKey)].Value())
	assert.EqualValues(
		t, 1, countersSnapshot[fmt.Sprintf("mock_orchestrator.cache_evict.calls+key=%v", aggregatedKey)].Value())
	assert.EqualValues(
		t, 1, countersSnapshot[fmt.Sprintf("mock_orchestrator.cache_evict.requests_evicted+key=%v", aggregatedKey)].Value())
}

func TestNACKRequest(t *testing.T) {
	upstreamResponseChannel := make(chan transport.Response)
	mapper := mapper.NewMock(t)
	mockScope := stats.NewMockScope("mock_orchestrator")
	orchestrator := newMockOrchestrator(
		t,
		mockScope,
		mapper,
		mockSimpleUpstreamClient{
			responseChan: upstreamResponseChannel,
		},
	)
	assert.NotNil(t, orchestrator)

	// Test scenario of client sending NACK request
	req := gcp.Request{
		VersionInfo: "0",
		TypeUrl:     listenerTypeURL,
		ErrorDetail: &status.Status{
			Message: "test_error",
		},
	}

	aggregatedKey, err := mapper.GetKey(transport.NewRequestV3(&req))
	assert.NoError(t, err)
	mockResponse := discovery.DiscoveryResponse{
		VersionInfo: "1",
		TypeUrl:     listenerTypeURL,
		Resources: []*any.Any{
			{
				Value: []byte("lds resource"),
			},
		},
	}
	watchers, err := orchestrator.cache.SetResponse(aggregatedKey, transport.NewResponseV3(&req, &mockResponse))
	assert.NoError(t, err)
	assert.Equal(t, 0, getLength(watchers))

	respChannel, cancelWatch := orchestrator.CreateWatch(transport.NewRequestV3(&req))
	assert.NotNil(t, respChannel)
	assert.Equal(t, 1, len(orchestrator.downstreamResponseMap.watches))
	testutils.AssertSyncMapLen(t, 1, orchestrator.upstreamResponseMap.internal)
	orchestrator.upstreamResponseMap.internal.Range(func(key, val interface{}) bool {
		assert.Equal(t, "lds", key.(string))
		return true
	})

	// Verify stat increments counter on NACK requests
	countersSnapshot := mockScope.Snapshot().Counters()
	assert.EqualValues(
		t, 1, countersSnapshot[fmt.Sprintf("mock_orchestrator.watch.created_nack+key=%v", aggregatedKey)].Value())

	// Verify that the presence of NACK in request doesn't send an immediate response
	select {
	case <-respChannel.GetChannel().V3:
		assert.Fail(t, "Nack request should block until an update is available")
	default:
	}

	// Verify that an upstream update causes a response
	mockResponse.VersionInfo = "2"
	upstreamResponseChannel <- transport.NewResponseV3(&req, &mockResponse)

	gotResponse := <-respChannel.GetChannel().V3
	version := gotResponse.GetResponseVersion()
	assert.Equal(t, "2", version)

	// If we pass this point, it's safe to assume the respChannel is empty,
	// otherwise the test would block and not complete.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	orchestrator.shutdown(ctx)
	testutils.AssertSyncMapLen(t, 0, orchestrator.upstreamResponseMap.internal)

	assert.Equal(t, 1, len(orchestrator.downstreamResponseMap.watches))
	cancelWatch()
	assert.Equal(t, 0, len(orchestrator.downstreamResponseMap.watches))
}

type sequencedUpstreamClient struct {
	mu      sync.Mutex
	streams []chan transport.Response
	opened  chan int
}

func (c *sequencedUpstreamClient) OpenStream(transport.Request, string) (<-chan transport.Response, func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	stream := make(chan transport.Response, 1)
	c.streams = append(c.streams, stream)
	c.opened <- len(c.streams) - 1
	return stream, func() {}
}

func (c *sequencedUpstreamClient) send(index int, response transport.Response) {
	c.mu.Lock()
	stream := c.streams[index]
	c.mu.Unlock()
	stream <- response
}

type gatedResponseCache struct {
	cache.Cache
	gateVersion string
	gate        chan struct{}
	entered     chan struct{}
	completed   chan struct{}
}

func (c *gatedResponseCache) SetResponseIf(
	key string,
	response transport.Response,
	shouldSet func() bool,
) (*cache.RequestsStore, bool, error) {
	if response.GetPayloadVersion() == c.gateVersion {
		close(c.entered)
		<-c.gate
		defer close(c.completed)
	}
	return c.Cache.SetResponseIf(key, response, shouldSet)
}

func TestSupersededUpstreamCannotOverwriteNewerResponse(t *testing.T) {
	scope := stats.NewMockScope("superseded_upstream")
	upstreamClient := &sequencedUpstreamClient{opened: make(chan int, 2)}
	orchestrator := &orchestrator{
		logger:                log.MockLogger,
		scope:                 scope,
		mapper:                mapper.NewMock(t),
		upstreamClient:        upstreamClient,
		downstreamResponseMap: newDownstreamResponseMap(),
		upstreamResponseMap:   newUpstreamResponseMap(),
	}
	const ttl = 50 * time.Millisecond
	innerCache, err := cache.NewCache(100, orchestrator.onCacheEvicted, ttl, log.MockLogger, scope)
	assert.NoError(t, err)
	gatedCache := &gatedResponseCache{
		Cache:       innerCache,
		gateVersion: "2",
		gate:        make(chan struct{}),
		entered:     make(chan struct{}),
		completed:   make(chan struct{}),
	}
	orchestrator.cache = gatedCache
	defer orchestrator.upstreamResponseMap.deleteAll()

	request := func() transport.Request {
		return transport.NewRequestV3(&gcp.Request{
			TypeUrl:     listenerTypeURL,
			VersionInfo: "0",
		})
	}
	reqOld := request()
	_, cancelOld := orchestrator.CreateWatch(reqOld)
	defer cancelOld()
	assert.Equal(t, 0, <-upstreamClient.opened)

	upstreamClient.send(0, transport.NewResponseV3(reqOld.GetRaw().V3, &discovery.DiscoveryResponse{
		VersionInfo: "2",
		TypeUrl:     listenerTypeURL,
	}))
	select {
	case <-gatedCache.entered:
	case <-time.After(time.Second):
		t.Fatal("old upstream response did not reach the cache")
	}

	time.Sleep(2 * ttl)
	_, cancelExpired := orchestrator.CreateWatch(request())
	defer cancelExpired()
	assert.Equal(t, 1, <-upstreamClient.opened)

	reqNew := request()
	newWatch, cancelNew := orchestrator.CreateWatch(reqNew)
	defer cancelNew()
	upstreamClient.send(1, transport.NewResponseV3(reqNew.GetRaw().V3, &discovery.DiscoveryResponse{
		VersionInfo: "3",
		TypeUrl:     listenerTypeURL,
	}))
	select {
	case response := <-newWatch.GetChannel().V3:
		got, err := response.GetDiscoveryResponse()
		assert.NoError(t, err)
		assert.Equal(t, "3", got.GetVersionInfo())
	case <-time.After(time.Second):
		t.Fatal("replacement upstream did not deliver version 3")
	}

	close(gatedCache.gate)
	select {
	case <-gatedCache.completed:
	case <-time.After(time.Second):
		t.Fatal("superseded upstream did not finish")
	}

	cached, err := orchestrator.cache.Fetch("lds")
	assert.NoError(t, err)
	assert.Equal(t, "3", cached.Resp.GetPayloadVersion())

	select {
	case response := <-newWatch.GetChannel().V3:
		got, err := response.GetDiscoveryResponse()
		assert.NoError(t, err)
		assert.NotEqual(t, "2", got.GetVersionInfo(), "superseded response was sent after version 3")
	case <-time.After(100 * time.Millisecond):
	}
}

type recordedUpstreamStream struct {
	names    []string
	channel  chan transport.Response
	shutdown chan struct{}
}

type recordingUpstreamClient struct {
	mu      sync.Mutex
	streams []*recordedUpstreamStream
	opened  chan *recordedUpstreamStream
}

func (c *recordingUpstreamClient) OpenStream(req transport.Request, _ string) (<-chan transport.Response, func()) {
	stream := &recordedUpstreamStream{
		names:    append([]string(nil), req.GetResourceNames()...),
		channel:  make(chan transport.Response, 1),
		shutdown: make(chan struct{}),
	}
	var once sync.Once
	c.mu.Lock()
	c.streams = append(c.streams, stream)
	c.mu.Unlock()
	c.opened <- stream
	return stream.channel, func() { once.Do(func() { close(stream.shutdown) }) }
}

func TestUpstreamSubscriptionExpansionSupersedesStream(t *testing.T) {
	scope := stats.NewMockScope("subscription_expansion")
	upstreamClient := &recordingUpstreamClient{opened: make(chan *recordedUpstreamStream, 8)}
	o := &orchestrator{
		logger:                log.MockLogger,
		scope:                 scope,
		mapper:                mapper.NewMock(t),
		upstreamClient:        upstreamClient,
		downstreamResponseMap: newDownstreamResponseMap(),
		upstreamResponseMap:   newUpstreamResponseMap(),
	}
	innerCache, err := cache.NewCache(100, o.onCacheEvicted, 0, log.MockLogger, scope)
	assert.NoError(t, err)
	o.cache = innerCache
	defer o.upstreamResponseMap.deleteAll()

	newReq := func(version string, names []string) transport.Request {
		return transport.NewRequestV3(&gcp.Request{
			TypeUrl:       listenerTypeURL,
			VersionInfo:   version,
			ResourceNames: names,
		})
	}

	// Initial explicit subscription [a] opens stream 0.
	w1, cancel1 := o.CreateWatch(newReq("", []string{"a"}))
	defer cancel1()
	s0 := <-upstreamClient.opened
	assert.Equal(t, []string{"a"}, s0.names)

	s0.channel <- transport.NewResponseV3(newReq("", []string{"a"}).GetRaw().V3, &discovery.DiscoveryResponse{
		VersionInfo: "v1", TypeUrl: listenerTypeURL,
	})
	resp := <-w1.GetChannel().V3
	assert.Equal(t, "v1", resp.GetResponseVersion())

	// Growing subscription to [a, b] supersedes stream 0 with [a, b] and does not push stale [a] from cache.
	w2, cancel2 := o.CreateWatch(newReq("", []string{"a", "b"}))
	defer cancel2()
	s1 := <-upstreamClient.opened
	assert.Equal(t, []string{"a", "b"}, s1.names)
	select {
	case <-s0.shutdown:
	case <-time.After(time.Second):
		t.Fatal("superseded stream 0 was not shut down")
	}
	select {
	case stale := <-w2.GetChannel().V3:
		t.Fatalf("expected replacement stream response, got stale cached response %q", stale.GetResponseVersion())
	case <-time.After(50 * time.Millisecond):
	}

	// Closing superseded stream 0's response channel must not evict the cache or close stream 1.
	close(s0.channel)

	// Overlapping growth [a, c] produces sorted union [a, b, c] and shuts down stream 1.
	_, cancel3 := o.CreateWatch(newReq("", []string{"a", "c"}))
	defer cancel3()
	s2 := <-upstreamClient.opened
	assert.Equal(t, []string{"a", "b", "c"}, s2.names)
	select {
	case <-s1.shutdown:
	case <-time.After(time.Second):
		t.Fatal("superseded stream 1 was not shut down")
	}

	// Reordered subset [b, a] is already covered by [a, b, c] and reuses stream 2.
	_, cancel4 := o.CreateWatch(newReq("", []string{"b", "a"}))
	defer cancel4()
	select {
	case unexpected := <-upstreamClient.opened:
		t.Fatalf("subset subscription unexpectedly opened stream with %v", unexpected.names)
	case <-time.After(50 * time.Millisecond):
	}

	// Wildcard (empty ResourceNames) subsumes explicit names and supersedes stream 2.
	wWildcard, cancelWildcard := o.CreateWatch(newReq("", nil))
	defer cancelWildcard()
	s3 := <-upstreamClient.opened
	assert.Empty(t, s3.names)
	select {
	case <-s2.shutdown:
	case <-time.After(time.Second):
		t.Fatal("superseded stream 2 was not shut down")
	}

	// Any explicit subscription after wildcard reuses the wildcard stream.
	_, cancel5 := o.CreateWatch(newReq("", []string{"d"}))
	defer cancel5()
	select {
	case unexpected := <-upstreamClient.opened:
		t.Fatalf("explicit subscription after wildcard unexpectedly opened stream with %v", unexpected.names)
	case <-time.After(50 * time.Millisecond):
	}

	// Current wildcard stream delivers updates cleanly after earlier superseded streams closed.
	s3.channel <- transport.NewResponseV3(newReq("", nil).GetRaw().V3, &discovery.DiscoveryResponse{
		VersionInfo: "v2", TypeUrl: listenerTypeURL,
	})
	select {
	case got := <-wWildcard.GetChannel().V3:
		assert.Equal(t, "v2", got.GetResponseVersion())
	case <-time.After(time.Second):
		t.Fatal("current wildcard stream did not deliver v2")
	}
	cached, err := o.cache.Fetch("lds")
	assert.NoError(t, err)
	assert.Equal(t, "v2", cached.Resp.GetPayloadVersion())
}
