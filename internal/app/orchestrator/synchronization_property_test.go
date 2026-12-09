package orchestrator

import (
	"fmt"
	"io"
	"testing"
	"testing/synctest"

	core "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	discovery "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	gcp "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	"github.com/envoyproxy/xds-relay/internal/app/cache"
	"github.com/envoyproxy/xds-relay/internal/app/transport"
	"github.com/envoyproxy/xds-relay/internal/pkg/log"
	"github.com/envoyproxy/xds-relay/internal/pkg/stats"
	"pgregory.net/rapid"
)

type syncCommand struct {
	action string
	key    int
	slot   int
	cached bool
}

const syncPublish = "publish"

func TestUpstreamSynchronizationProperties(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// Hide testing.T.Deadline: real test deadlines cannot be queried
		// inside a synctest bubble, which has its own virtual clock.
		rapid.Check(struct{ rapid.TB }{t}, func(t *rapid.T) {
			commands := rapid.SliceOfN(rapid.Custom(func(t *rapid.T) syncCommand {
				return syncCommand{
					action: rapid.SampledFrom([]string{
						"subscribe", "cancel", syncPublish, "hold", "release", "evict",
					}).Draw(t, "action"),
					key:    rapid.IntRange(0, 1).Draw(t, "key"),
					slot:   rapid.IntRange(0, 63).Draw(t, "slot"),
					cached: rapid.Bool().Draw(t, "request-cached-response"),
				}
			}), 1, 64).Draw(t, "commands")

			fleet := newSyncPropertyFleet(t)
			defer fleet.close()
			for index, command := range commands {
				t.Logf("step %d: %+v", index, command)
				fleet.step(command)
				fleet.check()
			}
			// Every held response is eventually released, including responses
			// whose streams were superseded more than once.
			for _, write := range fleet.pending {
				fleet.release(write)
				fleet.check()
			}
		})
	})
}

type syncPropertyMapper struct{}

func (syncPropertyMapper) GetKey(request transport.Request) (string, error) {
	return request.GetNodeID(), nil
}

type syncPropertyStream struct {
	key     int
	channel chan transport.Response
	pending bool
}

type syncPropertyUpstream struct {
	opened []*syncPropertyStream
}

func (u *syncPropertyUpstream) OpenStream(request transport.Request, _ string) (<-chan transport.Response, func()) {
	key := 0
	if request.GetNodeID() == "key-1" {
		key = 1
	}
	stream := &syncPropertyStream{key: key, channel: make(chan transport.Response, 1)}
	u.opened = append(u.opened, stream)
	return stream.channel, func() {}
}

type syncPropertyWrite struct {
	transport.Response
	stream   *syncPropertyStream
	version  string
	gate     chan struct{}
	entered  bool
	released bool
}

type syncPropertyCache struct{ cache.Cache }

func (c syncPropertyCache) SetResponseIf(
	key string, response transport.Response, shouldSet func() bool,
) (*cache.RequestsStore, bool, error) {
	write := response.(*syncPropertyWrite)
	write.entered = true
	<-write.gate
	return c.Cache.SetResponseIf(key, response, shouldSet)
}

type syncPropertyWatch struct {
	key      int
	request  transport.Request
	watch    transport.Watch
	cancel   func()
	active   bool
	expected string
}

type syncPropertyModel struct {
	present bool
	owner   *syncPropertyStream
	version string
}

type syncPropertyFleet struct {
	t            *rapid.T
	orchestrator *orchestrator
	upstream     *syncPropertyUpstream
	model        [2]syncPropertyModel
	watches      []*syncPropertyWatch
	pending      []*syncPropertyWrite
	nextVersion  int
}

func newSyncPropertyFleet(t *rapid.T) *syncPropertyFleet {
	scope := stats.NewMockScope("synchronization_property")
	logger := log.New("error", io.Discard)
	upstream := &syncPropertyUpstream{}
	o := &orchestrator{
		logger:                logger,
		scope:                 scope,
		mapper:                syncPropertyMapper{},
		upstreamClient:        upstream,
		downstreamResponseMap: newDownstreamResponseMap(),
		upstreamResponseMap:   newUpstreamResponseMap(),
	}
	// Explicit eviction uses the same callback as TTL/LRU eviction, without
	// making the generated schedule depend on wall-clock time.
	inner, err := cache.NewCache(0, o.onCacheEvicted, 0, logger, scope)
	if err != nil {
		t.Fatal(err)
	}
	o.cache = syncPropertyCache{inner}
	return &syncPropertyFleet{t: t, orchestrator: o, upstream: upstream}
}

func (f *syncPropertyFleet) step(command syncCommand) {
	switch command.action {
	case "subscribe":
		f.subscribe(command.key, command.cached)
	case "cancel":
		if len(f.watches) > 0 {
			watch := f.watches[command.slot%len(f.watches)]
			watch.cancel()
			watch.active = false
		}
	case syncPublish, "hold":
		if f.model[command.key].owner == nil {
			f.subscribe(command.key, false)
		}
		stream := f.model[command.key].owner
		if stream.pending {
			return
		}
		f.nextVersion++
		// Treat versions as opaque tokens, not numbers to compare.
		version := fmt.Sprintf("response-%x", f.nextVersion*7919)
		request := &gcp.Request{
			Node: &core.Node{Id: fmt.Sprintf("key-%d", command.key)}, TypeUrl: listenerTypeURL,
		}
		write := &syncPropertyWrite{
			Response: transport.NewResponseV3(request, &discovery.DiscoveryResponse{
				VersionInfo: version, TypeUrl: listenerTypeURL,
			}),
			stream: stream, version: version, gate: make(chan struct{}),
		}
		stream.pending = true
		f.pending = append(f.pending, write)
		stream.channel <- write
		synctest.Wait()
		if !write.entered {
			f.t.Fatal("current upstream did not reach the cache write gate")
		}
		if command.action == syncPublish {
			f.release(write)
		}
	case "release":
		if len(f.pending) > 0 {
			f.release(f.pending[command.slot%len(f.pending)])
		}
	case "evict":
		model := &f.model[command.key]
		if model.present {
			if err := f.orchestrator.cache.DeleteKey(fmt.Sprintf("key-%d", command.key)); err != nil {
				f.t.Fatal(err)
			}
			*model = syncPropertyModel{}
			for _, watch := range f.watches {
				if watch.key == command.key {
					watch.active = false
				}
			}
		}
	}
	synctest.Wait()
}

func (f *syncPropertyFleet) subscribe(key int, cached bool) {
	model := &f.model[key]
	request := &gcp.Request{
		Node: &core.Node{Id: fmt.Sprintf("key-%d", key)}, TypeUrl: listenerTypeURL,
		VersionInfo: model.version,
	}
	if cached {
		request.VersionInfo = ""
	}
	transportRequest := transport.NewRequestV3(request)
	watch, cancel := f.orchestrator.CreateWatch(transportRequest)
	model.present = true
	if model.owner == nil {
		model.owner = f.upstream.opened[len(f.upstream.opened)-1]
	}
	state := &syncPropertyWatch{
		key: key, request: transportRequest, watch: watch, cancel: cancel, active: true,
	}
	if cached {
		state.expected = model.version
	}
	f.watches = append(f.watches, state)
	synctest.Wait()
}

func (f *syncPropertyFleet) release(write *syncPropertyWrite) {
	if write.released {
		return
	}
	write.released = true
	model := &f.model[write.stream.key]
	if model.owner == write.stream {
		model.version = write.version
		for _, watch := range f.watches {
			if watch.active && watch.key == write.stream.key {
				watch.expected = write.version
			}
		}
	}
	close(write.gate)
	synctest.Wait()
	write.stream.pending = false
}

func (f *syncPropertyFleet) check() {
	f.t.Helper()
	synctest.Wait()
	for key, model := range f.model {
		cached, err := f.orchestrator.cache.Fetch(fmt.Sprintf("key-%d", key))
		if !model.present {
			if err == nil || cached != nil {
				f.t.Fatalf("evicted key %d was resurrected", key)
			}
			continue
		}
		if err != nil || cached == nil {
			f.t.Fatalf("live key %d disappeared: %v", key, err)
		}
		version := ""
		if cached.Resp != nil {
			version = cached.Resp.GetPayloadVersion()
		}
		if version != model.version {
			f.t.Fatalf("key %d has version %q, want %q", key, version, model.version)
		}
		expectedRequests := make(map[transport.Request]bool)
		for _, watch := range f.watches {
			if watch.active && watch.key == key {
				expectedRequests[watch.request] = true
			}
		}
		cached.Requests.ForEach(func(request transport.Request) {
			if !expectedRequests[request] {
				f.t.Fatalf("key %d retained an unexpected downstream subscription", key)
			}
			delete(expectedRequests, request)
		})
		if len(expectedRequests) > 0 {
			f.t.Fatalf("key %d lost downstream subscriptions", key)
		}
	}
	streams := 0
	f.orchestrator.upstreamResponseMap.internal.Range(func(key, value interface{}) bool {
		streams++
		current := value.(upstreamResponseChannel)
		found := false
		for index, model := range f.model {
			if key == fmt.Sprintf("key-%d", index) && model.owner != nil {
				found = current.response == model.owner.channel
			}
		}
		if !found {
			f.t.Fatalf("unexpected upstream stream for %s", key)
		}
		return true
	})
	expectedStreams := 0
	for _, model := range f.model {
		if model.owner != nil {
			expectedStreams++
		}
	}
	if streams != expectedStreams {
		f.t.Fatalf("have %d upstream streams, want %d", streams, expectedStreams)
	}
	for _, watch := range f.watches {
		select {
		case response, open := <-watch.watch.GetChannel().V3:
			if !open {
				if watch.active {
					f.t.Fatal("live downstream watch was closed")
				}
			} else if watch.expected == "" || response.GetResponseVersion() != watch.expected {
				f.t.Fatalf("unexpected downstream response %q, want %q",
					response.GetResponseVersion(), watch.expected)
			}
		default:
			if !watch.active || watch.expected != "" {
				f.t.Fatal("downstream response or watch closure was not delivered")
			}
		}
		watch.expected = ""
	}
}

func (f *syncPropertyFleet) close() {
	// Cleanup must also work during Rapid shrinking and fatal assertions.
	for _, write := range f.pending {
		if !write.released {
			close(write.gate)
			write.released = true
		}
	}
	synctest.Wait()
	f.orchestrator.upstreamResponseMap.deleteAll()
	for _, watch := range f.watches {
		watch.cancel()
	}
	synctest.Wait()
}
