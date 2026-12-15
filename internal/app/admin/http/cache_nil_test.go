package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	gcpv3 "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
	resourcev3 "github.com/envoyproxy/go-control-plane/pkg/resource/v3"
	"github.com/envoyproxy/xds-relay/internal/app/cache"
	"github.com/envoyproxy/xds-relay/internal/app/mapper"
	"github.com/envoyproxy/xds-relay/internal/app/orchestrator"
	"github.com/envoyproxy/xds-relay/internal/app/transport"
	"github.com/envoyproxy/xds-relay/internal/app/upstream"
	"github.com/envoyproxy/xds-relay/internal/pkg/stats"
	"github.com/stretchr/testify/assert"
	"github.com/uber-go/tally/v4"
)

// A key that has a registered watch but no upstream response yet has a nil Resp.
// The admin endpoints must answer, not dereference it.
func TestAdminServer_CacheEndpointsBeforeFirstResponse(t *testing.T) {
	ctx := context.Background()
	m := mapper.NewMock(t)
	upstreamCh := make(chan *discoveryv3.DiscoveryResponse)
	client := upstream.NewMockV3(
		ctx,
		upstream.CallOptions{SendTimeout: time.Second},
		nil,
		nil,
		upstreamCh,
		nil,
		nil,
		func(m interface{}) error { return nil },
		stats.NewMockScope("mock"),
	)
	o := orchestrator.NewMock(t, m, client, tally.NewTestScope("mock_orchestrator", make(map[string]string)))

	_, cancelWatch := o.CreateWatch(transport.NewRequestV3(&gcpv3.Request{
		TypeUrl: resourcev3.EndpointType,
		Node: &corev3.Node{
			Id:      testNode1,
			Cluster: testCluster,
		},
		ResourceNames: []string{"res"},
	}))
	defer cancelWatch()

	keys, err := o.GetDownstreamAggregatedKeys()
	assert.NoError(t, err)
	assert.Len(t, keys, 1)
	var key string
	for k := range keys {
		key = k
	}

	cases := []struct {
		name    string
		handler http.HandlerFunc
		url     string
		status  int
	}{
		{"version", versionHandler(&o), "/cache/version/" + key, http.StatusNotFound},
		{"eds", edsDumpHandler(&o), "/cache/eds/" + key, http.StatusNotFound},
		{"cache", cacheDumpHandler(&o), "/cache/" + key, http.StatusOK},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest("GET", tc.url, nil)
			assert.NoError(t, err)
			rr := httptest.NewRecorder()
			assert.NotPanics(t, func() { tc.handler.ServeHTTP(rr, req) })
			assert.Equal(t, tc.status, rr.Code)
		})
	}
}

type zeroResourceCache struct{}

func (zeroResourceCache) FetchReadOnly(string) (cache.Resource, error) {
	return cache.Resource{}, nil
}

// A key past its TTL is returned as a zero Resource with nil Requests.
// printCacheEntries must skip it instead of walking the nil Requests store.
func TestPrintCacheEntriesSkipsEvictedResource(t *testing.T) {
	rr := httptest.NewRecorder()
	assert.NotPanics(t, func() {
		printCacheEntries([]string{"expired-key"}, zeroResourceCache{}, rr, false)
	})
	assert.Equal(t, "", rr.Body.String())
}
