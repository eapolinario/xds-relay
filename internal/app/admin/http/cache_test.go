package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	endpointv3 "github.com/envoyproxy/go-control-plane/envoy/config/endpoint/v3"
	listenerv3 "github.com/envoyproxy/go-control-plane/envoy/config/listener/v3"
	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"

	gcpv3 "github.com/envoyproxy/go-control-plane/pkg/cache/v3"

	resourcev3 "github.com/envoyproxy/go-control-plane/pkg/resource/v3"
	"github.com/envoyproxy/xds-relay/internal/app/mapper"
	"github.com/envoyproxy/xds-relay/internal/app/orchestrator"
	"github.com/envoyproxy/xds-relay/internal/app/transport"
	"github.com/envoyproxy/xds-relay/internal/app/upstream"
	"github.com/envoyproxy/xds-relay/internal/pkg/stats"
	"github.com/envoyproxy/xds-relay/pkg/marshallable"

	"github.com/stretchr/testify/assert"
	"github.com/uber-go/tally/v4"
	any "google.golang.org/protobuf/types/known/anypb"
)

const (
	testNode1       = "test-1"
	testNode2       = "test-2"
	testCluster     = "test-prod"
	testLDSResource = "lds resource"
	testCDSResource = "cds resource"
)

func TestAdminServer_VersionHandler(t *testing.T) {
	ctx := context.Background()
	mapper := mapper.NewMock(t)
	upstreamResponseChannel := make(chan *discoveryv3.DiscoveryResponse)
	mockScope := tally.NewTestScope("mock_orchestrator", make(map[string]string))
	client := upstream.NewMockV3(
		ctx,
		upstream.CallOptions{
			SendTimeout:   time.Second,
			StreamTimeout: 0 * time.Second,
		},
		nil,
		nil,
		nil,
		nil,
		upstreamResponseChannel,
		func(m interface{}) error { return nil },
		stats.NewMockScope("mock"),
	)
	orchestrator := orchestrator.NewMock(t, mapper, client, mockScope)

	respChannel, cancelWatch := orchestrator.CreateWatch(transport.NewRequestV3(&gcpv3.Request{
		TypeUrl: resourcev3.ClusterType,
		Node: &corev3.Node{
			Id:      testNode1,
			Cluster: testCluster,
		},
		ResourceNames: []string{"res"},
	}))

	clusterAny, _ := any.New(&clusterv3.Cluster{})

	upstreamResponseChannel <- &discoveryv3.DiscoveryResponse{
		VersionInfo: "123",
		TypeUrl:     resourcev3.ClusterType,
		Resources: []*any.Any{
			clusterAny,
		},
	}
	<-respChannel.GetChannel().V3

	req, err := http.NewRequest("GET", "/cache/version/test_cdsv3", nil)
	assert.NoError(t, err)
	rr := httptest.NewRecorder()
	handler := versionHandler(&orchestrator)
	handler.ServeHTTP(rr, req)

	version := &marshallable.Version{}
	err = json.Unmarshal(rr.Body.Bytes(), version)
	assert.NoError(t, err)
	assert.Equal(t, http.StatusOK, rr.Code)
	assert.Equal(t, "123", version.Version)
	cancelWatch()
}

func TestAdminServer_VersionHandler404(t *testing.T) {
	ctx := context.Background()
	mapper := mapper.NewMock(t)
	upstreamCdsResponseChannel := make(chan *discoveryv3.DiscoveryResponse)
	client := upstream.NewMockV3(
		ctx,
		upstream.CallOptions{
			SendTimeout:   time.Second,
			StreamTimeout: 0 * time.Second,
		},
		nil,
		nil,
		nil,
		nil,
		upstreamCdsResponseChannel,
		func(m interface{}) error { return nil },
		stats.NewMockScope("mock"),
	)
	orchestrator := orchestrator.NewMock(t, mapper, client, stats.NewMockScope("mock_orchestrator"))

	req, err := http.NewRequest("GET", "/cache/version/miss", nil)
	assert.NoError(t, err)
	rr := httptest.NewRecorder()
	handler := versionHandler(&orchestrator)

	handler.ServeHTTP(rr, req)
	assert.Equal(t, http.StatusNotFound, rr.Code)
}

func TestAdminServer_EDSDumpHandler(t *testing.T) {
	ctx := context.Background()
	mapper := mapper.NewMock(t)
	upstreamEdsResponseChannelV3 := make(chan *discoveryv3.DiscoveryResponse)
	client := upstream.NewMockV3(
		ctx,
		upstream.CallOptions{SendTimeout: time.Second},
		nil,
		nil,
		nil,
		upstreamEdsResponseChannelV3,
		nil,
		func(m interface{}) error { return nil },
		stats.NewMockScope("mock"),
	)
	orchestrator := orchestrator.NewMock(t, mapper, client, stats.NewMockScope("mock_orchestrator"))

	respChannelv3, cancelWatchv3 := orchestrator.CreateWatch(transport.NewRequestV3(&gcpv3.Request{
		TypeUrl: resourcev3.EndpointType,
		Node: &corev3.Node{
			Id:      testNode2,
			Cluster: "test-prod2",
		},
		ResourceNames: []string{"res"},
	}))

	endpointv3 := &endpointv3.ClusterLoadAssignment{
		ClusterName: "test-prod2",
		Endpoints: []*endpointv3.LocalityLbEndpoints{
			{
				LbEndpoints: []*endpointv3.LbEndpoint{
					{
						HostIdentifier: getEndpointV3("0.0.0.2"),
					},
					{
						HostIdentifier: getEndpointV3("0.0.0.3"),
					},
				},
			},
		},
	}

	endpointAnyV3, _ := any.New(endpointv3)
	upstreamEdsResponseChannelV3 <- &discoveryv3.DiscoveryResponse{
		VersionInfo: "1",
		TypeUrl:     resourcev3.EndpointType,
		Resources: []*any.Any{
			endpointAnyV3,
		},
	}

	<-respChannelv3.GetChannel().V3

	rr := getResponse(t, "edsv3", &orchestrator)
	assert.Equal(t, http.StatusOK, rr.Code)
	verifyEdsLen(t, rr, 2)

	cancelWatchv3()
}

func TestAdminServer_EDSDumpHandler404(t *testing.T) {
	ctx := context.Background()
	mapper := mapper.NewMock(t)
	upstreamEdsResponseChannel := make(chan *discoveryv3.DiscoveryResponse)
	client := upstream.NewMockV3(
		ctx,
		upstream.CallOptions{
			SendTimeout:   time.Second,
			StreamTimeout: 0 * time.Second,
		},
		nil,
		nil,
		nil,
		upstreamEdsResponseChannel,
		nil,
		func(m interface{}) error { return nil },
		stats.NewMockScope("mock"),
	)
	orchestrator := orchestrator.NewMock(t, mapper, client, stats.NewMockScope("mock_orchestrator"))

	rr := getResponse(t, "eds", &orchestrator)
	assert.Equal(t, http.StatusNotFound, rr.Code)
}

func TestAdminServer_KeyDumpHandler(t *testing.T) {
	ctx := context.Background()
	mapper := mapper.NewMock(t)
	upstreamLdsResponseChannel := make(chan *discoveryv3.DiscoveryResponse)
	upstreamCdsResponseChannel := make(chan *discoveryv3.DiscoveryResponse)
	client := upstream.NewMockV3(
		ctx,
		upstream.CallOptions{
			SendTimeout:   time.Second,
			StreamTimeout: 0 * time.Second,
		},
		nil,
		upstreamLdsResponseChannel,
		nil,
		nil,
		upstreamCdsResponseChannel,
		func(m interface{}) error { return nil },
		stats.NewMockScope("mock"),
	)
	orchestrator := orchestrator.NewMock(t, mapper, client, stats.NewMockScope("mock_orchestrator"))

	verifyKeyLen(t, 0, &orchestrator)

	respChannel, cancelWatch := orchestrator.CreateWatch(transport.NewRequestV3(&gcpv3.Request{
		TypeUrl: resourcev3.ListenerType,
		Node: &corev3.Node{
			Id:      testNode1,
			Cluster: testCluster,
		},
	}))

	respChannel2, cancelWatch2 := orchestrator.CreateWatch(transport.NewRequestV3(&gcpv3.Request{
		TypeUrl: resourcev3.ClusterType,
		Node: &corev3.Node{
			Id:      testNode1,
			Cluster: testCluster,
		},
	}))

	upstreamLdsResponseChannel <- &discoveryv3.DiscoveryResponse{
		VersionInfo: "1",
		TypeUrl:     resourcev3.ListenerType,
		Resources:   []*any.Any{},
	}
	upstreamCdsResponseChannel <- &discoveryv3.DiscoveryResponse{
		VersionInfo: "1",
		TypeUrl:     resourcev3.ClusterType,
		Resources:   []*any.Any{},
	}
	<-respChannel.GetChannel().V3
	<-respChannel2.GetChannel().V3

	verifyKeyLen(t, 2, &orchestrator)
	cancelWatch()
	cancelWatch2()
}

// Cache Dump Handler tests
func TestAdminServer_CacheDumpHandler(t *testing.T) {
	ctx := context.Background()
	mapper := mapper.NewMock(t)
	upstreamResponseChannel := make(chan *discoveryv3.DiscoveryResponse)
	mockScope := tally.NewTestScope("mock_orchestrator", make(map[string]string))
	client := upstream.NewMockV3(
		ctx,
		upstream.CallOptions{
			SendTimeout:   time.Second,
			StreamTimeout: 0 * time.Second,
		},
		nil,
		upstreamResponseChannel,
		nil,
		nil,
		nil,
		func(m interface{}) error { return nil },
		stats.NewMockScope("mock"),
	)
	orchestrator := orchestrator.NewMock(t, mapper, client, mockScope)
	assert.NotNil(t, orchestrator)

	reqNode := corev3.Node{
		Id:      testNode1,
		Cluster: testCluster,
	}
	gcpReq := gcpv3.Request{
		TypeUrl: resourcev3.ListenerType,
		Node:    &reqNode,
	}
	respChannel, cancelWatch := orchestrator.CreateWatch(transport.NewRequestV3(&gcpReq))
	assert.NotNil(t, respChannel)

	listener := &listenerv3.Listener{
		Name: testLDSResource,
	}
	listenerAny, err := any.New(listener)
	assert.NoError(t, err)
	resp := discoveryv3.DiscoveryResponse{
		VersionInfo: "1",
		TypeUrl:     resourcev3.ListenerType,
		Resources: []*any.Any{
			listenerAny,
		},
	}
	upstreamResponseChannel <- &resp
	gotResponse := <-respChannel.GetChannel().V3
	gotDiscoveryResponse, err := gotResponse.GetDiscoveryResponse()
	assert.NoError(t, err)
	assert.Equal(t, &resp, gotDiscoveryResponse)

	req, err := http.NewRequest("GET", cacheURL+"/test_lds", nil)
	assert.NoError(t, err)

	rr := httptest.NewRecorder()
	handler := cacheDumpHandler(&orchestrator)

	handler.ServeHTTP(rr, req)
	assert.Equal(t, http.StatusOK, rr.Code)

	var actualResponse map[string]interface{}
	err = json.Unmarshal(rr.Body.Bytes(), &actualResponse)
	assert.NoError(t, err)

	filecontentsLds, err := os.ReadFile("testdata/entire_cachev3_lds.json")
	assert.NoError(t, err)
	var expectedLdsResponse map[string]interface{}
	err = json.Unmarshal(filecontentsLds, &expectedLdsResponse)
	assert.NoError(t, err)

	actualCacheResponse := actualResponse["Cache"].([]interface{})
	assert.Equal(t, len(actualCacheResponse), 1)

	assert.Equal(t, expectedLdsResponse["Key"], actualCacheResponse[0].(map[string]interface{})["Key"])
	assert.Equal(t, expectedLdsResponse["Resp"], actualCacheResponse[0].(map[string]interface{})["Resp"])
	cancelWatch()
}

func TestAdminServer_CacheDumpHandler_NotFound(t *testing.T) {
	ctx := context.Background()
	mapper := mapper.NewMock(t)
	upstreamResponseChannel := make(chan *discoveryv3.DiscoveryResponse)
	mockScope := tally.NewTestScope("mock_orchestrator", make(map[string]string))
	client := upstream.NewMockV3(
		ctx,
		upstream.CallOptions{
			SendTimeout:   time.Second,
			StreamTimeout: 0 * time.Second,
		},
		nil,
		nil,
		nil,
		nil,
		upstreamResponseChannel,
		func(m interface{}) error { return nil },
		stats.NewMockScope("mock"),
	)
	orchestrator := orchestrator.NewMock(t, mapper, client, mockScope)
	assert.NotNil(t, orchestrator)

	req, err := http.NewRequest("GET", cacheURL+"/cds", nil)
	assert.NoError(t, err)

	rr := httptest.NewRecorder()
	handler := cacheDumpHandler(&orchestrator)

	handler.ServeHTTP(rr, req)
	assert.Equal(t, http.StatusOK, rr.Code)
	assert.Equal(t, "", rr.Body.String())
}

func testAdminServerCacheDumpHelper(t *testing.T, isVerbose bool, urls []string) {
	for _, url := range urls {
		t.Run(url, func(t *testing.T) {
			ctx := context.Background()
			mapper := mapper.NewMock(t)
			upstreamResponseChannelLDS := make(chan *discoveryv3.DiscoveryResponse)
			upstreamResponseChannelCDS := make(chan *discoveryv3.DiscoveryResponse)
			mockScope := tally.NewTestScope("mock_orchestrator", make(map[string]string))
			client := upstream.NewMockV3(
				ctx,
				upstream.CallOptions{
					SendTimeout:   time.Second,
					StreamTimeout: 0 * time.Second,
				},
				nil,
				upstreamResponseChannelLDS,
				nil,
				nil,
				upstreamResponseChannelCDS,
				func(m interface{}) error { return nil },
				stats.NewMockScope("mock"),
			)
			orchestrator := orchestrator.NewMock(t, mapper, client, mockScope)
			assert.NotNil(t, orchestrator)

			req1Node := corev3.Node{
				Id:      testNode1,
				Cluster: testCluster,
			}
			gcpReq1 := gcpv3.Request{
				TypeUrl: resourcev3.ListenerType,
				Node:    &req1Node,
			}
			ldsRespChannel, cancelLDSWatch := orchestrator.CreateWatch(transport.NewRequestV3(&gcpReq1))
			assert.NotNil(t, ldsRespChannel)

			req2Node := corev3.Node{
				Id:      testNode2,
				Cluster: testCluster,
			}
			gcpReq2 := gcpv3.Request{
				TypeUrl: resourcev3.ClusterType,
				Node:    &req2Node,
			}
			cdsRespChannel, cancelCDSWatch := orchestrator.CreateWatch(transport.NewRequestV3(&gcpReq2))
			assert.NotNil(t, cdsRespChannel)

			listener := &listenerv3.Listener{
				Name: testLDSResource,
			}
			listenerAny, err := any.New(listener)
			assert.NoError(t, err)
			resp := discoveryv3.DiscoveryResponse{
				VersionInfo: "1",
				TypeUrl:     resourcev3.ListenerType,
				Resources: []*any.Any{
					listenerAny,
				},
			}
			upstreamResponseChannelLDS <- &resp
			gotResponse := <-ldsRespChannel.GetChannel().V3
			gotDiscoveryResponse, err := gotResponse.GetDiscoveryResponse()
			assert.NoError(t, err)
			assert.Equal(t, &resp, gotDiscoveryResponse)

			cluster := &clusterv3.Cluster{
				Name: testCDSResource,
			}
			clusterAny, err := any.New(cluster)
			assert.NoError(t, err)
			resp = discoveryv3.DiscoveryResponse{
				VersionInfo: "2",
				TypeUrl:     resourcev3.ClusterType,
				Resources: []*any.Any{
					clusterAny,
				},
			}
			upstreamResponseChannelCDS <- &resp
			gotResponse = <-cdsRespChannel.GetChannel().V3
			gotDiscoveryResponse, err = gotResponse.GetDiscoveryResponse()
			assert.NoError(t, err)
			assert.Equal(t, &resp, gotDiscoveryResponse)

			req, err := http.NewRequest("GET", url, nil)
			assert.NoError(t, err)

			rr := httptest.NewRecorder()
			handler := cacheDumpHandler(&orchestrator)

			handler.ServeHTTP(rr, req)
			assert.Equal(t, http.StatusOK, rr.Code)

			verifyCacheOutput(t, rr, isVerbose, "testdata/entire_cachev3_cds.json", "testdata/entire_cachev3_lds.json")
			cancelLDSWatch()
			cancelCDSWatch()
		})
	}
}

func TestAdminServer_CacheDumpHandler_EntireCache(t *testing.T) {
	testAdminServerCacheDumpHelper(t, false, []string{cacheURL, cacheURL + "/", cacheURL + "/*"})
}

func TestAdminServer_CacheDumpHandler_WildcardSuffix(t *testing.T) {
	testAdminServerCacheDumpHelper(t, false, []string{cacheURL + "/t*", cacheURL + "/tes*", cacheURL + "/test*"})
}

func TestAdminServer_CacheDumpHandler_WildcardSuffix_NotFound(t *testing.T) {
	wildcardKeys := []string{"/b*", "/tesa*", "/t*est*"}
	for _, key := range wildcardKeys {
		t.Run(key, func(t *testing.T) {
			url := cacheURL + key
			ctx := context.Background()
			mapper := mapper.NewMock(t)
			upstreamResponseChannelLDS := make(chan *discoveryv3.DiscoveryResponse)
			upstreamResponseChannelCDS := make(chan *discoveryv3.DiscoveryResponse)
			mockScope := tally.NewTestScope("mock_orchestrator", make(map[string]string))
			client := upstream.NewMockV3(
				ctx,
				upstream.CallOptions{
					SendTimeout:   time.Second,
					StreamTimeout: 0 * time.Second,
				},
				nil,
				upstreamResponseChannelLDS,
				nil,
				nil,
				upstreamResponseChannelCDS,
				func(m interface{}) error { return nil },
				stats.NewMockScope("mock"),
			)
			orchestrator := orchestrator.NewMock(t, mapper, client, mockScope)
			assert.NotNil(t, orchestrator)

			req1Node := corev3.Node{
				Id:      testNode1,
				Cluster: testCluster,
			}
			gcpReq1 := gcpv3.Request{
				TypeUrl: resourcev3.ListenerType,
				Node:    &req1Node,
			}
			ldsRespChannel, cancelLDSWatch := orchestrator.CreateWatch(transport.NewRequestV3(&gcpReq1))
			assert.NotNil(t, ldsRespChannel)

			req2Node := corev3.Node{
				Id:      testNode2,
				Cluster: testCluster,
			}
			gcpReq2 := gcpv3.Request{
				TypeUrl: resourcev3.ClusterType,
				Node:    &req2Node,
			}
			cdsRespChannel, cancelCDSWatch := orchestrator.CreateWatch(transport.NewRequestV3(&gcpReq2))
			assert.NotNil(t, cdsRespChannel)

			listener := &listenerv3.Listener{
				Name: testLDSResource,
			}
			listenerAny, err := any.New(listener)
			assert.NoError(t, err)
			resp := discoveryv3.DiscoveryResponse{
				VersionInfo: "1",
				TypeUrl:     resourcev3.ListenerType,
				Resources: []*any.Any{
					listenerAny,
				},
			}
			upstreamResponseChannelLDS <- &resp
			gotResponse := <-ldsRespChannel.GetChannel().V3
			gotDiscoveryResponse, err := gotResponse.GetDiscoveryResponse()
			assert.NoError(t, err)
			assert.Equal(t, &resp, gotDiscoveryResponse)

			cluster := &clusterv3.Cluster{
				Name: testCDSResource,
			}
			clusterAny, err := any.New(cluster)
			assert.NoError(t, err)
			resp = discoveryv3.DiscoveryResponse{
				VersionInfo: "2",
				TypeUrl:     resourcev3.ClusterType,
				Resources: []*any.Any{
					clusterAny,
				},
			}
			upstreamResponseChannelCDS <- &resp
			gotResponse = <-cdsRespChannel.GetChannel().V3
			gotDiscoveryResponse, err = gotResponse.GetDiscoveryResponse()
			assert.NoError(t, err)
			assert.Equal(t, &resp, gotDiscoveryResponse)

			req, err := http.NewRequest("GET", url, nil)
			assert.NoError(t, err)

			rr := httptest.NewRecorder()
			handler := cacheDumpHandler(&orchestrator)

			handler.ServeHTTP(rr, req)
			assert.Equal(t, http.StatusOK, rr.Code)
			assert.Equal(t, "", rr.Body.String())

			cancelLDSWatch()
			cancelCDSWatch()
		})
	}
}

// V3 Cache Dump Handler tests
func testAdminServerCacheDumpHandlerV3(t *testing.T, isVerbose bool, urls []string) {
	for _, url := range urls {
		t.Run(url, func(t *testing.T) {
			ctx := context.Background()
			mapper := mapper.NewMock(t)
			upstreamResponseChannelLDS := make(chan *discoveryv3.DiscoveryResponse)
			upstreamResponseChannelCDS := make(chan *discoveryv3.DiscoveryResponse)
			mockScope := tally.NewTestScope("mock_orchestrator", make(map[string]string))
			client := upstream.NewMockV3(
				ctx,
				upstream.CallOptions{
					SendTimeout:   time.Second,
					StreamTimeout: 0 * time.Second,
				},
				nil,
				upstreamResponseChannelLDS,
				nil,
				nil,
				upstreamResponseChannelCDS,
				func(m interface{}) error { return nil },
				stats.NewMockScope("mock"),
			)
			orchestrator := orchestrator.NewMock(t, mapper, client, mockScope)
			assert.NotNil(t, orchestrator)

			req1Node := corev3.Node{
				Id:      testNode1,
				Cluster: testCluster,
			}
			gcpReq1 := gcpv3.Request{
				TypeUrl: resourcev3.ListenerType,
				Node:    &req1Node,
			}
			ldsRespChannel, cancelLDSWatch := orchestrator.CreateWatch(transport.NewRequestV3(&gcpReq1))
			assert.NotNil(t, ldsRespChannel)

			req2Node := corev3.Node{
				Id:      testNode2,
				Cluster: testCluster,
			}
			gcpReq2 := gcpv3.Request{
				TypeUrl: resourcev3.ClusterType,
				Node:    &req2Node,
			}
			cdsRespChannel, cancelCDSWatch := orchestrator.CreateWatch(transport.NewRequestV3(&gcpReq2))
			assert.NotNil(t, cdsRespChannel)

			listener := &listenerv3.Listener{
				Name: testLDSResource,
			}
			listenerAny, err := any.New(listener)
			assert.NoError(t, err)
			resp := discoveryv3.DiscoveryResponse{
				VersionInfo: "1",
				TypeUrl:     resourcev3.ListenerType,
				Resources: []*any.Any{
					listenerAny,
				},
			}
			upstreamResponseChannelLDS <- &resp
			gotResponse := <-ldsRespChannel.GetChannel().V3
			gotDiscoveryResponse, err := gotResponse.GetDiscoveryResponse()
			assert.NoError(t, err)
			assert.Equal(t, &resp, gotDiscoveryResponse)

			cluster := &clusterv3.Cluster{
				Name: testCDSResource,
			}
			clusterAny, err := any.New(cluster)
			assert.NoError(t, err)
			resp = discoveryv3.DiscoveryResponse{
				VersionInfo: "2",
				TypeUrl:     resourcev3.ClusterType,
				Resources: []*any.Any{
					clusterAny,
				},
			}
			upstreamResponseChannelCDS <- &resp
			gotResponse = <-cdsRespChannel.GetChannel().V3
			gotDiscoveryResponse, err = gotResponse.GetDiscoveryResponse()
			assert.NoError(t, err)
			assert.Equal(t, &resp, gotDiscoveryResponse)

			req, err := http.NewRequest("GET", url, nil)
			assert.NoError(t, err)

			rr := httptest.NewRecorder()
			handler := cacheDumpHandler(&orchestrator)

			handler.ServeHTTP(rr, req)
			assert.Equal(t, http.StatusOK, rr.Code)
			verifyCacheOutput(t, rr, isVerbose, "testdata/entire_cachev3_cds.json", "testdata/entire_cachev3_lds.json")

			cancelLDSWatch()
			cancelCDSWatch()
		})
	}
}

func TestAdminServer_CacheDumpHandler_EntireCacheV3(t *testing.T) {
	testAdminServerCacheDumpHandlerV3(t, false, []string{cacheURL, cacheURL + "/", cacheURL + "/*"})
}

func TestAdminServer_CacheDumpHandler_WildcardSuffixV3(t *testing.T) {
	testAdminServerCacheDumpHandlerV3(t, false, []string{cacheURL + "/t*", cacheURL + "/tes*", cacheURL + "/test*"})
}

func TestAdminServer_CacheDumpHandler_VerboseCache(t *testing.T) {
	testAdminServerCacheDumpHelper(t, true, []string{cacheURL + "/test*?verbose=true"})
}

func TestAdminServer_CacheDumpHandler_SuccinctCache(t *testing.T) {
	testAdminServerCacheDumpHelper(t, false, []string{cacheURL + "/*?verbose=false"})
}

// Clear Cache Handler tests
func TestAdminServer_ClearCacheHandler(t *testing.T) {
	ctx := context.Background()
	mapper := mapper.NewMock(t)
	upstreamResponseChannel := make(chan *discoveryv3.DiscoveryResponse)
	mockScope := tally.NewTestScope("mock_orchestrator", make(map[string]string))
	client := upstream.NewMockV3(
		ctx,
		upstream.CallOptions{
			SendTimeout:   time.Second,
			StreamTimeout: 0 * time.Second,
		},
		nil,
		upstreamResponseChannel,
		nil,
		nil,
		nil,
		func(m interface{}) error { return nil },
		stats.NewMockScope("mock"),
	)
	orchestrator := orchestrator.NewMock(t, mapper, client, mockScope)
	assert.NotNil(t, orchestrator)

	reqNode := corev3.Node{
		Id:      testNode1,
		Cluster: testCluster,
	}
	gcpReq := gcpv3.Request{
		TypeUrl: resourcev3.ListenerType,
		Node:    &reqNode,
	}
	ldsRespChannel, cancelWatch := orchestrator.CreateWatch(transport.NewRequestV3(&gcpReq))
	assert.NotNil(t, ldsRespChannel)

	listener := &listenerv3.Listener{
		Name: testLDSResource,
	}
	listenerAny, err := any.New(listener)
	assert.NoError(t, err)
	resp := discoveryv3.DiscoveryResponse{
		VersionInfo: "1",
		TypeUrl:     resourcev3.ListenerType,
		Resources: []*any.Any{
			listenerAny,
		},
	}
	upstreamResponseChannel <- &resp
	gotResponse := <-ldsRespChannel.GetChannel().V3
	gotDiscoveryResponse, err := gotResponse.GetDiscoveryResponse()
	assert.NoError(t, err)
	assert.Equal(t, &resp, gotDiscoveryResponse)

	// Assert cache has one entry before clearing
	cacheKeys, err := orchestrator.GetDownstreamAggregatedKeys()
	assert.NoError(t, err)
	assert.Equal(t, len(cacheKeys), 1)

	req, err := http.NewRequest("POST", clearURL+"/test_lds", nil)
	assert.NoError(t, err)

	rr := httptest.NewRecorder()
	handler := clearCacheHandler(&orchestrator)

	handler.ServeHTTP(rr, req)
	assert.Equal(t, http.StatusOK, rr.Code)

	// Assert cache has zero entries after clearing
	cacheKeys, err = orchestrator.GetDownstreamAggregatedKeys()
	assert.NoError(t, err)
	assert.Equal(t, len(cacheKeys), 0)

	cancelWatch()
}

func TestAdminServer_ClearCacheHandler_NotFound(t *testing.T) {
	ctx := context.Background()
	mapper := mapper.NewMock(t)
	upstreamResponseChannel := make(chan *discoveryv3.DiscoveryResponse)
	mockScope := tally.NewTestScope("mock_orchestrator", make(map[string]string))
	client := upstream.NewMockV3(
		ctx,
		upstream.CallOptions{
			SendTimeout:   time.Second,
			StreamTimeout: 0 * time.Second,
		},
		nil,
		nil,
		nil,
		nil,
		upstreamResponseChannel,
		func(m interface{}) error { return nil },
		stats.NewMockScope("mock"),
	)
	orchestrator := orchestrator.NewMock(t, mapper, client, mockScope)
	assert.NotNil(t, orchestrator)

	req, err := http.NewRequest("POST", clearURL+"/cds", nil)
	assert.NoError(t, err)

	rr := httptest.NewRecorder()
	handler := clearCacheHandler(&orchestrator)

	handler.ServeHTTP(rr, req)
	assert.Equal(t, http.StatusOK, rr.Code)
	assert.Equal(t,
		"{\n  \"Message\": \"unable to delete entry for nonexistent key: cds\"\n}",
		rr.Body.String())
}

func testAdminServerClearCacheHelper(t *testing.T, urls []string, expectedCacheCount int) {
	for _, url := range urls {
		t.Run(url, func(t *testing.T) {
			ctx := context.Background()
			mapper := mapper.NewMock(t)
			upstreamResponseChannelLDS := make(chan *discoveryv3.DiscoveryResponse)
			upstreamResponseChannelCDS := make(chan *discoveryv3.DiscoveryResponse)
			mockScope := tally.NewTestScope("mock_orchestrator", make(map[string]string))
			client := upstream.NewMockV3(
				ctx,
				upstream.CallOptions{
					SendTimeout:   time.Second,
					StreamTimeout: 0 * time.Second,
				},
				nil,
				upstreamResponseChannelLDS,
				nil,
				nil,
				upstreamResponseChannelCDS,
				func(m interface{}) error { return nil },
				stats.NewMockScope("mock"),
			)
			orchestrator := orchestrator.NewMock(t, mapper, client, mockScope)
			assert.NotNil(t, orchestrator)

			req1Node := corev3.Node{
				Id:      testNode1,
				Cluster: testCluster,
			}
			gcpReq1 := gcpv3.Request{
				TypeUrl: resourcev3.ListenerType,
				Node:    &req1Node,
			}
			ldsRespChannel, cancelLDSWatch := orchestrator.CreateWatch(transport.NewRequestV3(&gcpReq1))
			assert.NotNil(t, ldsRespChannel)

			req2Node := corev3.Node{
				Id:      testNode2,
				Cluster: testCluster,
			}
			gcpReq2 := gcpv3.Request{
				TypeUrl: resourcev3.ClusterType,
				Node:    &req2Node,
			}
			cdsRespChannel, cancelCDSWatch := orchestrator.CreateWatch(transport.NewRequestV3(&gcpReq2))
			assert.NotNil(t, cdsRespChannel)

			listener := &listenerv3.Listener{
				Name: testLDSResource,
			}
			listenerAny, err := any.New(listener)
			assert.NoError(t, err)
			resp := discoveryv3.DiscoveryResponse{
				VersionInfo: "1",
				TypeUrl:     resourcev3.ListenerType,
				Resources: []*any.Any{
					listenerAny,
				},
			}
			upstreamResponseChannelLDS <- &resp
			gotResponse := <-ldsRespChannel.GetChannel().V3
			gotDiscoveryResponse, err := gotResponse.GetDiscoveryResponse()
			assert.NoError(t, err)
			assert.Equal(t, &resp, gotDiscoveryResponse)

			cluster := &clusterv3.Cluster{
				Name: testCDSResource,
			}
			clusterAny, err := any.New(cluster)
			assert.NoError(t, err)
			resp = discoveryv3.DiscoveryResponse{
				VersionInfo: "2",
				TypeUrl:     resourcev3.ClusterType,
				Resources: []*any.Any{
					clusterAny,
				},
			}
			upstreamResponseChannelCDS <- &resp
			gotResponse = <-cdsRespChannel.GetChannel().V3
			gotDiscoveryResponse, err = gotResponse.GetDiscoveryResponse()
			assert.NoError(t, err)
			assert.Equal(t, &resp, gotDiscoveryResponse)

			// Assert cache has two entries before clearing
			cacheKeys, err := orchestrator.GetDownstreamAggregatedKeys()
			assert.NoError(t, err)
			assert.Equal(t, len(cacheKeys), 2)

			req, err := http.NewRequest("POST", url, nil)
			assert.NoError(t, err)

			rr := httptest.NewRecorder()
			handler := clearCacheHandler(&orchestrator)

			handler.ServeHTTP(rr, req)
			assert.Equal(t, http.StatusOK, rr.Code)

			// Assert cache has expectedCacheCount entries after clearing
			cacheKeys, err = orchestrator.GetDownstreamAggregatedKeys()
			assert.NoError(t, err)
			assert.Equal(t, len(cacheKeys), expectedCacheCount)

			cancelLDSWatch()
			cancelCDSWatch()
		})
	}
}

func TestAdminServer_ClearCacheHandler_EntireCache(t *testing.T) {
	testAdminServerClearCacheHelper(t, []string{clearURL, clearURL + "/", clearURL + "/*"}, 0)
}

func TestAdminServer_ClearCacheHandler_WildcardSuffix(t *testing.T) {
	testAdminServerClearCacheHelper(t, []string{clearURL + "/t*", clearURL + "/tes*", clearURL + "/test*"}, 0)
}

func TestAdminServer_ClearCacheHandler_WildcardSuffix_NotFound(t *testing.T) {
	testAdminServerClearCacheHelper(t, []string{clearURL + "/b*", clearURL + "/tesa*", clearURL + "/t*est*"}, 2)
}

// V3 Clear Cache Handler tests
func testAdminServerClearCacheHelperV3(t *testing.T, urls []string) {
	for _, url := range urls {
		t.Run(url, func(t *testing.T) {
			ctx := context.Background()
			mapper := mapper.NewMock(t)
			upstreamResponseChannelLDS := make(chan *discoveryv3.DiscoveryResponse)
			upstreamResponseChannelCDS := make(chan *discoveryv3.DiscoveryResponse)
			mockScope := tally.NewTestScope("mock_orchestrator", make(map[string]string))
			client := upstream.NewMockV3(
				ctx,
				upstream.CallOptions{
					SendTimeout:   time.Second,
					StreamTimeout: 0 * time.Second,
				},
				nil,
				upstreamResponseChannelLDS,
				nil,
				nil,
				upstreamResponseChannelCDS,
				func(m interface{}) error { return nil },
				stats.NewMockScope("mock"),
			)
			orchestrator := orchestrator.NewMock(t, mapper, client, mockScope)
			assert.NotNil(t, orchestrator)

			req1Node := corev3.Node{
				Id:      testNode1,
				Cluster: testCluster,
			}
			gcpReq1 := gcpv3.Request{
				TypeUrl: resourcev3.ListenerType,
				Node:    &req1Node,
			}
			ldsRespChannel, cancelLDSWatch := orchestrator.CreateWatch(transport.NewRequestV3(&gcpReq1))
			assert.NotNil(t, ldsRespChannel)

			req2Node := corev3.Node{
				Id:      testNode2,
				Cluster: testCluster,
			}
			gcpReq2 := gcpv3.Request{
				TypeUrl: resourcev3.ClusterType,
				Node:    &req2Node,
			}
			cdsRespChannel, cancelCDSWatch := orchestrator.CreateWatch(transport.NewRequestV3(&gcpReq2))
			assert.NotNil(t, cdsRespChannel)

			listener := &listenerv3.Listener{
				Name: testLDSResource,
			}
			listenerAny, err := any.New(listener)
			assert.NoError(t, err)
			resp := discoveryv3.DiscoveryResponse{
				VersionInfo: "1",
				TypeUrl:     resourcev3.ListenerType,
				Resources: []*any.Any{
					listenerAny,
				},
			}
			upstreamResponseChannelLDS <- &resp
			gotResponse := <-ldsRespChannel.GetChannel().V3
			gotDiscoveryResponse, err := gotResponse.GetDiscoveryResponse()
			assert.NoError(t, err)
			assert.Equal(t, &resp, gotDiscoveryResponse)

			cluster := &clusterv3.Cluster{
				Name: testCDSResource,
			}
			clusterAny, err := any.New(cluster)
			assert.NoError(t, err)
			resp = discoveryv3.DiscoveryResponse{
				VersionInfo: "2",
				TypeUrl:     resourcev3.ClusterType,
				Resources: []*any.Any{
					clusterAny,
				},
			}
			upstreamResponseChannelCDS <- &resp
			gotResponse = <-cdsRespChannel.GetChannel().V3
			gotDiscoveryResponse, err = gotResponse.GetDiscoveryResponse()
			assert.NoError(t, err)
			assert.Equal(t, &resp, gotDiscoveryResponse)

			// Assert cache has two entries before clearing
			cacheKeys, err := orchestrator.GetDownstreamAggregatedKeys()
			assert.NoError(t, err)
			assert.Equal(t, len(cacheKeys), 2)

			req, err := http.NewRequest("POST", url, nil)
			assert.NoError(t, err)

			rr := httptest.NewRecorder()
			handler := clearCacheHandler(&orchestrator)

			handler.ServeHTTP(rr, req)
			assert.Equal(t, http.StatusOK, rr.Code)

			// Assert cache has zero entries after clearing
			cacheKeys, err = orchestrator.GetDownstreamAggregatedKeys()
			assert.NoError(t, err)
			assert.Equal(t, len(cacheKeys), 0)
			cancelLDSWatch()
			cancelCDSWatch()
		})
	}
}

func TestAdminServer_ClearCacheHandler_EntireCacheV3(t *testing.T) {
	testAdminServerClearCacheHelperV3(t, []string{clearURL, clearURL + "/", clearURL + "/*"})
}

func TestAdminServer_ClearCacheHandler_WildcardSuffixV3(t *testing.T) {
	testAdminServerClearCacheHelperV3(t, []string{clearURL + "/t*", clearURL + "/tes*", clearURL + "/test*"})
}

func verifyCacheOutput(t *testing.T, rr *httptest.ResponseRecorder, isVerbose bool, cdsFile string, ldsFile string) {
	var actualResponse map[string]interface{}
	err := json.Unmarshal(rr.Body.Bytes(), &actualResponse)
	assert.NoError(t, err)

	filecontentsCds, err := os.ReadFile(cdsFile)
	assert.NoError(t, err)
	var expectedCdsResponse map[string]interface{}
	err = json.Unmarshal(filecontentsCds, &expectedCdsResponse)
	assert.NoError(t, err)

	filecontentsLds, err := os.ReadFile(ldsFile)
	assert.NoError(t, err)
	var expectedLdsResponse map[string]interface{}
	err = json.Unmarshal(filecontentsLds, &expectedLdsResponse)
	assert.NoError(t, err)

	actualCacheResponse := actualResponse["Cache"].([]interface{})
	assert.Equal(t, len(actualCacheResponse), 2)
	var actualLdsResponse map[string]interface{}
	var actualCdsResponse map[string]interface{}

	for _, c := range actualCacheResponse {
		if c.(map[string]interface{})["Key"] == "test_lds" {
			actualLdsResponse = c.(map[string]interface{})
		} else {
			actualCdsResponse = c.(map[string]interface{})
		}
	}

	assert.Equal(t, expectedLdsResponse["Key"], actualLdsResponse["Key"])
	assert.Equal(t, expectedCdsResponse["Key"], actualCdsResponse["Key"])
	assert.Equal(t, expectedLdsResponse["Resp"], actualLdsResponse["Resp"])
	assert.Equal(t, expectedCdsResponse["Resp"], actualCdsResponse["Resp"])
	assert.Equal(t, actualLdsResponse["NumRequests"], float64(1))
	assert.Equal(t, actualCdsResponse["NumRequests"], float64(1))
	if isVerbose {
		assert.Equal(t, len(actualLdsResponse["Requests"].([]interface{})), 1)
		assert.Equal(t, len(actualCdsResponse["Requests"].([]interface{})), 1)
	} else {
		assert.NotContains(t, actualLdsResponse, "Requests")
		assert.NotContains(t, actualCdsResponse, "Requests")
	}
	assert.NotNil(t, actualLdsResponse["ExpirationTime"])
	assert.NotNil(t, actualCdsResponse["ExpirationTime"])
}

func verifyEdsLen(t *testing.T, rr *httptest.ResponseRecorder, len int) {
	eds := &marshallable.EDS{}
	err := json.Unmarshal(rr.Body.Bytes(), eds)
	assert.NoError(t, err)
	assert.Len(t, eds.Endpoints, len)
}

func getResponse(t *testing.T, key string, o *orchestrator.Orchestrator) *httptest.ResponseRecorder {
	req, err := http.NewRequest("GET", cacheURL+"/eds/"+key, nil)
	assert.NoError(t, err)
	rr := httptest.NewRecorder()
	handler := edsDumpHandler(o)

	handler.ServeHTTP(rr, req)
	return rr
}

func getEndpointV3(address string) *endpointv3.LbEndpoint_Endpoint {
	return &endpointv3.LbEndpoint_Endpoint{
		Endpoint: &endpointv3.Endpoint{
			Address: &corev3.Address{
				Address: &corev3.Address_SocketAddress{
					SocketAddress: &corev3.SocketAddress{
						Address: address,
					},
				},
			},
		},
	}
}

func verifyKeyLen(t *testing.T, len int, o *orchestrator.Orchestrator) {
	req, err := http.NewRequest("GET", "/cache/keys", nil)
	assert.NoError(t, err)
	rr := httptest.NewRecorder()
	handler := keyDumpHandler(o)

	handler.ServeHTTP(rr, req)
	assert.Equal(t, http.StatusOK, rr.Code)

	keys := &marshallable.Key{}
	err = json.Unmarshal(rr.Body.Bytes(), keys)
	assert.NoError(t, err)
	assert.Len(t, keys.Names, len)
}
