package upstream

import (
	"context"
	"fmt"
	"strconv"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	resourcev3 "github.com/envoyproxy/go-control-plane/pkg/resource/v3"
	"github.com/envoyproxy/xds-relay/internal/app/transport"
	"github.com/envoyproxy/xds-relay/internal/pkg/log"
	"github.com/envoyproxy/xds-relay/internal/pkg/stats"
	"github.com/stretchr/testify/assert"
	"github.com/uber-go/tally/v4"
	"go.uber.org/goleak"
	"google.golang.org/genproto/googleapis/rpc/status"
)

func TestMain(m *testing.M) {
	defer goleak.VerifyTestMain(m)
}

func TestOpenStreamShouldReturnErrorForInvalidTypeUrlV3(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := createMockClientV3(ctx)

	respCh, done := client.OpenStream(transport.NewRequestV3(&discoveryv3.DiscoveryRequest{}), "aggregated_key")
	defer done()
	_, ok := <-respCh
	assert.False(t, ok)
}

func TestOpenStreamShouldRetryOnStreamCreationFailureV3(t *testing.T) {
	scope := stats.NewMockScope("mock")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := createMockClientWithErrorV3(ctx, scope)

	typeURLs := map[string][]string{
		resourcev3.ListenerType: {"mock.lds.stream_failure+key=aggregated_key", "mock.lds.stream_opened+key=aggregated_key"},
		resourcev3.ClusterType:  {"mock.cds.stream_failure+key=aggregated_key", "mock.cds.stream_opened+key=aggregated_key"},
		resourcev3.RouteType:    {"mock.rds.stream_failure+key=aggregated_key", "mock.rds.stream_opened+key=aggregated_key"},
		resourcev3.EndpointType: {"mock.eds.stream_failure+key=aggregated_key", "mock.eds.stream_opened+key=aggregated_key"},
	}
	for url, stats := range typeURLs {
		t.Run(url, func(t *testing.T) {
			respCh, done := client.OpenStream(
				transport.NewRequestV3(&discoveryv3.DiscoveryRequest{
					TypeUrl: url,
					Node:    &corev3.Node{},
				}), "aggregated_key")
			assert.NotNil(t, respCh)
			for {
				if v, ok := scope.Snapshot().Counters()[stats[0]]; ok && v.Value() == 1 {
					break
				}
			}
			for {
				if v, ok := scope.Snapshot().Counters()[stats[1]]; ok && v.Value() != 0 {
					break
				}
			}
			done()
			blockUntilClean(respCh, func() {})
		})
	}
}

func TestOpenStreamShouldReturnNonEmptyResponseChannelV3(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	client := createMockClientV3(ctx)

	respCh, done := client.OpenStream(
		transport.NewRequestV3(&discoveryv3.DiscoveryRequest{
			TypeUrl: resourcev3.ListenerType,
			Node:    &corev3.Node{},
		}), "aggregated_key")
	assert.NotNil(t, respCh)

	done()
	cancel()
	blockUntilClean(respCh, func() {})
}

func TestOpenStreamShouldSendTheFirstRequestToOriginServerV3(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	responseChan := make(chan *discoveryv3.DiscoveryResponse)
	messages := make(chan *discoveryv3.DiscoveryRequest, 1)
	client := NewMockV3(
		ctx,
		CallOptions{
			SendTimeout:   time.Nanosecond,
			StreamTimeout: 0 * time.Second,
		},
		nil,
		responseChan,
		responseChan,
		responseChan,
		responseChan,
		func(m interface{}) error {
			select {
			case messages <- m.(*discoveryv3.DiscoveryRequest):
			default:
			}
			return nil
		},
		stats.NewMockScope("mock"),
	)

	node := &corev3.Node{}
	resp, done := client.OpenStream(
		transport.NewRequestV3(&discoveryv3.DiscoveryRequest{
			TypeUrl: resourcev3.ListenerType,
			Node:    node,
		}), "aggregated_key")
	message := <-messages
	assert.NotNil(t, message)
	assert.Equal(t, message.GetNode(), node)
	assert.Equal(t, message.GetTypeUrl(), resourcev3.ListenerType)

	done()
	cancel()
	blockUntilClean(resp, func() {})
}

func TestOpenStreamShouldClearNackFromRequestInTheFirstRequestToOriginServerV3(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	responseChan := make(chan *discoveryv3.DiscoveryResponse)
	messages := make(chan *discoveryv3.DiscoveryRequest, 1)
	client := NewMockV3(
		ctx,
		CallOptions{
			SendTimeout:   time.Nanosecond,
			StreamTimeout: 0 * time.Second,
		},
		nil,
		responseChan,
		responseChan,
		responseChan,
		responseChan,
		func(m interface{}) error {
			select {
			case messages <- m.(*discoveryv3.DiscoveryRequest):
			default:
			}
			return nil
		},
		stats.NewMockScope("mock"),
	)

	node := &corev3.Node{}
	resp, done := client.OpenStream(
		transport.NewRequestV3(&discoveryv3.DiscoveryRequest{
			TypeUrl:     resourcev3.ListenerType,
			Node:        node,
			ErrorDetail: &status.Status{Message: "message", Code: 1},
		}), "aggregated_key")
	message := <-messages
	assert.NotNil(t, message)
	assert.Equal(t, message.GetNode(), node)
	assert.Equal(t, message.GetTypeUrl(), resourcev3.ListenerType)
	assert.Nil(t, message.GetErrorDetail())

	done()
	cancel()
	blockUntilClean(resp, func() {})
}

func TestStreamShouldRetryWhenTimeoutMetV3(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	responseChan := make(chan *discoveryv3.DiscoveryResponse)
	scope := stats.NewMockScope("mock")
	client := createMockClientWithResponseV3(ctx, time.Second, 1*time.Second, responseChan, func(m interface{}) error {
		return nil
	}, scope)
	_, done := client.OpenStream(
		transport.NewRequestV3(&discoveryv3.DiscoveryRequest{
			TypeUrl: resourcev3.ListenerType,
			Node:    &corev3.Node{},
		}), "aggregated_key")

	defer done()
	for start := time.Now(); ; {
		var val int64 = 0
		if scope.Snapshot().Counters() != nil &&
			scope.Snapshot().Counters()["mock.lds.stream_retry+key=aggregated_key"] != nil {
			val = scope.Snapshot().Counters()["mock.lds.stream_retry+key=aggregated_key"].Value()
		}
		if val > 0 {
			break
		}
		if time.Since(start) >= time.Second*5 {
			t.Fail()
			break
		}
	}
	cancel()
}

func TestOpenStreamShouldRetryIfSendFailsV3(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	responseChan := make(chan *discoveryv3.DiscoveryResponse)
	sendError := fmt.Errorf("")
	var sent atomic.Bool
	response := &discoveryv3.DiscoveryResponse{}
	scope := stats.NewMockScope("mock")
	client := createMockClientWithResponseV3(ctx, time.Second, 0*time.Second, responseChan, func(m interface{}) error {
		if sent.CompareAndSwap(false, true) {
			return sendError
		}
		select {
		case <-ctx.Done():
		case responseChan <- response:
		}
		return nil
	}, scope)

	resp, done := client.OpenStream(
		transport.NewRequestV3(&discoveryv3.DiscoveryRequest{
			TypeUrl: resourcev3.ListenerType,
			Node:    &corev3.Node{},
		}), "aggregated_key")
	_, more := <-resp
	assert.True(t, more)
	assert.Equal(t, int64(1), scope.Snapshot().Counters()["mock.lds.stream_retry+key=aggregated_key"].Value())

	done()
	cancel()
	blockUntilClean(resp, func() {})
}

func TestOpenStreamShouldSendTheResponseOnTheChannelV3(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	responseChan := make(chan *discoveryv3.DiscoveryResponse)
	response := &discoveryv3.DiscoveryResponse{}
	client := createMockClientWithResponseV3(ctx, time.Second, 0*time.Second, responseChan, func(m interface{}) error {
		select {
		case <-ctx.Done():
		case responseChan <- response:
		}
		return nil
	}, stats.NewMockScope("mock"))

	resp, done := client.OpenStream(
		transport.NewRequestV3(&discoveryv3.DiscoveryRequest{
			TypeUrl: resourcev3.ListenerType,
			Node:    &corev3.Node{},
		}), "aggregated_key")
	assert.NotNil(t, resp)
	val := <-resp
	assert.Equal(t, val.Get().V3, response)

	done()
	cancel()
	blockUntilClean(resp, func() {})
}

func TestOpenStreamShouldSendTheNextRequestWithUpdatedVersionAndNonceV3(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	responseChan := make(chan *discoveryv3.DiscoveryResponse)
	lastAppliedVersion := ""
	index := 0
	client := createMockClientWithResponseV3(ctx, time.Second, 0*time.Second, responseChan, func(m interface{}) error {
		select {
		case <-ctx.Done():
			return nil
		default:
		}
		message := m.(*discoveryv3.DiscoveryRequest)

		assert.Equal(t, message.GetVersionInfo(), lastAppliedVersion)
		assert.Equal(t, message.GetResponseNonce(), lastAppliedVersion)

		response := &discoveryv3.DiscoveryResponse{
			VersionInfo: strconv.Itoa(index),
			Nonce:       strconv.Itoa(index),
			TypeUrl:     resourcev3.ListenerType,
		}
		lastAppliedVersion = strconv.Itoa(index)
		index++
		select {
		case responseChan <- response:
		case <-ctx.Done():
			return nil
		}
		return nil
	}, stats.NewMockScope("mock"))

	resp, done := client.OpenStream(
		transport.NewRequestV3(&discoveryv3.DiscoveryRequest{
			TypeUrl: resourcev3.ListenerType,
			Node:    &corev3.Node{},
		}), "aggregated_key")
	assert.NotNil(t, resp)
	for i := 0; i < 5; i++ {
		val := <-resp
		assert.Equal(t, val.GetPayloadVersion(), strconv.Itoa(i))
		assert.Equal(t, val.GetNonce(), strconv.Itoa(i))
	}

	done()
	cancel()
	blockUntilClean(resp, func() {})
}

func TestOpenStreamShouldRetryWhenSendMsgBlocksV3(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	responseChan := make(chan *discoveryv3.DiscoveryResponse)
	var first int32 = 0
	response2 := &discoveryv3.DiscoveryResponse{VersionInfo: "2"}
	client := createMockClientWithResponseV3(ctx, time.Nanosecond, 0*time.Second, responseChan, func(m interface{}) error {
		if atomic.CompareAndSwapInt32(&first, 0, 1) {
			<-ctx.Done()
			return nil
		}
		select {
		case <-ctx.Done():
		case responseChan <- response2:
		}
		return nil
	}, stats.NewMockScope("mock"))

	respCh, done := client.OpenStream(transport.NewRequestV3(&discoveryv3.DiscoveryRequest{
		TypeUrl: resourcev3.ListenerType,
		Node:    &corev3.Node{},
	}), "aggregated_key")
	resp, ok := <-respCh
	assert.True(t, ok)
	assert.Equal(t, response2.VersionInfo, resp.Get().V3.VersionInfo)

	done()
	cancel()
	blockUntilClean(respCh, func() {})
}

func TestCallOptions_getStreamTimeout(t *testing.T) {
	type fields struct {
		StreamTimeout       time.Duration
		StreamTimeoutJitter time.Duration
	}
	type want struct {
		minDuration time.Duration
		maxDuration time.Duration
	}
	tests := []struct {
		name   string
		fields fields
		want   want
	}{
		{
			name: "stream timeout with jitter",
			fields: fields{
				StreamTimeout:       5 * time.Second,
				StreamTimeoutJitter: 2 * time.Second,
			},
			want: want{
				minDuration: 5 * time.Second,
				maxDuration: 7 * time.Second,
			},
		},
		{
			name: "stream timeout with no jitter",
			fields: fields{
				StreamTimeout: 5 * time.Second,
			},
			want: want{
				minDuration: 5 * time.Second,
				maxDuration: 5 * time.Second,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			co := CallOptions{
				StreamTimeout:       tt.fields.StreamTimeout,
				StreamTimeoutJitter: tt.fields.StreamTimeoutJitter,
			}
			if got := co.getStreamTimeout(); got > tt.want.maxDuration || got < tt.want.minDuration {
				t.Errorf("CallOptions.getStreamTimeout() = %v, want >= %v and <= %v", got,
					tt.want.minDuration, tt.want.maxDuration)
			}
		})
	}
}

func createMockClientV3(ctx context.Context) Client {
	return NewMockV3(
		ctx,
		CallOptions{
			SendTimeout:   time.Nanosecond,
			StreamTimeout: 0 * time.Second,
		},
		nil,
		make(chan *discoveryv3.DiscoveryResponse),
		make(chan *discoveryv3.DiscoveryResponse),
		make(chan *discoveryv3.DiscoveryResponse),
		make(chan *discoveryv3.DiscoveryResponse),
		func(m interface{}) error { return nil },
		stats.NewMockScope("mock"))
}

func createMockClientWithErrorV3(ctx context.Context, scope tally.Scope) Client {
	return NewMockV3(
		ctx,
		CallOptions{
			SendTimeout:   time.Nanosecond,
			StreamTimeout: 0 * time.Second,
		},
		[]error{fmt.Errorf("error")},
		make(chan *discoveryv3.DiscoveryResponse),
		make(chan *discoveryv3.DiscoveryResponse),
		make(chan *discoveryv3.DiscoveryResponse),
		make(chan *discoveryv3.DiscoveryResponse),
		func(m interface{}) error { return nil },
		scope)
}

func createMockClientWithResponseV3(
	ctx context.Context,
	sendTimeout time.Duration,
	streamTimeout time.Duration,
	r chan *discoveryv3.DiscoveryResponse,
	sendCb func(m interface{}) error,
	scope tally.Scope,
) Client {
	return NewMockV3(ctx, CallOptions{SendTimeout: sendTimeout, StreamTimeout: streamTimeout},
		nil, r, r, r, r, sendCb, scope)
}

func blockUntilClean(resp <-chan transport.Response, tearDown func()) {
	for range resp {
	}

	tearDown()
}

type stubRecvStream struct {
	respCh chan transport.Response
}

func (s *stubRecvStream) SendMsg(string, string, string) error { return nil }
func (s *stubRecvStream) CloseSend() error                     { return nil }
func (s *stubRecvStream) RecvMsg() (transport.Response, error) {
	resp, ok := <-s.respCh
	if !ok {
		return nil, context.Canceled
	}
	return resp, nil
}

func TestRecvExitsWhenContextCanceledWithFullSignalChannel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		stream := &stubRecvStream{respCh: make(chan transport.Response, 1)}
		stream.respCh <- transport.NewResponseV3(&discoveryv3.DiscoveryRequest{}, &discoveryv3.DiscoveryResponse{
			VersionInfo: "2",
			Nonce:       "n2",
		})

		respCh := make(chan transport.Response)
		// Pre-fill signal (matching handleStreamsWithRetry) with no send() goroutine draining it.
		signal := make(chan *version, 1)
		signal <- &version{nonce: "", version: ""}

		done := make(chan struct{})
		go recv(ctx, func() { close(done) }, cancel, log.MockLogger, respCh, stream, signal, "aggregated_key")

		got := <-respCh
		assert.Equal(t, "2", got.GetPayloadVersion())
		synctest.Wait()

		cancel()
		synctest.Wait()

		select {
		case <-done:
		default:
			t.Fatal("recv did not exit after context cancellation with full signal channel")
		}
	})
}

func TestRecvExitsImmediatelyWhenBlockedOnReceiverAndContextCanceled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		stream := &stubRecvStream{respCh: make(chan transport.Response, 1)}
		stream.respCh <- transport.NewResponseV3(&discoveryv3.DiscoveryRequest{}, &discoveryv3.DiscoveryResponse{
			VersionInfo: "1",
		})

		respCh := make(chan transport.Response) // unbuffered, no reader
		signal := make(chan *version, 1)
		done := make(chan struct{})

		start := time.Now()
		go recv(ctx, func() { close(done) }, cancel, log.MockLogger, respCh, stream, signal, "aggregated_key")
		synctest.Wait()

		cancel()
		synctest.Wait()

		select {
		case <-done:
			assert.Zero(t, time.Since(start), "recv should exit immediately on cancellation without waiting 5s")
		default:
			t.Fatal("recv did not exit when blocked on receiver after context cancellation")
		}
	})
}

func TestRecvTimesOutWhenReceiverBlockedWithoutPanicking(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		stream := &stubRecvStream{respCh: make(chan transport.Response, 1)}
		stream.respCh <- transport.NewResponseV3(&discoveryv3.DiscoveryRequest{}, &discoveryv3.DiscoveryResponse{
			VersionInfo: "1",
		})

		respCh := make(chan transport.Response) // unbuffered, no reader
		signal := make(chan *version, 1)
		done := make(chan struct{})

		go recv(ctx, func() { close(done) }, cancel, log.MockLogger, respCh, stream, signal, "aggregated_key")
		time.Sleep(5 * time.Second)
		synctest.Wait()

		select {
		case <-done:
		default:
			t.Fatal("recv did not exit after receiver timeout")
		}
		assert.ErrorIs(t, ctx.Err(), context.Canceled)
	})
}
