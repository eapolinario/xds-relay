package transport

import (
	"sync"
	"testing"

	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	"github.com/envoyproxy/xds-relay/internal/pkg/log"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type recordingStream struct {
	grpc.ClientStream
	messages chan *discoveryv3.DiscoveryRequest
}

func (s *recordingStream) SendMsg(message interface{}) error {
	s.messages <- message.(*discoveryv3.DiscoveryRequest)
	return nil
}

func TestStreamV3SendsIndependentRequests(t *testing.T) {
	initial := &discoveryv3.DiscoveryRequest{Node: &corev3.Node{}, VersionInfo: "initial"}
	client := &recordingStream{messages: make(chan *discoveryv3.DiscoveryRequest, 2)}
	stream := NewStreamV3(client, NewRequestV3(initial), log.MockLogger)

	var wg sync.WaitGroup
	for _, version := range []string{"one", "two"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := stream.SendMsg(version, version, version); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	close(client.messages)

	versions := make(map[string]bool)
	for message := range client.messages {
		versions[message.VersionInfo] = true
		require.Equal(t, message.VersionInfo, message.ResponseNonce)
		require.Equal(t, message.VersionInfo, message.Node.Metadata.Fields["xdsrelay_node_metadata"].GetStringValue())
	}
	require.Equal(t, map[string]bool{"one": true, "two": true}, versions)
	require.Equal(t, "initial", initial.VersionInfo)
	require.Nil(t, initial.Node.Metadata)
}
