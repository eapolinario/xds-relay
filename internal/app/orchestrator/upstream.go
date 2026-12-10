// Package orchestrator is responsible for instrumenting inbound xDS client
// requests to the correct aggregated key, forwarding a representative request
// to the upstream origin server, and managing the lifecycle of downstream and
// upstream connections and associates streams. It implements
// go-control-plane's Cache interface in order to receive xDS-based requests,
// send responses, and handle gRPC streams.
//
// This file manages the bookkeeping of upstream responses by tracking the
// aggregated key and its corresponding receiver channel for upstream
// responses. The contents of this file are intended to only be used within the
// orchestrator module and should not be exported.
package orchestrator

import (
	"slices"
	"sync"

	discoveryv3 "github.com/envoyproxy/go-control-plane/envoy/service/discovery/v3"
	"github.com/envoyproxy/xds-relay/internal/app/transport"
	"google.golang.org/protobuf/proto"
)

// upstreamResponseMap is the map of aggregate key to the receive-only upstream
// origin server response channels.
//
// sync.Map is kept for lock-free ownership checks in isCurrent, while mu
// serializes stream creation, subscription expansion, and deletion.
type upstreamResponseMap struct {
	mu *sync.Mutex
	// This is of type *sync.Map[string]upstreamResponseChannel, where the key
	// is the xds-relay aggregated key.
	internal *sync.Map
}

type upstreamResponseChannel struct {
	response      <-chan transport.Response
	done          chan bool
	wildcard      bool
	resourceNames map[string]struct{}
}

func newUpstreamResponseMap() upstreamResponseMap {
	return upstreamResponseMap{
		mu:       &sync.Mutex{},
		internal: &sync.Map{},
	}
}

// isCurrent reports whether done still identifies the upstream stream for the key.
func (u *upstreamResponseMap) isCurrent(aggregatedKey string, done <-chan bool) bool {
	channel, ok := u.internal.Load(aggregatedKey)
	if !ok || channel.(upstreamResponseChannel).done != done {
		return false
	}
	select {
	case <-done:
		return false
	default:
		return true
	}
}

// ensure guarantees an upstream stream is open for aggregatedKey that covers
// req's subscribed resource names. If an existing stream tracks a narrower set
// of names, it is superseded by a new stream requesting the union of names (or
// wildcard when req is a wildcard subscription).
func (u *upstreamResponseMap) ensure(
	aggregatedKey string,
	req transport.Request,
	open func(transport.Request) (<-chan transport.Response, func()),
) (channel upstreamResponseChannel, shutdown func(), opened bool, replaced bool) {
	names := req.GetResourceNames()
	if existing, ok := u.internal.Load(aggregatedKey); ok {
		current := existing.(upstreamResponseChannel)
		if current.covers(names) {
			return current, nil, false, false
		}
	}

	u.mu.Lock()
	defer u.mu.Unlock()

	var previous *upstreamResponseChannel
	upstreamReq := req
	if existing, ok := u.internal.Load(aggregatedKey); ok {
		current := existing.(upstreamResponseChannel)
		if current.covers(names) {
			return current, nil, false, false
		}
		previous = &current
		upstreamReq = expandRequestResources(req, current.resourceNames)
	}

	responseChannel, shutdownFn := open(upstreamReq)
	wildcard, subscribed := subscriptionFromNames(upstreamReq.GetResourceNames())
	next := upstreamResponseChannel{
		response:      responseChannel,
		done:          make(chan bool, 1),
		wildcard:      wildcard,
		resourceNames: subscribed,
	}
	u.internal.Store(aggregatedKey, next)
	if previous != nil {
		close(previous.done)
	}
	return next, shutdownFn, true, previous != nil
}

func (c upstreamResponseChannel) covers(names []string) bool {
	if c.wildcard {
		return true
	}
	if len(names) == 0 {
		return false
	}
	for _, name := range names {
		if _, ok := c.resourceNames[name]; !ok {
			return false
		}
	}
	return true
}

func subscriptionFromNames(names []string) (bool, map[string]struct{}) {
	if len(names) == 0 {
		return true, nil
	}
	set := make(map[string]struct{}, len(names))
	for _, name := range names {
		set[name] = struct{}{}
	}
	return false, set
}

func mergedResourceNames(existing map[string]struct{}, incoming []string) []string {
	if len(incoming) == 0 {
		return nil
	}
	union := make(map[string]struct{}, len(existing)+len(incoming))
	for name := range existing {
		union[name] = struct{}{}
	}
	for _, name := range incoming {
		union[name] = struct{}{}
	}
	merged := make([]string, 0, len(union))
	for name := range union {
		merged = append(merged, name)
	}
	slices.Sort(merged)
	return merged
}

func expandRequestResources(req transport.Request, existing map[string]struct{}) transport.Request {
	merged := mergedResourceNames(existing, req.GetResourceNames())
	raw := req.GetRaw()
	if raw == nil || raw.V3 == nil {
		return req
	}
	cloned := proto.Clone(raw.V3).(*discoveryv3.DiscoveryRequest)
	cloned.ResourceNames = merged
	cloned.VersionInfo = ""
	cloned.ResponseNonce = ""
	cloned.ErrorDetail = nil
	return transport.NewRequestV3(cloned)
}

// delete signifies closure of the upstream stream and removes the map entry
// for the specified aggregated key.
func (u *upstreamResponseMap) delete(aggregatedKey string) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if channel, ok := u.internal.LoadAndDelete(aggregatedKey); ok {
		close(channel.(upstreamResponseChannel).done)
	}
}

// deleteAll signifies closure of all upstream streams and removes the map
// entries. This is called during server shutdown.
func (u *upstreamResponseMap) deleteAll() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.internal.Range(func(aggregatedKey, _ interface{}) bool {
		if channel, ok := u.internal.LoadAndDelete(aggregatedKey); ok {
			close(channel.(upstreamResponseChannel).done)
		}
		return true
	})
}
