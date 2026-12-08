package transport

import (
	gcpv3 "github.com/envoyproxy/go-control-plane/pkg/cache/v3"
)

// ChannelVersion wraps a v3 response channel.
type ChannelVersion struct {
	V3 chan gcpv3.Response
}

// Watch represents a watch to a downstream sidecar.
type Watch interface {
	// Close is idempotent with Send.
	// When Close and Send are called from separate goroutines they are guaranteed to not panic
	// Close waits until all Send operations drain.
	Close()
	GetChannel() *ChannelVersion
	// Send is a mutex protected function to send responses to the downstream sidecars.
	// It provides guarantee to never panic when called in tandem with Close from separate
	// goroutines. This also guarantees that stale responses are dropped in the event that a
	// newer response arrives.
	Send(Response) error
}
