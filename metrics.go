// Copyright 2026 The Connect Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package connectnats

import "connectrpc.com/connect/v2"

// StreamMetrics identifies one stream in [Metrics] callbacks. It is an
// immutable snapshot taken by the transport.
type StreamMetrics struct {
	// StreamID is the Connect-Stream token.
	StreamID string
	// Procedure is the RPC procedure.
	Procedure string
	// StreamType is the declared stream type of the call.
	StreamType connect.StreamType
	// Server reports which side ran the callback: true for a mounted service,
	// false for a Transport.
	Server bool
	// PendingMessages and PendingBytes report what was still buffered and never
	// consumed by the application when the stream ended. They are zero in
	// StreamStarted, and zero in StreamEnded when the application drained the
	// queue. PendingBytes counts payload as it arrived on the wire: compressed
	// when the message was compressed, and without frame headers.
	PendingMessages int
	PendingBytes    int
}

// Metrics observes stream lifecycle counters. Every field is optional: a nil
// callback is skipped, and the zero value disables metrics.
//
// Callbacks are invoked from stream goroutines, possibly concurrently, but
// never while the transport holds a stream lock. They must be fast and must not
// block: a callback runs before the operation that reported it returns, so
// blocking it stalls that operation. Calling Close or Send on the reporting
// stream is safe; calling a method that waits for the same stream to make
// progress (Receive, for example) deadlocks the caller. An active-stream gauge
// can be derived by pairing StreamStarted with StreamEnded.
type Metrics struct {
	// StreamStarted runs once a stream is accepted by a service or created by
	// a transport. Every StreamStarted is followed by exactly one StreamEnded.
	StreamStarted func(StreamMetrics)
	// StreamEnded runs once when the stream releases its resources. The error
	// is nil for a clean completion and the terminal error otherwise; use
	// connect.CodeOf to bucket failures.
	StreamEnded func(StreamMetrics, *connect.Error)
	// CreditBlocked runs each time Send has to wait because the peer's receive
	// window is full. A Send that only waits for the handshake does not count.
	CreditBlocked func(StreamMetrics)
}

// streamStarted reports an accepted stream, if the callback is set.
func (o *options) streamStarted(info StreamMetrics) {
	if o != nil && o.metrics.StreamStarted != nil {
		o.metrics.StreamStarted(info)
	}
}

// streamEnded reports a released stream and its terminal error.
func (o *options) streamEnded(info StreamMetrics, err *connect.Error) {
	if o != nil && o.metrics.StreamEnded != nil {
		o.metrics.StreamEnded(info, err)
	}
}

// creditBlocked reports one Send that had to wait for the peer's window.
func (o *options) creditBlocked(info StreamMetrics) {
	if o != nil && o.metrics.CreditBlocked != nil {
		o.metrics.CreditBlocked(info)
	}
}
