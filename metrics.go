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

import (
	"time"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
)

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
	// Subscriptions is the number of NATS subscriptions the reporting side owns
	// when the callback runs: one response pool on a Transport, and one request
	// pool plus one per service on a Service. It is not the process-wide
	// connection count.
	Subscriptions int
	// StartedAt is when the stream was created (client) or accepted (server).
	// It is set in StreamStarted and repeated in StreamEnded.
	StartedAt time.Time
	// Duration is the wall-clock time from StartedAt to StreamEnded. It is zero
	// in StreamStarted.
	Duration time.Duration
	// OpenLatency is the time from StartedAt to the ready handshake: ready
	// received on a client, ready published on a server. It is zero in
	// StreamStarted and zero in StreamEnded when ready never completed.
	OpenLatency time.Duration
	// SendWait is the total time Send spent waiting for the peer's receive
	// window. Waiting for ready is excluded. It is zero in StreamStarted.
	SendWait time.Duration
	// DroppedMessages is the number of frames this stream's bounded queue
	// dropped. Pool-level drops cannot be attributed to a stream and are not
	// included; the terminal error is CodeDataLoss in that case. It is zero in
	// StreamStarted.
	DroppedMessages int
	// ProtocolErrors reports a local frame, header, or state violation that
	// terminated the stream. DataLoss is excluded because it is reported
	// through DroppedMessages and the terminal code; handler errors,
	// cancellation, deadlines, and connection loss are also excluded. It is
	// zero in StreamStarted.
	ProtocolErrors int
	// ReconnectFailure reports that the stream ended with CodeUnavailable while
	// the NATS connection was still reconnecting. It counts failed calls, not
	// reconnect attempts: a call that fails after a reconnect completed is not
	// counted. It is false in StreamStarted.
	ReconnectFailure bool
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
	// StreamReady runs once when the ready handshake completes: the client
	// accepted the server's ready frame, or the server published its own. The
	// latency is the same value StreamEnded later reports as OpenLatency. A
	// stream that ends before ready has no StreamReady callback.
	StreamReady func(StreamMetrics, time.Duration)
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

// streamReady reports a completed handshake, if the callback is set.
func (o *options) streamReady(info StreamMetrics, latency time.Duration) {
	if o != nil && o.metrics.StreamReady != nil {
		o.metrics.StreamReady(info, latency)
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

// isProtocolViolation reports a local frame, header, or state violation. DataLoss
// is excluded: a lost stream is already reported through DroppedMessages and its
// terminal code, and counting it twice would conflate a slow consumer with a
// broken peer.
func isProtocolViolation(err error) bool {
	return isProtocolFailure(err) && connect.CodeOf(err) != connect.CodeDataLoss
}

// reconnectFailure reports a call that ended because the connection was still
// reconnecting: the terminal code must be Unavailable and nats.go must be trying
// to reconnect when the stream releases. A failure after the reconnect finished
// is not counted.
func reconnectFailure(conn *nats.Conn, err *connect.Error) bool {
	if conn == nil || err == nil || connect.CodeOf(err) != connect.CodeUnavailable {
		return false
	}
	return conn.IsReconnecting()
}
