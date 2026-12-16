// Copyright 2026 chenjpu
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
	"math"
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
	// pool plus one method subscription and one cancellation subscription per
	// service on a Service. Enabling micro discovery adds the single $SRV.>
	// subscription. It is not the process-wide connection count.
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
	// PublishFailures counts failed server-side terminal publish attempts after
	// their single ErrMaxPayload retry: control frames (headers, end) on a frame
	// stream and the single status response on a single-message unary call. It
	// counts attempts, not distinct frames: a call can report more than one when
	// headers and end both fail, and the same end frame counts twice when an
	// abort, deadline, or idle-timeout publish fails and finalize's retry fails
	// too. A frame stream reports at most 3 (headers once, end at most twice); a
	// single-message unary call reports at most 1. It is zero in StreamStarted
	// and on client callbacks, and is reported in StreamEnded.
	PublishFailures int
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
	// UnaryStage reports how far a client single-message unary call got before
	// it released. It is zero in StreamStarted, on server-side callbacks, and
	// for frame-based streams. The stages are local observations: a sent
	// request may still be lost before the server sees it.
	UnaryStage UnaryStage
}

// UnaryStage names the furthest point a client single-message unary call
// reached. It is a diagnostic for calls that end without a clear answer, such
// as a timeout before or after the request was handed to the connection.
type UnaryStage uint8

const (
	// UnaryStageNone is the zero value: the callback does not describe a
	// client single-message unary call.
	UnaryStageNone UnaryStage = iota
	// UnaryStageCreated means the call was created, but its request never
	// entered the local connection's send buffer.
	UnaryStageCreated
	// UnaryStageSent means the local connection accepted the request into its
	// send buffer. The server may or may not have received it; the client
	// cannot tell. There is deliberately no "published" stage.
	UnaryStageSent
	// UnaryStageResponded means a response message reached the client. It may
	// carry a server error; the terminal code reports the outcome.
	UnaryStageResponded
)

// String returns the stage name used in logs and tests.
func (s UnaryStage) String() string {
	switch s {
	case UnaryStageNone:
		return "none"
	case UnaryStageCreated:
		return "created"
	case UnaryStageSent:
		return "sent"
	case UnaryStageResponded:
		return "responded"
	default:
		return "unknown"
	}
}

// Metrics observes stream lifecycle counters. Every field is optional: a nil
// callback is skipped, and the zero value disables metrics.
//
// Callbacks are invoked from stream goroutines, possibly concurrently, but
// never while the transport holds a stream lock. They must be fast and must not
// block: a callback runs before the operation that reported it returns, so
// blocking it stalls that operation. On a server, the stream-opened callbacks
// (StreamStarted) run on the NATS subscription callback that dispatches the
// open frame, before the stream goroutine starts, so blocking them also delays
// every later open on the same subscription. Calling Close or Send on the
// reporting stream is safe; calling a method that waits for the same stream to
// make progress (Receive, for example) deadlocks the caller. For the same
// reason, do not call Transport.Close or a Shutdown without a deadline from a
// callback: they wait for the stream that is running the callback, so the wait
// cannot end. An active-stream gauge can be derived by pairing StreamStarted
// with StreamEnded.
//
// A panic in a callback is recovered, logged as "connectnats: panic in
// callback" with the callback name and stack, and counted; the stream or
// operation that reported it continues. The single exception is StreamStarted
// on a client constructor, which runs on the caller's goroutine: after the
// half-built call is cleaned up, the panic reaches the caller so it learns its
// callback is broken.
type Metrics struct {
	// StreamStarted runs once a stream is accepted by a service or created by
	// a transport. Every StreamStarted is followed by exactly one StreamEnded.
	// On the client it runs on the constructing goroutine before the call is
	// returned; if it panics there, the transport still releases the new call's
	// route and concurrency slot and reports StreamEnded before re-raising, so
	// Close does not wait on a call the caller never received.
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

// wantsStreamStarted reports whether the StreamStarted callback is set. Callers
// on the dispatch path use it to skip building a StreamMetrics snapshot, which
// reads SubscriptionCount under the service lock, when nobody would receive it.
func (o *options) wantsStreamStarted() bool {
	return o != nil && o.metrics.StreamStarted != nil
}

// wantsStreamEnded is wantsStreamStarted for StreamEnded. The release path also
// computes the outcome and the reconnect verdict, so skipping the snapshot also
// skips those.
func (o *options) wantsStreamEnded() bool {
	return o != nil && o.metrics.StreamEnded != nil
}

// streamStarted reports an accepted stream, if the callback is set. A panic is
// contained (logged and counted) like every other Metrics callback.
func (o *options) streamStarted(info StreamMetrics) {
	if o != nil && o.metrics.StreamStarted != nil {
		defer o.recoverCallback("metrics.StreamStarted")
		o.metrics.StreamStarted(info)
	}
}

// streamStartedFromConstructor is streamStarted for the client constructors.
// They run on the caller's goroutine and invoke StreamStarted before returning
// the call, so the documented contract is that a panic cleans the half-built
// call up and then reaches the caller: a caller that never received a live call
// has no other way to learn its callback is broken. Every other invocation site
// uses the contained streamStarted.
func (o *options) streamStartedFromConstructor(info StreamMetrics) {
	if o != nil && o.metrics.StreamStarted != nil {
		o.metrics.StreamStarted(info)
	}
}

// streamReady reports a completed handshake, if the callback is set.
func (o *options) streamReady(info StreamMetrics, latency time.Duration) {
	if o != nil && o.metrics.StreamReady != nil {
		defer o.recoverCallback("metrics.StreamReady")
		o.metrics.StreamReady(info, latency)
	}
}

// streamEnded reports a released stream and its terminal error.
func (o *options) streamEnded(info StreamMetrics, err *connect.Error) {
	if o != nil && o.metrics.StreamEnded != nil {
		defer o.recoverCallback("metrics.StreamEnded")
		o.metrics.StreamEnded(info, err)
	}
}

// creditBlocked reports one Send that had to wait for the peer's window.
func (o *options) creditBlocked(info StreamMetrics) {
	if o != nil && o.metrics.CreditBlocked != nil {
		defer o.recoverCallback("metrics.CreditBlocked")
		o.metrics.CreditBlocked(info)
	}
}

// endSnapshot is what a released stream adds to StreamEnded beyond the base
// fields. A stream reads it under its own lock, then applies it after the
// unlock: the termination paths drop the queue before the callback runs, so
// they snapshot the queue first, and the snapshot is the only per-side part.
type endSnapshot struct {
	pendingMessages int
	pendingBytes    int
	sendWait        time.Duration
	dropped         int64
	openLatency     time.Duration
	protocolErrors  int
	startedAt       time.Time
}

// apply fills the timing and buffered-message fields of info.
func (e endSnapshot) apply(info StreamMetrics) StreamMetrics {
	info.PendingMessages = e.pendingMessages
	info.PendingBytes = e.pendingBytes
	info.Duration = time.Since(e.startedAt)
	info.OpenLatency = e.openLatency
	info.SendWait = e.sendWait
	info.DroppedMessages = saturateInt(e.dropped)
	info.ProtocolErrors = e.protocolErrors
	return info
}

// saturateInt narrows an int64 counter to int without wrapping. The public
// fields stay int, but on a 32-bit platform a counter past MaxInt32 would
// otherwise turn negative and read as "no drops" or "no errors" on a dashboard.
// The clamp is unreachable on 64-bit platforms.
func saturateInt(value int64) int {
	if value > math.MaxInt {
		return math.MaxInt
	}
	if value < math.MinInt {
		return math.MinInt
	}
	return int(value)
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
