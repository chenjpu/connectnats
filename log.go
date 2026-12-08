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

import "connectrpc.com/connect/v2"

// Log record messages. They are constants so tests and log-based alerts can
// match them without parsing the attributes.
const (
	msgProtocolError   = "connectnats: protocol error"
	msgHandlerPanic    = "connectnats: panic in handler"
	msgCallbackPanic   = "connectnats: panic in callback"
	msgDroppedEnd      = "connectnats: dropping end frame for an invalid reply inbox"
	msgDroppedStatus   = "connectnats: dropping status for an invalid reply inbox"
	msgMicroError      = "connectnats: dropping micro discovery response"
	msgPublishFailure  = "connectnats: failed to publish a control frame"
	msgShutdownResidue = "connectnats: shutdown timed out with calls still running"
	msgMemoryBudget    = "connectnats: default memory budget is large"
)

// logProtocolError records a frame-level protocol violation. The record always
// carries stream, procedure, and subject, plus the connect code and message.
// streamID is empty when the frame was rejected before its headers could be
// trusted.
func (o *options) logProtocolError(streamID, procedure, subject string, err error) {
	if o == nil || o.logger == nil {
		return
	}
	o.logger.Warn(
		msgProtocolError,
		"stream", streamID,
		"procedure", procedure,
		"subject", subject,
		"code", connect.CodeOf(err).String(),
		"error", err.Error(),
	)
}

// logPanic records a recovered handler panic with its stack. The panic value is
// logged locally and never sent to the peer; the peer only sees CodeInternal.
func (o *options) logPanic(streamID, procedure, subject string, recovered any, stack []byte) {
	if o == nil || o.logger == nil {
		return
	}
	o.logger.Error(
		msgHandlerPanic,
		"stream", streamID,
		"procedure", procedure,
		"subject", subject,
		"panic", recovered,
		"stack", string(stack),
	)
}

// logCallbackPanic records a panic recovered from a user-supplied Metrics
// callback. The callback name says which one fired; the panic value and stack
// are logged locally and never sent to a peer.
func (o *options) logCallbackPanic(where string, recovered any, stack []byte) {
	if o == nil || o.logger == nil {
		return
	}
	o.logger.Error(
		msgCallbackPanic,
		"callback", where,
		"panic", recovered,
		"stack", string(stack),
	)
}

// logMicroError records a discovery response that could not be encoded or
// published. Discovery is best-effort: the data path and the service's call
// bookkeeping are unaffected, so this is a warning rather than an error.
func (o *options) logMicroError(subject string, err error) {
	if o == nil || o.logger == nil {
		return
	}
	o.logger.Warn(msgMicroError, "subject", subject, "error", err.Error())
}

// logControlPublishFailure records a headers or end frame whose publish failed.
// The peer will not learn why the call ended, so the record carries the stream,
// procedure, frame kind, and publish error. It is a warning: the call is
// already over and there is no retry.
func (o *options) logControlPublishFailure(streamID, procedure, kind string, err error) {
	if o == nil || o.logger == nil {
		return
	}
	o.logger.Warn(
		msgPublishFailure,
		"stream", streamID,
		"procedure", procedure,
		"frame", kind,
		"error", err.Error(),
	)
}

// logShutdownResidue records what Shutdown could not drain before its context
// expired: frame streams, single-message unary calls, and cancel routes. A
// residual call means its handler ignored the canceled context or has not
// returned yet; the count is the only explanation the library can offer,
// because it cannot stop the goroutine itself.
func (o *options) logShutdownResidue(streams, unaryCalls, cancelRoutes int) {
	if o == nil || o.logger == nil {
		return
	}
	o.logger.Error(
		msgShutdownResidue,
		"streams", streams,
		"unary_calls", unaryCalls,
		"cancel_routes", cancelRoutes,
	)
}

// isProtocolFailure reports whether a local abort code indicates a broken peer
// or an internal invariant, as opposed to an expected end such as cancellation,
// a deadline, or a connection that went away. Only the former is logged: a
// rolling restart would otherwise drown the log in Unavailable records.
func isProtocolFailure(err error) bool {
	switch connect.CodeOf(err) {
	case connect.CodeDataLoss,
		connect.CodeInternal,
		connect.CodeInvalidArgument,
		connect.CodeResourceExhausted,
		connect.CodeUnimplemented:
		return true
	default:
		return false
	}
}
