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

// Log record messages. They are constants so tests and log-based alerts can
// match them without parsing the attributes.
const (
	msgProtocolError = "connectnats: protocol error"
	msgHandlerPanic  = "connectnats: panic in handler"
	msgTransportFail = "connectnats: stream setup failed"
	msgDroppedEnd    = "connectnats: dropping end frame for an invalid reply inbox"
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

// logTransportFailure records a stream that could not be set up, such as a
// failed request-inbox subscription. It is not a protocol violation, so it is
// logged at error level with the underlying cause.
func (o *options) logTransportFailure(streamID, procedure, subject string, err error) {
	if o == nil || o.logger == nil {
		return
	}
	o.logger.Error(
		msgTransportFail,
		"stream", streamID,
		"procedure", procedure,
		"subject", subject,
		"error", err.Error(),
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
