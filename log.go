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
	"fmt"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
)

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
	msgDroppedMetadata = "connectnats: dropping unrepresentable response metadata"
	msgShutdownResidue = "connectnats: shutdown timed out with calls still running"
	msgMemoryBudget    = "connectnats: default memory budget is large"
	// msgMemoryBudgetUnbounded reports a configuration whose receive budget has
	// no upper bound at all: WithMaxConcurrentCalls(0) means unlimited calls.
	msgMemoryBudgetUnbounded = "connectnats: receive budget is unbounded because the call limit is unlimited"
	// msgPoolRejectionAmbiguous reports a pool subscription that received
	// neither the probe nor a distinguishing error: nats.go reuses one sentinel
	// per rejection class, so a second rejection compares equal to the first.
	// The probe is what decided the subscription is not receiving.
	msgPoolRejectionAmbiguous = "connectnats: pool subscription was rejected again after the connection had already reported the same error"
	// msgCallDurationUnbounded reports a service mounted without either
	// server-side call bound. Keepalive only detects a silent framed peer and
	// does not cap a call; unary calls have no keepalive at all.
	msgCallDurationUnbounded = "connectnats: calls have no service-side duration bound"
)

// logProtocolFieldMaxBytes bounds each peer-controlled field in a protocol
// error record. A rejected frame can carry a procedure header of up to
// max_payload bytes, so an unbounded record turns one bad frame into a huge
// log line and a cheap log-flooding vector.
const logProtocolFieldMaxBytes = 256

// logTruncationMark ends a field the logger cut. It counts toward the limit, so
// a truncated field never exceeds its budget.
const logTruncationMark = "..."

// logStackMaxBytes bounds a panic stack. A real stack is a few KiB; a handler
// that panics after deep recursion can produce far more, and the stack is
// written on every occurrence.
const logStackMaxBytes = 1 << 14

// truncateLogValue cuts value to limit bytes on a UTF-8 boundary and marks the
// cut, so operators can tell a real value from a shortened one. It accepts a
// string or a byte slice: the byte-slice form slices before converting, so a
// multi-megabyte panic stack costs one allocation of at most limit bytes
// instead of a full string copy that is then discarded.
//
// A limit too small to hold the mark itself gets the cut prefix without a mark
// rather than a marked value that exceeds the budget.
func truncateLogValue[T ~string | ~[]byte](value T, limit int) string {
	if limit <= 0 {
		return ""
	}
	if len(value) <= limit {
		return string(value)
	}
	cut := limit - len(logTruncationMark)
	marked := true
	if cut <= 0 {
		cut = limit
		marked = false
	}
	for cut > 0 && !utf8.RuneStart(value[cut]) {
		cut--
	}
	if !marked {
		return string(value[:cut])
	}
	return string(value[:cut]) + logTruncationMark
}

// logWarn writes one warning record through the configured logger. A custom
// slog.Handler runs user code on library goroutines (NATS callbacks, stream
// readers, and cleanup paths), so a panic from Handle must not escape and skip
// the call's cleanup. The record is dropped when the handler panics: the
// logger that would report the failure is the one that just failed.
func (o *options) logWarn(msg string, args ...any) {
	if o == nil || o.logger == nil {
		return
	}
	defer func() { _ = recover() }()
	o.logger.Warn(msg, args...)
}

// logError is the Error-level twin of logWarn.
func (o *options) logError(msg string, args ...any) {
	if o == nil || o.logger == nil {
		return
	}
	defer func() { _ = recover() }()
	o.logger.Error(msg, args...)
}

// logProtocolError records a frame-level protocol violation. The record always
// carries stream, procedure, and subject, plus the connect code and message.
// streamID is empty when the frame was rejected before its headers could be
// trusted. Every peer-controlled field is bounded: the peer can put a
// max_payload-sized procedure in a rejected frame, and the error message quotes
// it again.
func (o *options) logProtocolError(streamID, procedure, subject string, err error) {
	if o == nil || o.logger == nil {
		return
	}
	o.logWarn(
		msgProtocolError,
		"stream", truncateLogValue(streamID, logProtocolFieldMaxBytes),
		"procedure", truncateLogValue(procedure, logProtocolFieldMaxBytes),
		"subject", truncateLogValue(subject, logProtocolFieldMaxBytes),
		"code", connect.CodeOf(err).String(),
		"error", truncateLogValue(err.Error(), errorFieldMaxBytes),
	)
}

// logPanic records a recovered handler panic with its stack. The panic value is
// logged locally and never sent to the peer; the peer only sees CodeInternal.
// Every field is bounded: the identity fields come from the peer, and the panic
// value can echo a whole request payload, so a panic record must not become a
// log-amplification vector.
func (o *options) logPanic(streamID, procedure, subject string, recovered any, stack []byte) {
	if o == nil || o.logger == nil {
		return
	}
	o.logError(
		msgHandlerPanic,
		"stream", truncateLogValue(streamID, logProtocolFieldMaxBytes),
		"procedure", truncateLogValue(procedure, logProtocolFieldMaxBytes),
		"subject", truncateLogValue(subject, logProtocolFieldMaxBytes),
		"panic", truncateLogValue(fmt.Sprint(recovered), errorFieldMaxBytes),
		"stack", truncateLogValue(stack, logStackMaxBytes),
	)
}

// logCallbackPanic records a panic recovered from a user-supplied Metrics
// callback. The callback name says which one fired; the panic value and stack
// are logged locally and never sent to a peer, and both are bounded like
// logPanic's: a callback can panic with a message built from the call's data.
func (o *options) logCallbackPanic(where string, recovered any, stack []byte) {
	if o == nil || o.logger == nil {
		return
	}
	o.logError(
		msgCallbackPanic,
		"callback", where,
		"panic", truncateLogValue(fmt.Sprint(recovered), errorFieldMaxBytes),
		"stack", truncateLogValue(stack, logStackMaxBytes),
	)
}

// logMicroError records a discovery response that could not be encoded or
// published. Discovery is best-effort: the data path and the service's call
// bookkeeping are unaffected, so this is a warning rather than an error. The
// subject comes from the $SRV.> wildcard subscription, so it is peer-chosen and
// bounded like the rest.
func (o *options) logMicroError(subject string, err error) {
	if o == nil || o.logger == nil {
		return
	}
	o.logWarn(
		msgMicroError,
		"subject", truncateLogValue(subject, logProtocolFieldMaxBytes),
		"error", truncateLogValue(err.Error(), errorFieldMaxBytes),
	)
}

// logControlPublishFailure records a headers or end frame whose publish failed.
// The peer will not learn why the call ended, so the record carries the stream,
// procedure, frame kind, and publish error. It is a warning: the call is
// already over and the one ErrMaxPayload retry, if any, has already run.
func (o *options) logControlPublishFailure(streamID, procedure, kind string, err error) {
	if o == nil || o.logger == nil {
		return
	}
	o.logWarn(
		msgPublishFailure,
		"stream", truncateLogValue(streamID, logProtocolFieldMaxBytes),
		"procedure", truncateLogValue(procedure, logProtocolFieldMaxBytes),
		"frame", kind,
		"error", truncateLogValue(err.Error(), errorFieldMaxBytes),
	)
}

// logPoolRejectionAmbiguous records a pool subscription that did not receive
// its probe while the connection's last error was already a rejection of the
// same class. nats.go keeps one sentinel per class, so the value alone cannot
// say whether this subscription was rejected; the probe says it was. This
// record names the pool and is written before Mount or NewTransport returns the
// mapped error.
func (o *options) logPoolRejectionAmbiguous(what string, err error) {
	if o == nil || o.logger == nil {
		return
	}
	o.logWarn(
		msgPoolRejectionAmbiguous,
		"pool", what,
		"error", truncateLogValue(err.Error(), errorFieldMaxBytes),
	)
}

// logDroppedMetadata records one response header or trailer that cannot be
// represented on the wire. Dropping it keeps the response itself deliverable: a
// naming mistake in the handler must not fail a successful call with a code
// that blames the caller. The name is handler-supplied and quoted again by the
// reason, so both are bounded.
func (o *options) logDroppedMetadata(streamID, procedure, kind, name, reason string) {
	if o == nil || o.logger == nil {
		return
	}
	o.logWarn(
		msgDroppedMetadata,
		"stream", truncateLogValue(streamID, logProtocolFieldMaxBytes),
		"procedure", truncateLogValue(procedure, logProtocolFieldMaxBytes),
		"kind", kind,
		"name", truncateLogValue(name, logProtocolFieldMaxBytes),
		"error", truncateLogValue(reason, errorFieldMaxBytes),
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
	o.logError(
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
