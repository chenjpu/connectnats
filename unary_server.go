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
	"context"
	"errors"
	"io"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
)

// cancelServiceSubject is the per-service cancellation wildcard. Every replica
// of the service subscribes to it once, so the subscription footprint does not
// grow with concurrency; a replica that does not hold the call drops the
// message after one map lookup.
func cancelServiceSubject(prefix, service string) string {
	return prefix + "." + service + "." + cancelToken + ".>"
}

// reservedCancelMethod reports whether a procedure's method name collides with
// the cancellation subtree. A method named "_cancel" is safe: the
// cancellation wildcard requires a token after "_cancel", so the two subjects
// never overlap. A slashed method such as "_cancel/status" is not safe: its
// subject is <prefix>.<service>._cancel.status, which matches the cancellation
// wildcard, so every cancel would also look like a call to that method.
func reservedCancelMethod(method string) bool {
	return strings.HasPrefix(method, cancelToken+"/")
}

// streamIDFromResponseInbox extracts the per-call token from a response inbox:
// <inboxPrefix>.<transport>.<streamID>.resp. The server can address the call's
// cancellation without the client having told it anything extra.
func streamIDFromResponseInbox(inboxPrefix, subject string) (string, error) {
	rest, ok := strings.CutPrefix(subject, inboxPrefix+".")
	if !ok {
		return "", errorf(connect.CodeInternal, "response inbox %q must start with %q", subject, inboxPrefix+".")
	}
	// Parse <transport>.<streamID>[.<extra>...].resp with two scans instead of
	// splitting the whole subject into a token slice, which allocated on every
	// rejected unary request that carried a response inbox.
	suffix := "." + inboxResponseSuffix
	tail, trimmed := strings.CutSuffix(rest, suffix)
	if !trimmed {
		return "", errorf(connect.CodeInternal, "response inbox %q must end with %q", subject, suffix)
	}
	first := strings.IndexByte(tail, '.')
	if first < 0 {
		return "", errorf(connect.CodeInternal, "response inbox %q must end with %q", subject, suffix)
	}
	streamID := tail[first+1:]
	if streamID == "" {
		return "", errorf(connect.CodeInternal, "response inbox %q has an empty stream token", subject)
	}
	if dot := strings.IndexByte(streamID, '.'); dot >= 0 {
		streamID = streamID[:dot]
	}
	return streamID, nil
}

// serverUnaryCall is the server side of a single-message unary RPC. It
// implements the three methods connect.Server needs and publishes exactly one
// response message: the successful body, or a status in the headers.
//
// Receive never blocks: the request already arrived as the single request
// message, so it decodes the buffered payload. Send publishes immediately.
type serverUnaryCall struct {
	service *Service
	conn    *nats.Conn
	opts    *options
	spec    connect.Spec
	info    *connect.CallInfo

	// serviceName is the registered service the procedure belongs to. It scopes
	// cancellation: the service token in a _cancel subject must match it.
	serviceName string
	streamID    string
	subject     string
	respInbox   string

	codec          connect.Codec
	decompressor   connect.Compressor
	compressor     connect.Compressor
	requestCoding  string
	responseCoding string

	ctx    context.Context
	cancel context.CancelFunc

	mu sync.Mutex
	// requestData backs request. Keeping it inline avoids a second allocation
	// per unary call; Receive clears the field itself, not only the pointer, so
	// the request payload is released when it is taken rather than when the
	// call ends.
	requestData streamMessage
	request     *streamMessage
	received    bool
	sent        bool
	// sending marks the single response publish as in flight. A concurrent
	// abortWith records abortPending instead of publishing a second status.
	sending      bool
	abortPending *connect.Error
	aborted      bool
	peerCanceled bool
	// finishing is set by finish before it writes the handler's status, so a
	// concurrent Shutdown cannot publish a second, different status.
	finishing    bool
	err          error
	publishedErr *connect.Error
	// statusPublishDone is set by abortWith before it cancels the handler. The
	// handler goroutine can return and enter cleanup while abortWith is still
	// publishing the status, so cleanup waits on this channel before reporting
	// StreamEnded; otherwise the callback could read a stale publishFailures.
	// The channel closes after the publish attempt is counted and before the
	// failure warning is logged, so a slow log sink never holds the slot.
	statusPublishDone chan struct{}
	// publishFailures counts failed terminal status publish attempts,
	// including a status that still failed after the single ErrMaxPayload retry.
	// The single-message form has no end-frame channel left at that point, so
	// the failure is logged and counted instead of returned; the verdict itself
	// stays in publishedErr so StreamEnded does not report a clean completion.
	publishFailures atomic.Int64

	startedAt   time.Time
	cleanupOnce sync.Once
}

var _ connect.ServerStream = (*serverUnaryCall)(nil)

// newServerUnaryCall decodes the request headers of one single-message request
// and prepares the call. It never blocks.
func newServerUnaryCall(s *Service, service string, spec connect.Spec, msg *nats.Msg) (*serverUnaryCall, error) {
	// The reply subject is peer input and becomes a publish target, so it goes
	// through the same inbox check as the reject path before any handler runs.
	if err := validateInbox(s.opts.inboxPrefix, msg.Reply, serverToClient); err != nil {
		return nil, err
	}
	header, err := canonicalizeHeaders(msg.Header)
	if err != nil {
		return nil, err
	}
	codecName, requestCoding, acceptEncoding, err := parseRequestEncoding(
		header,
		s.opts.codecNames(),
		s.opts.compressionNames(),
	)
	if err != nil {
		return nil, err
	}
	codec := s.opts.codec(codecName)
	_, responseCoding, err := negotiateCompression(
		requestCoding,
		acceptEncoding,
		s.opts.compressionNames(),
	)
	if err != nil {
		return nil, err
	}
	decompressor := s.opts.compressor(requestCoding)
	clientTimeout, err := parseTimeoutHeader(header)
	if err != nil {
		return nil, err
	}
	var (
		ctx    context.Context
		cancel context.CancelFunc
	)
	// The handler sees the tighter of the client's deadline and the service's
	// cap, so a single-message client that omits its header cannot hold a
	// concurrency slot forever (ADR-040).
	if timeout := effectiveCallTimeout(clientTimeout, s.opts.maxCallDuration); timeout > 0 {
		ctx, cancel = context.WithTimeout(context.Background(), timeout)
	} else {
		ctx, cancel = context.WithCancel(context.Background())
	}
	streamID, err := streamIDFromResponseInbox(s.opts.inboxPrefix, msg.Reply)
	if err != nil {
		cancel()
		return nil, err
	}
	call := &serverUnaryCall{
		service:        s,
		conn:           s.conn,
		opts:           s.opts,
		spec:           spec,
		serviceName:    service,
		streamID:       streamID,
		subject:        msg.Subject,
		respInbox:      msg.Reply,
		codec:          codec,
		decompressor:   decompressor,
		compressor:     s.opts.compressor(responseCoding),
		requestCoding:  requestCoding,
		responseCoding: responseCoding,
		ctx:            ctx,
		cancel:         cancel,
		startedAt:      time.Now(),
	}
	// Connect-Compressed selects whether the body is decompressed, so it must be
	// read strictly: a repeated or non-boolean value is a protocol error, not an
	// absent flag. singleHeaderValue reads a repeat as absent, which would decode
	// a compressed body as plain (or accept an uncompressed body marked "true").
	compressed, _, err := headerBool(header, headerCompressed)
	if err != nil {
		cancel()
		return nil, err
	}
	// nats.go gives every delivery its own Msg and a private copy of the
	// payload, and documents that both may be retained after the callback
	// returns, so the request can be decoded straight out of the message.
	// Copying it here made a second full copy of every request body.
	call.requestData = streamMessage{
		raw:        msg.Data,
		compressed: compressed,
	}
	call.request = &call.requestData
	call.info = &connect.CallInfo{
		Spec:             spec,
		Protocol:         ProtocolName,
		Codec:            codecName,
		RequestEncoding:  requestCoding,
		ResponseEncoding: responseCoding,
		TransportInfo: &ServerInfo{
			Subject:         msg.Subject,
			ResponseSubject: msg.Reply,
			StreamID:        streamID,
			QueueGroup:      s.queueGroups[service],
		},
	}
	if err := decodeMetadata(header, headerRequestPrefix, headerResponsePrefix, call.info.RequestHeader()); err != nil {
		cancel()
		return nil, err
	}
	return call, nil
}

// metricsInfo is the immutable identity reported to Metrics callbacks.
func (c *serverUnaryCall) metricsInfo() StreamMetrics {
	return StreamMetrics{
		StreamID:      c.streamID,
		Procedure:     c.spec.Procedure,
		StreamType:    c.spec.StreamType,
		Server:        true,
		Subscriptions: c.service.SubscriptionCount(),
		StartedAt:     c.startedAt,
	}
}

// metricsEndInfo adds the duration of a released call.
func (c *serverUnaryCall) metricsEndInfo() StreamMetrics {
	info := c.metricsInfo()
	info.Duration = time.Since(c.startedAt)
	info.PublishFailures = saturateInt(c.publishFailures.Load())
	return info
}

// outcome is the terminal error reported to Metrics: nil for a clean response
// and the published status otherwise.
func (c *serverUnaryCall) outcome() *connect.Error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.publishedErr != nil {
		return c.publishedErr
	}
	if c.peerCanceled {
		// contextError, not connectErrorOf: a bare context.Canceled is not a
		// connect error, and wrapping it as Unknown would misreport every
		// peer-cancelled unary call in Metrics.
		return contextError(context.Canceled)
	}
	return nil
}

// run executes the handler and publishes its result. When the service caps
// call duration, a context watcher publishes the deadline verdict even while a
// slow handler is still running (ADR-102); client-declared deadlines keep the
// same behaviour through Send/finish checks without adding a watcher to the
// default hot path.
func (c *serverUnaryCall) run() {
	defer c.cleanup()
	if c.opts.maxCallDuration > 0 {
		if _, ok := c.ctx.Deadline(); ok {
			stop := context.AfterFunc(c.ctx, c.onDeadline)
			defer stop()
		}
	}
	handlerErr := c.callServer()
	c.finish(handlerErr)
}

// onDeadline reports DeadlineExceeded when a server-capped call's deadline
// expires before the handler returned or sent. It runs on the context's timer
// goroutine; abortWith arbitrates against a concurrent Send/finish.
func (c *serverUnaryCall) onDeadline() {
	if !errors.Is(c.ctx.Err(), context.DeadlineExceeded) {
		return
	}
	c.abortWith(unaryDeadlineError())
}

func unaryDeadlineError() *connect.Error {
	return errorf(connect.CodeDeadlineExceeded, "call deadline expired")
}

// callServer invokes the registered handler and converts a panic into an
// Internal status, exactly as the frame path does.
func (c *serverUnaryCall) callServer() (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			c.opts.logPanic(c.streamID, c.spec.Procedure, c.subject, recovered, debug.Stack())
			err = errorf(connect.CodeInternal, "panic in server")
		}
	}()
	return c.service.server.Call(c.ctx, c.spec.Procedure, c.info, c)
}

// finish publishes a status response when the handler failed before sending its
// own message. A handler that already sent is not second-guessed.
func (c *serverUnaryCall) finish(handlerErr error) {
	// Claim termination before publishing. abortWith checks the same flag under
	// this lock, so Shutdown cannot write a second status while this response is
	// on its way.
	c.mu.Lock()
	if c.sent || c.aborted || c.peerCanceled || c.finishing {
		c.mu.Unlock()
		return
	}
	c.finishing = true
	c.mu.Unlock()
	final := scrubHandlerError(handlerErr)
	if final == nil {
		if errors.Is(c.ctx.Err(), context.DeadlineExceeded) {
			// The handler returned nil after its deadline instead of sending or
			// forwarding ctx.Err. The server cap still owns the verdict.
			final = unaryDeadlineError()
		} else {
			// A unary handler must send exactly one message. The frame path reports
			// the missing response on the client side; a single-message response has
			// no room for that signal, so the server reports the same Unimplemented
			// verdict connecthttp's client would produce.
			final = errorf(connect.CodeUnimplemented, "unary stream has zero messages")
		}
	}
	// Record the verdict before publishing. StreamEnded reports what the handler
	// decided; a publish failure is logged and counted by publishStatus instead
	// of turning the call into a clean completion.
	c.mu.Lock()
	c.publishedErr = final
	c.mu.Unlock()
	if pubErr := c.publishStatus(final); pubErr != nil {
		c.opts.logControlPublishFailure(c.streamID, c.spec.Procedure, "status", pubErr)
	}
}

// writeStatus publishes one status response: the error code and message as
// headers, plus the end-stream payload the frame path uses as its body, so
// error details and debug info survive the single-message form.
//
// If the first publish exceeds the NATS maximum payload, the response is
// rebuilt without handler metadata and trailers and with the code-only payload.
// The status is the point of the call, so an oversized trailer must not leave
// the peer waiting for its deadline.
func (c *serverUnaryCall) writeStatus(err *connect.Error) error {
	publishErr := c.publishStatusMessage(err, true)
	if errors.Is(publishErr, nats.ErrMaxPayload) {
		publishErr = c.publishStatusMessage(err, false)
	}
	return publishErr
}

// publishStatusMessage builds and publishes one status response. withTrailers
// decides whether handler metadata and trailers ride along.
func (c *serverUnaryCall) publishStatusMessage(err *connect.Error, withTrailers bool) error {
	header := map[string][]string{}
	setHeader(header, headerErrorCode, err.Code().String())
	if message := err.Message(); message != "" {
		setHeader(header, headerErrorMessage, truncateUTF8(message))
	}
	var payload []byte
	if withTrailers {
		var encodeErr error
		payload, encodeErr = encodeEndStream(err, nil, int(c.conn.MaxPayload()))
		if encodeErr != nil {
			payload = nil
		}
		c.writeTrailers(header)
	} else {
		payload = minimalEndPayload(err)
	}
	return c.conn.PublishMsg(&nats.Msg{Subject: c.respInbox, Header: nats.Header(header), Data: payload})
}

// publishStatus writes one terminal status and records a failed attempt. A
// single-message call has no end-frame channel after its one ErrMaxPayload
// retry, so a publish failure is counted rather than returned: the call is over
// either way, and an operator still needs to know the peer never learned why.
// The failed publish error is returned so callers choose when to log it;
// abortWith releases cleanup before writing the warning.
func (c *serverUnaryCall) publishStatus(err *connect.Error) error {
	pubErr := c.writeStatus(err)
	if pubErr != nil {
		c.publishFailures.Add(1)
	}
	return pubErr
}

// Receive reads the single request message. It never blocks: the payload was
// captured when the request arrived.
func (c *serverUnaryCall) Receive(msg any) error {
	c.mu.Lock()
	if c.received {
		c.mu.Unlock()
		return io.EOF
	}
	if c.aborted || c.peerCanceled {
		err := c.err
		// The call can end before the handler ever calls Receive. Release the
		// buffered request on this early-return path too, exactly as the decode
		// defer does after a taken request.
		c.request = nil
		c.requestData = streamMessage{}
		c.mu.Unlock()
		return err
	}
	request := c.request
	// Release the request payload as soon as it is taken: a large single-message
	// request would otherwise stay reachable through the call until it ends.
	// requestData backs request, so nil-ing the pointer is not enough; the field
	// is cleared under mu once the decode below has read it, which also covers
	// the decode-error paths.
	c.request = nil
	defer func() {
		c.mu.Lock()
		c.requestData = streamMessage{}
		c.mu.Unlock()
	}()
	c.received = true
	c.mu.Unlock()

	if request == nil {
		return errorf(connect.CodeUnimplemented, "unary request has zero messages")
	}
	decoded, err := decompressMessage(*request, c.decompressor, c.requestCoding, c.opts.readMaxBytes)
	if err != nil {
		return err
	}
	reader := acquireUnmarshalReader(decoded.data)
	defer releaseUnmarshalReader(reader)
	if err := c.codec.UnmarshalRead(c.ctx, reader, msg); err != nil {
		return errorf(connect.CodeInvalidArgument, "unmarshal message: %v", err).WithCause(err)
	}
	c.info.ReceiveStats = connect.MessageStats{Size: decoded.size, CompressedSize: decoded.compressedSize}
	return nil
}

// SendHeaders is a no-op: a single-message unary response is one message, and
// its headers travel with it.
func (c *serverUnaryCall) SendHeaders() error { return nil }

// Send publishes the single response message. A second Send is a programming
// error and reports io.EOF, matching connect's stream contract.
func (c *serverUnaryCall) Send(msg any) error {
	c.mu.Lock()
	if c.sent {
		c.mu.Unlock()
		return io.EOF
	}
	if c.aborted {
		c.mu.Unlock()
		return io.EOF
	}
	if c.peerCanceled {
		err := c.err
		c.mu.Unlock()
		return err
	}
	if errors.Is(c.ctx.Err(), context.DeadlineExceeded) {
		// The deadline callback may not have run yet. Refuse a late response
		// and publish the deadline verdict through the same arbiter as abortWith.
		c.mu.Unlock()
		c.abortWith(unaryDeadlineError())
		return context.DeadlineExceeded
	}
	// Claim the single publish before encoding. abortWith checks this flag
	// under the same lock and defers its status instead of racing this write.
	c.sending = true
	c.mu.Unlock()

	buffer := acquireEncodeBuffer()
	// The payload stays valid across the max-payload retry below; the buffer
	// is released when Send returns, after every publish has copied it.
	defer releaseEncodeBuffer(buffer)
	payload, stats, err := encodeMessageInto(
		c.ctx,
		buffer,
		c.codec,
		c.compressor,
		c.opts.compressMinBytes,
		c.opts.sendMaxBytes,
		msg,
	)
	if err != nil {
		return c.finishSend(err)
	}
	header := map[string][]string{}
	header[headerContentEncoding] = c.opts.codingValue(c.responseCoding)
	if stats.CompressedSize > 0 {
		setHeaderBool(header, headerCompressed, true)
	}
	c.writeTrailers(header)
	publishErr := c.publishResponse(header, payload)
	if errors.Is(publishErr, nats.ErrMaxPayload) {
		// The response body is mandatory; response metadata and trailers are
		// not. Retry once without them so the caller still gets the message.
		header = map[string][]string{}
		header[headerContentEncoding] = c.opts.codingValue(c.responseCoding)
		if stats.CompressedSize > 0 {
			setHeaderBool(header, headerCompressed, true)
		}
		publishErr = c.publishResponse(header, payload)
	}
	if publishErr != nil {
		return c.finishSend(mapPublishError(publishErr))
	}
	c.mu.Lock()
	c.sending = false
	c.sent = true
	// The response just published is the whole answer; a status an abort
	// recorded while it was in flight must not follow it.
	c.abortPending = nil
	c.info.SendStats = stats
	c.mu.Unlock()
	return nil
}

// publishResponse publishes the single response message.
func (c *serverUnaryCall) publishResponse(header map[string][]string, payload []byte) error {
	return c.conn.PublishMsg(&nats.Msg{
		Subject: c.respInbox,
		Header:  nats.Header(header),
		Data:    payload,
	})
}

// finishSend closes the publish window after a Send that did not reach the wire.
// A concurrent abortWith records its status in abortPending instead of writing
// it, so this path claims the termination and publishes that status: otherwise
// the client would receive no response at all. A status the peer already
// canceled needs no reply.
func (c *serverUnaryCall) finishSend(cause error) error {
	c.mu.Lock()
	c.sending = false
	pending := c.abortPending
	c.abortPending = nil
	write := pending != nil && !c.sent && !c.aborted && !c.peerCanceled
	if write {
		c.aborted = true
		c.err = pending
		c.publishedErr = pending
	}
	c.mu.Unlock()
	if write {
		if pubErr := c.publishStatus(pending); pubErr != nil {
			c.opts.logControlPublishFailure(c.streamID, c.spec.Procedure, "status", pubErr)
		}
	}
	return cause
}

// writeTrailers adds response metadata and trailers to header. Trailer keys
// carry a reserved prefix so one message can hold both. An entry the wire cannot
// carry (an invalid name, or CR/LF/NUL in a value) is dropped with a warning
// instead of failing the call: the response is the point, and a naming mistake
// in the handler must not surface to the caller as an InvalidArgument. The frame
// path likewise drops trailer keys it cannot represent.
func (c *serverUnaryCall) writeTrailers(header map[string][]string) {
	add := func(prefix, kind string, src *connect.Header) {
		for key, values := range src.All() {
			canonical, ok := canonicalHeaderName(key)
			if !ok {
				c.opts.logDroppedMetadata(c.streamID, c.spec.Procedure, kind, key, "not a valid header name")
				continue
			}
			representable := true
			for _, value := range values {
				if !validHeaderValue(value) {
					representable = false
					break
				}
			}
			if !representable {
				c.opts.logDroppedMetadata(c.streamID, c.spec.Procedure, kind, canonical, "value contains CR, LF, or NUL")
				continue
			}
			value := make([]string, len(values))
			copy(value, values)
			header[prefix+canonical] = value
		}
	}
	add(headerResponsePrefix, "header", c.info.ResponseHeader())
	add(headerTrailerPrefix, "trailer", c.info.ResponseTrailer())
}

// cancelFromPeer records that the client cancelled. Only the replica that holds
// the call has a route, so the broadcast is harmless on the others.
func (c *serverUnaryCall) cancelFromPeer() {
	c.mu.Lock()
	if !c.sent && !c.aborted {
		c.peerCanceled = true
		c.err = context.Canceled
		c.cancel()
	}
	c.mu.Unlock()
}

// abortWith terminates the call from the server side, as Shutdown does: the
// client receives the status as its single response, the handler's context is
// canceled, and a later Send reports io.EOF instead of publishing. A call the
// peer already canceled keeps Canceled as its outcome; writing Unavailable
// after a cancel would report a different code than the handler observed.
func (c *serverUnaryCall) abortWith(err *connect.Error) {
	c.mu.Lock()
	if c.sent || c.aborted || c.peerCanceled || c.finishing {
		c.mu.Unlock()
		return
	}
	if c.sending {
		// Send owns the single publish until it returns. Record the status for
		// the failing path and cancel the handler; a successful publish drops
		// the record because its own response is the answer.
		if c.abortPending == nil {
			c.abortPending = err
		}
		c.cancel()
		c.mu.Unlock()
		return
	}
	c.aborted = true
	c.err = err
	c.publishedErr = err
	done := make(chan struct{})
	c.statusPublishDone = done
	c.cancel()
	c.mu.Unlock()

	// Close done as soon as the publish attempt has been counted, before
	// logging, so cleanup waits for the publish and not for a slow log sink.
	// The deferred close still covers a panic in writeStatus, which would
	// otherwise leave cleanup waiting forever.
	pubErr := func() error {
		defer close(done)
		return c.publishStatus(err)
	}()
	if pubErr != nil {
		c.opts.logControlPublishFailure(c.streamID, c.spec.Procedure, "status", pubErr)
	}
}

// cleanup unregisters the call, cancels the handler context, and releases the
// concurrency slot exactly once.
func (c *serverUnaryCall) cleanup() {
	c.cleanupOnce.Do(func() {
		// abortWith may still be publishing the status it chose before canceling
		// the handler. Wait for that publish attempt and its failure count (not
		// the warning log, which abortWith writes after releasing this wait) so
		// StreamEnded observes the final count. cleanup only runs from the
		// handler goroutine's defer and abortWith closes the channel from its
		// own goroutine, so the wait cannot deadlock. The accepted cost is that
		// under connection backpressure unregistering and releasing the
		// concurrency slot wait for the publish to return (bounded by the NATS
		// write timeout); a slow or blocked log handler does not extend it.
		c.mu.Lock()
		statusDone := c.statusPublishDone
		c.mu.Unlock()
		if statusDone != nil {
			<-statusDone
		}
		c.service.unregisterUnary(c.streamID)
		c.cancel()
		c.service.release()
		if c.opts.wantsStreamEnded() {
			c.opts.streamEnded(c.metricsEndInfo(), c.outcome())
		}
	})
}

// registerUnary adds a single-message unary call to the cancel map and to the
// live count Shutdown waits on. It reports an error when the service is already
// closed, so a dispatch that raced Shutdown cannot start a handler after drain
// began, and when another live call already owns the client-chosen stream ID.
// Overwriting that key would make the original call's cancellation reach the
// newer call and its release delete the newer entry, so a collision is rejected
// instead of resolved in favour of the last writer. A live pending cancellation
// for the same service and stream ID is consumed and reported so dispatchUnary
// can cancel the call before its handler starts.
func (s *Service) registerUnary(call *serverUnaryCall) (pendingCancel bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() {
		return false, errorf(connect.CodeUnavailable, "server is not accepting calls")
	}
	if s.poolClosed {
		return false, errorf(connect.CodeUnavailable, "request inbox pool closed")
	}
	if _, exists := s.cancelRoutes[call.streamID]; exists {
		return false, errorf(connect.CodeInvalidArgument, "stream ID %q is already active", call.streamID)
	}
	pendingCancel = s.consumePendingCancelLocked(call.serviceName, call.streamID, time.Now())
	s.cancelRoutes[call.streamID] = call
	s.unaryLive++
	return pendingCancel, nil
}

// consumePendingCancelLocked removes a pending cancellation for service and
// streamID and reports whether it is still live. The caller must hold mu.
func (s *Service) consumePendingCancelLocked(service, streamID string, now time.Time) bool {
	if len(s.pendingCancels) == 0 {
		return false
	}
	key := pendingCancelKey{service: service, streamID: streamID}
	expires, ok := s.pendingCancels[key]
	if !ok {
		return false
	}
	delete(s.pendingCancels, key)
	return now.Before(expires)
}

// rememberPendingCancelLocked records a cancellation for an unregistered call.
// The table is bounded: when full, expired entries are pruned and a new entry
// is dropped if the table is still full. A full-table prune scan runs at most
// once per pendingCancelPruneInterval so a flood of unmatched cancellations
// cannot turn every message into an O(pendingCancelLimit) walk under mu; new
// entries arriving inside that window are dropped. The caller must hold mu.
func (s *Service) rememberPendingCancelLocked(service, streamID string, now time.Time) {
	if service == "" || streamID == "" {
		return
	}
	key := pendingCancelKey{service: service, streamID: streamID}
	if s.pendingCancels == nil {
		s.pendingCancels = make(map[pendingCancelKey]time.Time)
	}
	if _, exists := s.pendingCancels[key]; !exists && len(s.pendingCancels) >= pendingCancelLimit {
		if s.pendingCancelPruneAt.IsZero() || now.Sub(s.pendingCancelPruneAt) >= pendingCancelPruneInterval {
			s.pendingCancelPruneAt = now
			for candidate, expires := range s.pendingCancels {
				if !now.Before(expires) {
					delete(s.pendingCancels, candidate)
				}
			}
		}
		if len(s.pendingCancels) >= pendingCancelLimit {
			return
		}
	}
	s.pendingCancels[key] = now.Add(pendingCancelTTL)
}

// unregisterUnary removes the call and wakes Shutdown when it was the last one.
func (s *Service) unregisterUnary(streamID string) {
	s.mu.Lock()
	delete(s.cancelRoutes, streamID)
	s.unaryLive--
	s.closeDrainedLocked()
	s.mu.Unlock()
}

// cancelRouteCount reports the number of live unary calls. Tests use it to
// assert that no call leaks.
func (s *Service) cancelRouteCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.cancelRoutes)
}

// snapshotUnaryCalls returns the single-message unary calls that were live when
// Shutdown began. No call can register after closed is set, so the snapshot is
// complete.
func (s *Service) snapshotUnaryCalls() []*serverUnaryCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	calls := make([]*serverUnaryCall, 0, len(s.cancelRoutes))
	for _, call := range s.cancelRoutes {
		calls = append(calls, call)
	}
	return calls
}

// dispatchUnary handles one single-message unary request. It runs
// on the subscription callback goroutine, so everything except starting the
// handler goroutine stays local and non-blocking.
//
//nolint:gocyclo,funlen // validation, admission, and registration order is the contract; a split hides it.
func (s *Service) dispatchUnary(service string, msg *nats.Msg) {
	if msg.Reply == "" {
		return
	}
	// Service names may nest (acme.ping and acme.ping.v1.PingService), so one
	// request can reach several subscriptions. Only the owning subscription may
	// answer: a bystander that replied would race the real response, and running
	// its handler would execute the call twice. The procedure header, validated
	// below, decides ownership.
	if owner, ok := s.owners[msg.Subject]; ok && owner != service {
		return
	}
	header, err := canonicalizeHeaders(msg.Header)
	if err != nil {
		s.rejectUnaryRequest(msg, "", err)
		return
	}
	if err := checkHeaderBytes(header, s.opts.headerMaxBytes); err != nil {
		s.rejectUnaryRequest(msg, "", err)
		return
	}
	// Read the procedure before the version check so every later rejection can
	// log it, exactly as rejectOpen does for the frame path.
	procedure := singleHeaderValue(header, headerProcedure)
	version, ok, err := headerInt(header, headerProtocolVersion)
	if err != nil {
		s.rejectUnaryRequest(msg, procedure, errorf(
			connect.CodeInvalidArgument,
			"%s must be a decimal integer",
			headerProtocolVersion,
		))
		return
	}
	if !ok {
		s.rejectUnaryRequest(msg, procedure, errorf(
			connect.CodeInvalidArgument,
			"missing required header %s",
			headerProtocolVersion,
		))
		return
	}
	if version != protocolVersion {
		s.rejectUnaryRequest(msg, procedure, errorf(
			connect.CodeUnimplemented,
			"unsupported %s %d: this server speaks version %d",
			headerProtocolVersion,
			version,
			protocolVersion,
		))
		return
	}
	// The single-message form carries the procedure explicitly. The subject
	// alone is ambiguous when service names nest: the same subject can be a
	// short service with a slashed method or a longer service with a plain one.
	// Validating the header the way the open frame does separates the owner from
	// a bystander, and lets an unregistered procedure reach Server's unknown
	// handler under its real name.
	if procedure == "" {
		s.rejectUnaryRequest(msg, procedure, errorf(
			connect.CodeInvalidArgument,
			"missing required header %s",
			headerProcedure,
		))
		return
	}
	procedureService, _, err := splitProcedure(procedure)
	if err != nil {
		s.rejectUnaryRequest(msg, procedure, err)
		return
	}
	if procedureService != service {
		// Another mounted service, whose name is a prefix of this subject,
		// received the same request. Only the owner answers.
		return
	}
	// A registered route was keyed by the subject derived from its own
	// procedure, so comparing the two strings proves the mapping without
	// rebuilding the subject on every call. Only a procedure with no route
	// needs the derivation, so that a header disagreeing with its subject is
	// still rejected.
	spec, registered := s.routes[msg.Subject]
	if registered {
		if spec.Procedure != procedure {
			s.rejectUnaryRequest(msg, procedure, errorf(
				connect.CodeInvalidArgument,
				"procedure %q does not map to subject %q",
				procedure,
				msg.Subject,
			))
			return
		}
	} else if want, mapErr := subjectForProcedure(s.opts.subjectPrefix, procedure); mapErr != nil || want != msg.Subject {
		s.rejectUnaryRequest(msg, procedure, errorf(
			connect.CodeInvalidArgument,
			"procedure %q does not map to subject %q",
			procedure,
			msg.Subject,
		))
		return
	}
	if !registered {
		// Server.Call runs the unknown handler with its own bidi Spec. The
		// single-message shape is still unary, so remember that for the
		// transport's own bookkeeping.
		spec = connect.Spec{Procedure: procedure, StreamType: connect.StreamTypeUnary}
	}
	if spec.StreamType != connect.StreamTypeUnary {
		s.rejectUnaryRequest(msg, procedure, errorf(connect.CodeUnimplemented, "the single-message form is unary only"))
		return
	}
	if budgetErr := (streamBudget{limit: s.opts.streamMaxBytes}).admit(0, len(msg.Data)); budgetErr != nil {
		s.rejectUnary(msg.Reply, "", procedure, budgetErr)
		return
	}
	if !s.acquire() {
		s.rejectUnary(msg.Reply, "", procedure, errorf(
			connect.CodeResourceExhausted,
			"server is already handling %d concurrent calls",
			s.opts.maxConcurrent,
		))
		return
	}
	call, err := newServerUnaryCall(s, service, spec, msg)
	if err != nil {
		s.release()
		s.rejectUnaryRequest(msg, procedure, err)
		return
	}
	pendingCancel, err := s.registerUnary(call)
	if err != nil {
		call.cancel()
		s.release()
		s.rejectUnary(msg.Reply, "", procedure, err)
		return
	}
	if pendingCancel {
		// The cancel broadcast was delivered before this request registered on
		// its separate subscription goroutine; apply it before the handler runs.
		call.cancelFromPeer()
	}
	if s.opts.wantsStreamStarted() {
		s.opts.streamStarted(call.metricsInfo())
	}
	go call.run()
}

// rejectUnary answers a rejected single-message request with a status response:
// one message, no body. The reply subject came from the peer, so it is
// validated before it is used as a publish target; an invalid one is dropped,
// exactly as the frame reject path does.
//
// If the first publish exceeds the NATS maximum payload, the status is rebuilt
// with the code only: the message is the only optional part, and a rejection
// the peer never learns about leaves the caller waiting for its deadline.
func (s *Service) rejectUnary(reply, streamID, procedure string, err error) {
	if invalid := validateInbox(s.opts.inboxPrefix, reply, serverToClient); invalid != nil {
		if s.opts.logger != nil {
			s.opts.logWarn(
				msgDroppedStatus,
				"subject", truncateLogValue(reply, logProtocolFieldMaxBytes),
				"error", truncateLogValue(invalid.Error(), errorFieldMaxBytes),
			)
		}
		return
	}
	final := connectErrorOf(err)
	pubErr := s.publishRejection(reply, final, true)
	if errors.Is(pubErr, nats.ErrMaxPayload) {
		// encodeEndStream sizes the payload alone, but nats.go rejects on the
		// payload plus the serialized headers. Drop the message header and
		// retry once so the caller can still branch on the code.
		pubErr = s.publishRejection(reply, final, false)
	}
	if pubErr != nil {
		s.opts.logControlPublishFailure(streamID, procedure, "status", pubErr)
	}
}

// publishRejection builds and publishes one rejection status. withMessage
// decides whether the error message rides along in the header.
func (s *Service) publishRejection(reply string, err *connect.Error, withMessage bool) error {
	header := map[string][]string{}
	setHeader(header, headerErrorCode, err.Code().String())
	var payload []byte
	if withMessage {
		if message := err.Message(); message != "" {
			setHeader(header, headerErrorMessage, truncateUTF8(message))
		}
		var encodeErr error
		payload, encodeErr = encodeEndStream(err, nil, int(s.conn.MaxPayload()))
		if encodeErr != nil {
			payload = nil
		}
	} else {
		payload = minimalEndPayload(err)
	}
	return s.conn.PublishMsg(&nats.Msg{Subject: reply, Header: nats.Header(header), Data: payload})
}

// rejectUnaryRequest logs a request-validation failure and answers it with a
// status. It mirrors rejectOpen on the frame path: the record carries whatever
// identity the request still offers, and only protocol errors are logged here.
// Runtime rejections (budget, concurrency, shutdown) call rejectUnary directly,
// so a busy or draining server does not flood the log.
func (s *Service) rejectUnaryRequest(msg *nats.Msg, procedure string, err error) {
	streamID := ""
	if id, idErr := streamIDFromResponseInbox(s.opts.inboxPrefix, msg.Reply); idErr == nil {
		streamID = id
	}
	s.opts.logProtocolError(streamID, procedure, msg.Subject, err)
	s.rejectUnary(msg.Reply, streamID, procedure, err)
}

// dispatchCancel routes one cancellation broadcast to the call that holds it.
// The subject is <prefix>.<service>._cancel.<streamID>; the service token is
// part of the scope, not a credential: a cancel written to another service's
// subtree must not reach this call just because it guessed the streamID, and a
// prefix-wide ACL still lets any publisher forge the owning service's token.
// The route path is O(1) and allocates nothing. A cancel for an unregistered
// stream ID is remembered briefly so a request whose dispatch raced this
// callback on another subscription goroutine still observes it.
func (s *Service) dispatchCancel(msg *nats.Msg) {
	rest, ok := strings.CutPrefix(msg.Subject, s.opts.subjectPrefix+".")
	if !ok {
		return
	}
	marker := "." + cancelToken + "."
	idx := strings.LastIndex(rest, marker)
	if idx < 0 {
		return
	}
	serviceName := rest[:idx]
	if serviceName == "" {
		return
	}
	streamID := rest[idx+len(marker):]
	if streamID == "" || strings.Contains(streamID, ".") {
		return
	}
	s.mu.Lock()
	call, ok := s.cancelRoutes[streamID]
	if ok {
		s.mu.Unlock()
		if call.serviceName == serviceName {
			call.cancelFromPeer()
		}
		return
	}
	s.rememberPendingCancelLocked(serviceName, streamID, time.Now())
	s.mu.Unlock()
}
