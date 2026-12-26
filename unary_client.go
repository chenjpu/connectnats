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
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
)

const (
	// cancelToken is the reserved subject token that separates the
	// cancellation subtree of a service from its procedure subjects.
	cancelToken = "_cancel"
)

// cancelCallSubject is the cancellation address of one call. The client derives
// streamID from its own response inbox token, so the server never has to echo
// it and no acknowledgement is needed.
func cancelCallSubject(prefix, service, streamID string) string {
	return prefix + "." + service + "." + cancelToken + "." + streamID
}

// unaryCall is the client side of a single-message unary RPC: one request
// message and one response message, with no handshake and no server-owned
// request inbox. It shares the transport's response-inbox pool with the
// frame-based calls, so the subscription footprint is unchanged.
//
// Send publishes the request once; Receive blocks until the single response is
// delivered, the call's context ends, or the transport shuts the call down.
type unaryCall struct {
	t        *Transport
	opts     *options
	spec     connect.Spec
	info     *connect.CallInfo
	conn     *nats.Conn
	streamID string
	subject  string
	// procedureHeader is the pre-built Connect-Procedure value from the
	// transport's route cache.
	procedureHeader []string
	respInbox       string
	service         string

	codec         connect.Codec
	compressor    connect.Compressor
	requestCoding string

	// ctx is the caller's context. The call does not derive one: every place
	// that needs to end the call already sets terminal state and closes wake,
	// which is what a waiting Receive selects on.
	ctx context.Context

	mu sync.Mutex
	// wake is closed once when a response arrives or the call becomes terminal,
	// so a waiting Receive can select on it together with ctx.Done. A condition
	// variable cannot be woken by a context ending without a goroutine per call.
	wake     chan struct{}
	wakeOnce sync.Once

	sent bool
	// sending is set while a Send is between the single-use check and the
	// publish. It rejects a concurrent second Send without publishing a second
	// request; sent is not set early because publishCancel keys on it meaning
	// "the request is on the wire".
	sending     bool
	cancelSent  bool
	closed      bool
	received    bool
	consumed    bool
	terminal    bool
	terminalErr error
	inbound     *nats.Msg
	// duplicateResponses counts responses that arrived after the first one. A
	// unary call has exactly one response, so a second is a peer protocol
	// violation; it is counted rather than fatal because the caller already has
	// a usable answer and aborting would only replace it with an error.
	duplicateResponses atomic.Int64

	startedAt   time.Time
	slotOnce    sync.Once
	detachOnce  sync.Once
	cleanupOnce sync.Once
	// watchStop stops the context watcher registered after construction. It is
	// guarded by mu, and cleanup clears it so a completed call no longer pins
	// the caller's context.
	watchStop func() bool
	// cleaned records that cleanup has run, so the constructor does not
	// register a watcher after a concurrent Transport.Close already released
	// the call.
	cleaned bool
}

var _ connect.ClientStream = (*unaryCall)(nil)
var _ clientCall = (*unaryCall)(nil)

// newUnaryCall builds one single-message unary call and registers its token in
// the transport's response-inbox pool.
func newUnaryCall(ctx context.Context, t *Transport, spec connect.Spec) (*unaryCall, error) {
	// A unary call has no frame-level liveness signal, so a missing deadline
	// is an indefinite hang rather than a slow call. Opt-in only: rejecting by
	// default would break callers that intentionally wait for the response.
	if t.opts.unaryDeadlineRequired {
		if _, ok := ctx.Deadline(); !ok {
			return nil, errorf(
				connect.CodeInvalidArgument,
				"unary call to %q requires a deadline",
				spec.Procedure,
			)
		}
	}
	route, err := t.routeFor(spec.Procedure)
	if err != nil {
		return nil, err
	}
	if err := t.reserve(); err != nil {
		return nil, err
	}
	service, _, _ := splitProcedure(spec.Procedure)
	streamID := randomToken()
	call := &unaryCall{
		t:               t,
		opts:            t.opts,
		spec:            spec,
		conn:            t.conn,
		streamID:        streamID,
		subject:         route.subject,
		procedureHeader: route.procedure,
		respInbox:       t.poolPrefix + streamID + "." + inboxResponseSuffix,
		service:         service,
		codec:           t.opts.codec(t.opts.sendCodec),
		compressor:      t.opts.compressor(t.opts.sendCompression),
		requestCoding:   t.opts.sendCompression,
		ctx:             ctx,
		startedAt:       time.Now(),
	}
	call.wake = make(chan struct{})
	if info, ok := connect.CallInfoForClientContext(ctx); ok && info != nil {
		info.Spec = spec
		info.Protocol = ProtocolName
		info.Codec = t.opts.sendCodec
		info.RequestEncoding = t.opts.sendCompression
		info.ResponseEncoding = encodingIdentity
		info.TransportInfo = &ClientInfo{
			StreamID:        streamID,
			RequestSubject:  route.subject,
			ResponseSubject: call.respInbox,
			ServerURL:       t.conn.ConnectedUrlRedacted(),
		}
		call.info = info
	}
	if err := t.attach(call); err != nil {
		t.abandon()
		return nil, err
	}
	// The route and the concurrency slot are live from here on, but the call is
	// not yet reachable by the caller. A Metrics callback runs on this goroutine
	// and may panic; without this guard that would leave the route and the slot
	// behind, and Close would wait on drained forever. Release them and let the
	// panic continue: a panic in user code is the caller's bug to see, not
	// something to swallow.
	constructed := false
	defer func() {
		if !constructed {
			call.cleanup()
		}
	}()
	if t.opts.wantsStreamStarted() {
		t.opts.streamStartedFromConstructor(call.metricsInfo())
	}
	call.watchContext()
	constructed = true
	return call, nil
}

// watchContext makes a call that the caller abandons without Receive or Close
// release itself when its context ends. context.AfterFunc adds no goroutine to
// an in-flight call; contexts with a nil Done channel can never end and skip
// registration entirely.
func (c *unaryCall) watchContext() {
	if c.ctx.Done() == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cleaned {
		return
	}
	// Register under mu so an already-canceled context cannot run
	// onContextDone before watchStop is stored.
	c.watchStop = context.AfterFunc(c.ctx, c.onContextDone)
}

// onContextDone releases a call whose context ended before the caller drained
// or closed it. A response already handed to deliver wins: Receive still
// returns it and owns the cleanup. An already terminal call keeps the
// termination reason it recorded first.
func (c *unaryCall) onContextDone() {
	ctxErr := c.ctx.Err()
	c.mu.Lock()
	if c.cleaned || c.received || c.terminal {
		c.mu.Unlock()
		return
	}
	c.terminal = true
	c.terminalErr = contextError(ctxErr)
	c.signalLocked()
	c.mu.Unlock()
	c.publishCancel()
	c.cleanup()
}

// metricsInfo is the immutable identity reported to Metrics callbacks.
func (c *unaryCall) metricsInfo() StreamMetrics {
	return StreamMetrics{
		StreamID:      c.streamID,
		Procedure:     c.spec.Procedure,
		StreamType:    c.spec.StreamType,
		Subscriptions: c.t.SubscriptionCount(),
		StartedAt:     c.startedAt,
	}
}

// metricsEndInfo adds the duration of a released call and the furthest stage
// it reached. Sent counts as soon as PublishMsg accepts the message into the
// connection's buffer; it is not a server acknowledgement.
func (c *unaryCall) metricsEndInfo() StreamMetrics {
	info := c.metricsInfo()
	info.Duration = time.Since(c.startedAt)
	c.mu.Lock()
	switch {
	case c.received:
		info.UnaryStage = UnaryStageResponded
	case c.sent:
		info.UnaryStage = UnaryStageSent
	default:
		info.UnaryStage = UnaryStageCreated
	}
	c.mu.Unlock()
	// A duplicate response is a peer protocol violation with no call-level
	// effect, so it is counted where the frame path counts its own violations:
	// StreamMetrics.ProtocolErrors.
	info.ProtocolErrors = saturateInt(c.duplicateResponses.Load())
	return info
}

// outcome is the terminal error reported to Metrics: the terminal error when
// the call acquired one, nil for a call that received its response and was
// never terminated locally, and an error otherwise. The terminal error wins on
// purpose: a response that arrived but was followed by an abort or a Close
// before the caller consumed it (or a decode failure) is reported as that
// terminal error, not as a success.
func (c *unaryCall) outcome() *connect.Error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.terminalErr != nil {
		return connectErrorOf(c.terminalErr)
	}
	if c.received {
		return nil
	}
	return errorf(connect.CodeUnknown, "call released before a response arrived")
}

// id returns the token the transport routes this call's responses by.
func (c *unaryCall) id() string { return c.streamID }

// signalLocked wakes a Receive that is waiting for a response or a terminal
// state. mu must be held and the state it announces must already be visible.
func (c *unaryCall) signalLocked() {
	c.wakeOnce.Do(func() { close(c.wake) })
}

// deliver records the one response message of the call. It runs on the pool
// subscription callback, so it only stores the message and wakes Receive.
func (c *unaryCall) deliver(msg *nats.Msg) {
	c.mu.Lock()
	if !c.terminal {
		if c.received {
			c.duplicateResponses.Add(1)
		} else {
			c.inbound = msg
			c.received = true
		}
	}
	c.signalLocked()
	c.mu.Unlock()
}

// abort ends the call from the transport side, either at shutdown or when the
// response-inbox pool fails.
func (c *unaryCall) abort(err error) {
	c.mu.Lock()
	if !c.terminal {
		c.terminal = true
		c.terminalErr = err
	}
	c.signalLocked()
	c.mu.Unlock()
	// A frame stream tells the peer it is giving up when the transport aborts
	// it; a single-message unary call has no frame channel, so it publishes the
	// same best-effort cancel token instead. Without this the handler keeps
	// running until its deadline or Service.Shutdown even though no response
	// can reach the caller any more.
	c.publishCancel()
	c.cleanup()
}

// SendHeaders is a no-op: a single-message unary call has no separate header
// frame.
func (c *unaryCall) SendHeaders() error { return nil }

// CloseSend is a no-op: the single request message already ended the request
// direction.
func (c *unaryCall) CloseSend() error { return nil }

// sendBlockerLocked reports why Send cannot start, or nil. It runs before the
// marshal so a call that already ended rejects the message without paying for
// one, and it mirrors the frame path's writeBlockerLocked: a released call
// reports io.EOF for a clean end. The caller must hold mu.
func (c *unaryCall) sendBlockerLocked() error {
	if c.terminal {
		if c.terminalErr == nil {
			return io.EOF
		}
		return c.terminalErr
	}
	if err := c.ctx.Err(); err != nil {
		return contextError(err)
	}
	return nil
}

// encode marshals and optionally compresses the single request message.
func (c *unaryCall) encode(buffer *bytes.Buffer, msg any) ([]byte, connect.MessageStats, error) {
	defer recoverClientPanic(c)
	return encodeMessageInto(
		c.ctx,
		buffer,
		c.codec,
		c.compressor,
		c.opts.compressMinBytes,
		c.opts.sendMaxBytes,
		msg,
	)
}

// abortPanic ends the call after a panic in user-supplied codec or compressor
// code. The panic still propagates; this only records a terminal error and
// releases the call's local resources.
func (c *unaryCall) abortPanic() {
	err := errorf(connect.CodeInternal, "panic in client codec")
	c.mu.Lock()
	if !c.terminal {
		c.terminal = true
		c.terminalErr = err
	}
	c.signalLocked()
	c.mu.Unlock()
	c.publishCancel()
	c.cleanup()
}

// Send publishes the single request message. A second Send, including one that
// runs concurrently with the first, is a programming error and fails without
// touching the wire.
func (c *unaryCall) Send(msg any) error {
	c.mu.Lock()
	if err := c.sendBlockerLocked(); err != nil {
		c.mu.Unlock()
		return err
	}
	if c.sent || c.sending {
		c.mu.Unlock()
		return errorf(connect.CodeInternal, "a single-message unary call accepts exactly one request message")
	}
	c.sending = true
	c.mu.Unlock()

	published := false
	defer func() {
		// Every early return releases the placeholder, so a failed Send leaves
		// the call usable and a retry is judged on its own.
		if !published {
			c.mu.Lock()
			c.sending = false
			c.mu.Unlock()
		}
	}()

	buffer := acquireEncodeBuffer()
	// The buffer holds the payload until PublishMsg has copied it, so it is
	// released on every return path by the deferred call.
	defer releaseEncodeBuffer(buffer)
	payload, stats, err := c.encode(buffer, msg)
	if err != nil {
		return err
	}
	header := make(map[string][]string, 8)
	if err := c.fillRequestHeader(header, stats); err != nil {
		return err
	}
	if err := c.conn.PublishMsg(&nats.Msg{
		Subject: c.subject,
		Reply:   c.respInbox,
		Header:  nats.Header(header),
		Data:    payload,
	}); err != nil {
		return mapPublishError(err)
	}
	c.mu.Lock()
	c.sent = true
	c.sending = false
	retryCancel := c.terminal && !c.cancelSent
	if c.info != nil {
		c.info.SendStats = stats
	}
	c.mu.Unlock()
	published = true
	// A Close, abort, or context end that ran while PublishMsg was in flight
	// found sent still false and left the cancel token unused. The request is
	// on the wire now, so this is the last chance to tell the peer to drop it.
	if retryCancel {
		c.publishCancel()
	}
	return nil
}

// fillRequestHeader builds the headers of the single request message into
// header, which the caller owns so the map can stay on the stack. Eight slots
// cover the protocol headers plus the usual timeout, accept-encoding, and one
// or two metadata entries without a grow.
func (c *unaryCall) fillRequestHeader(header map[string][]string, stats connect.MessageStats) error {
	setHeaderValue(header, headerProtocolVersion, protocolVersionValue)
	setHeaderValue(header, headerProcedure, c.procedureHeader)
	setHeaderValue(header, headerCodec, c.opts.sendCodecValue)
	setHeaderValue(header, headerContentEncoding, c.opts.codingValue(c.requestCoding))
	if stats.CompressedSize > 0 {
		setHeaderBool(header, headerCompressed, true)
	}
	if values := c.opts.acceptEncoding; values != nil {
		header[headerAcceptEncoding] = values
	}
	if deadline, ok := c.ctx.Deadline(); ok {
		millis := int64(time.Until(deadline) / time.Millisecond)
		if millis < 1 {
			millis = 1
		}
		if millis > maxTimeoutMillis {
			millis = maxTimeoutMillis
		}
		setHeaderInt(header, headerTimeoutMs, millis)
	}
	if c.info != nil {
		if err := encodeMetadata(c.info.RequestHeader(), headerRequestPrefix, header); err != nil {
			return err
		}
	}
	return nil
}

// Receive reads the single response message. It blocks until the response
// arrives, the call's context ends, or the transport aborts the call, and it
// returns io.EOF for a call that was released without a response.
func (c *unaryCall) Receive(msg any) (retErr error) {
	// Record the outcome for Metrics before cleanup runs: CallUnary calls Close
	// immediately after Receive, and Close must not turn a server status into a
	// cancellation.
	defer func() {
		c.mu.Lock()
		c.terminal = true
		if retErr != nil && !errors.Is(retErr, io.EOF) {
			c.terminalErr = retErr
		}
		c.mu.Unlock()
		c.cleanup()
	}()
	c.mu.Lock()
	if c.consumed {
		// The single response is the whole stream, so a second Receive ends it
		// the same way the frame path's end frame does.
		c.mu.Unlock()
		return io.EOF
	}
	for !c.received && !c.terminal {
		c.mu.Unlock()
		select {
		case <-c.wake:
		case <-c.ctx.Done():
		}
		c.mu.Lock()
		// The check and the terminal transition share the lock with deliver, so
		// a response that arrived while Receive was waiting is read below
		// instead of being replaced by a local cancel. The terminal state is
		// recorded before the cancel is published: a Send whose PublishMsg is
		// still in flight sees it in its post-publish re-check and publishes the
		// cancel this path could not send yet.
		if !c.received && !c.terminal {
			if err := c.ctx.Err(); err != nil {
				c.terminal = true
				c.terminalErr = contextError(err)
				c.signalLocked()
				c.mu.Unlock()
				c.publishCancel()
				c.cleanup()
				return contextError(err)
			}
		}
	}
	if !c.received {
		err := c.terminalErr
		c.mu.Unlock()
		if err == nil {
			return io.EOF
		}
		return err
	}
	raw := c.inbound
	c.consumed = true
	c.mu.Unlock()
	return c.decodeResponse(raw, msg)
}

// decodeResponse validates and decodes the one response message. A failure ends
// the call locally without publishing a cancel: the peer already produced its
// single response, so there is nothing left to stop, and publishCancel skips a
// call that received a message anyway. The frame path cancels because a
// rejected frame can still have a live handler behind it.
//
// Every scalar header is read strictly. A repeated Connect-Error-Code or
// compression header is a protocol error, not an absent header: reading a
// repeat as absent would let a peer turn its error response into a successful
// one.
//
//nolint:gocyclo // one branch per response shape; splitting it would repeat the header validation.
func (c *unaryCall) decodeResponse(raw *nats.Msg, msg any) error {
	defer recoverClientPanic(c)
	// A NATS status message carries Status instead of Connect-Error-Code. It is
	// how a publish with no subscribers reports itself.
	if status := raw.Header.Get(natsStatusHeader); status != "" {
		return errorf(connect.CodeUnavailable, "NATS status %s: %s", status, raw.Header.Get(natsDescriptionHeader))
	}
	header, err := canonicalizeHeaders(raw.Header)
	if err != nil {
		return err
	}
	if err := checkHeaderBytes(header, c.opts.headerMaxBytes); err != nil {
		return err
	}
	codeName, hasCode, err := headerSingle(header, headerErrorCode)
	if err != nil {
		return err
	}
	if hasCode {
		message, _, err := headerSingle(header, headerErrorMessage)
		if err != nil {
			return err
		}
		remote := connect.NewError(parseConnectCode(codeName), message)
		// The body carries the end-stream payload, so a server that attached
		// error details, debug info, or trailer metadata in the §7 shape is not
		// reduced to code and message here. A malformed body (including
		// invalid trailer values) is a protocol error, not something to hide
		// behind the header status.
		var bodyTrailer *connect.Header
		if len(raw.Data) > 0 {
			decoded, trailer, decodeErr := decodeEndStream(raw.Data)
			if decodeErr != nil {
				return decodeErr
			}
			if decoded != nil {
				remote = decoded
			}
			bodyTrailer = trailer
		}
		// The single response message carries response metadata and trailers
		// together; an error status must deliver its Connect-Res-* headers just
		// like a success response does.
		if c.info != nil {
			if err := decodeMetadata(header, headerResponsePrefix, headerRequestPrefix, c.info.ResponseHeader()); err != nil {
				return err
			}
		}
		c.applyTrailers(header)
		if c.info != nil && bodyTrailer != nil {
			for key, values := range bodyTrailer.All() {
				c.info.ResponseTrailer().SetValues(key, append([]string(nil), values...))
			}
		}
		return remote
	}
	// The frame path counts message payloads against the stream budget; one
	// request or response message is the whole stream here, so the same check
	// applies to the single body.
	if err := (streamBudget{limit: c.opts.streamMaxBytes}).admit(0, len(raw.Data)); err != nil {
		return err
	}
	coding, _, err := headerSingle(header, headerContentEncoding)
	if err != nil {
		return err
	}
	if coding == "" {
		coding = encodingIdentity
	}
	decompressor := c.opts.compressor(coding)
	if decompressor == nil && coding != encodingIdentity {
		return errorf(connect.CodeUnimplemented, "unknown response encoding %q", coding)
	}
	compressed, _, err := headerBool(header, headerCompressed)
	if err != nil {
		return err
	}
	decoded, err := decompressMessage(
		streamMessage{raw: raw.Data, compressed: compressed},
		decompressor,
		coding,
		c.opts.readMaxBytes,
	)
	if err != nil {
		return err
	}
	reader := acquireUnmarshalReader(decoded.data)
	defer releaseUnmarshalReader(reader)
	if err := c.codec.UnmarshalRead(c.ctx, reader, msg); err != nil {
		return errorf(connect.CodeInvalidArgument, "unmarshal message: %v", err).WithCause(err)
	}
	if c.info != nil {
		c.info.ReceiveStats = connect.MessageStats{Size: decoded.size, CompressedSize: decoded.compressedSize}
		c.info.ResponseEncoding = coding
		if err := decodeMetadata(header, headerResponsePrefix, headerRequestPrefix, c.info.ResponseHeader()); err != nil {
			return err
		}
	}
	c.applyTrailers(header)
	return nil
}

// applyTrailers copies Connect-Trailer-* headers into the response trailer. It
// is shared by the success and error paths so a failing handler can still report
// trailers.
func (c *unaryCall) applyTrailers(header map[string][]string) {
	if c.info == nil {
		return
	}
	for key, values := range header {
		if !strings.HasPrefix(key, headerTrailerPrefix) {
			continue
		}
		name, ok := canonicalHeaderName(strings.TrimPrefix(key, headerTrailerPrefix))
		if !ok {
			continue
		}
		c.info.ResponseTrailer().SetValues(name, append([]string(nil), values...))
	}
}

// Close abandons the call. It publishes the cancellation once, to the
// service-level cancellation subject, so every replica drops the work it may be
// holding.
func (c *unaryCall) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	alreadyTerminal := c.terminal
	if !alreadyTerminal {
		c.terminal = true
		c.terminalErr = contextError(context.Canceled)
	}
	c.signalLocked()
	c.mu.Unlock()
	if !alreadyTerminal {
		c.publishCancel()
	}
	c.cleanup()
	return nil
}

// publishCancel publishes at most one best-effort cancellation. A call that
// already received its response, or that never sent a request, has nothing to
// cancel, and a publish without subscribers is dropped by NATS.
//
// The one chance to cancel is consumed only when the publish happens. A
// terminal state that arrives before Send has published the request therefore
// leaves the token for Send, which re-checks after publishing: a cancel
// published before the request would reach the server with no route to drop and
// let the handler run to its own deadline.
func (c *unaryCall) publishCancel() {
	c.mu.Lock()
	if c.cancelSent || !c.sent || c.received {
		c.mu.Unlock()
		return
	}
	c.cancelSent = true
	c.mu.Unlock()
	_ = c.conn.Publish(cancelCallSubject(c.opts.subjectPrefix, c.service, c.streamID), nil)
}

// releaseSlot returns the transport concurrency slot at most once.
func (c *unaryCall) releaseSlot() { c.slotOnce.Do(c.t.releaseSlot) }

// detach removes the call from the transport's live set at most once.
func (c *unaryCall) detach() { c.detachOnce.Do(func() { c.t.detach(c) }) }

// cleanup releases the call exactly once: the response-inbox route, the
// transport's concurrency slot, the context watcher, and any Receive still
// waiting for an answer.
func (c *unaryCall) cleanup() {
	claimed := false
	c.cleanupOnce.Do(func() {
		claimed = true
		// Every path into cleanup makes the terminal state visible first. The
		// call has no derived context to cancel, so closing wake is what turns
		// that state into a prompt return for a Receive on another goroutine.
		c.mu.Lock()
		stop := c.watchStop
		c.watchStop = nil
		c.cleaned = true
		c.signalLocked()
		c.mu.Unlock()
		if stop != nil {
			stop()
		}
		c.releaseSlot()
		c.detach()
	})
	if !claimed {
		return
	}
	// StreamEnded runs after cleanupOnce completed: the callback may call Close,
	// which re-enters cleanup, and sync.Once is not reentrant.
	if c.opts.wantsStreamEnded() {
		c.opts.streamEnded(c.metricsEndInfo(), c.outcome())
	}
}
