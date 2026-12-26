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
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
)

const (
	// natsStatusHeader and natsDescriptionHeader describe NATS control
	// messages such as the 503 a publish receives when nothing is subscribed.
	// They are not protocol frames (protocol.md §3.1).
	natsStatusHeader      = "Status"
	natsDescriptionHeader = "Description"

	// maxOpeningGracePeriod bounds how long a cancel during the opening
	// handshake keeps the response inbox subscribed (protocol.md §10.5).
	maxOpeningGracePeriod = 5 * time.Second
)

// outboundFrame is a frame waiting for the server's ready frame before it may
// be published. Only open may precede ready, so everything else queues.
//
// The outbox holds control frames only and deliberately has no payload field:
// stream Send publishes synchronously and returns its pooled encode buffer, so
// queuing a data frame (or any slice into that buffer) here would let the
// buffer be recycled while still referenced. Keep it that way.
type outboundFrame struct {
	frame *frame
}

// clientStream is the client side of one RPC. It implements
// connect.ClientStream on top of the two NATS subjects of the session.
//
// One goroutine reads the response inbox and records what happened; the caller
// goroutine calls Send, CloseSend, and Receive. All shared state is guarded by
// mu, and cond wakes a caller waiting for ready, for credit, for the end of the
// stream, or for a message.
type clientStream struct {
	conn      *nats.Conn
	transport *Transport
	opts      *options
	spec      connect.Spec
	info      *connect.CallInfo // from connect.CallInfoForClientContext, may be nil

	// Timing reported through [StreamMetrics]. startedAt is immutable after
	// construction; openLatency is guarded by mu, and the accumulated send wait
	// lives on the send direction.
	startedAt   time.Time
	openLatency time.Duration

	streamID string
	subject  string
	// procedureHeader is the pre-built Connect-Procedure value from the
	// transport's route cache.
	procedureHeader []string
	reqInbox        string
	respInbox       string

	codec        connect.Codec
	compressor   connect.Compressor
	decompressor connect.Compressor

	requestCoding  string
	responseCoding string

	// queue carries the response-inbox frames routed to this call. The pool
	// demux delivers without blocking, so a slow consumer fails this call
	// rather than the whole transport.
	queue *frameQueue

	ctx    context.Context
	cancel context.CancelFunc
	// callerCtx is the context the caller passed in, kept apart from ctx. The
	// stream cancels ctx when it releases, which can happen while responses
	// that arrived before a clean end are still queued for Receive
	// (protocol.md §5.5). A codec that honors cancellation must not see that
	// local release as the caller giving up, so decoding uses callerCtx: it
	// still carries the caller's deadline and cancellation, and nothing else.
	callerCtx context.Context

	mu   sync.Mutex
	cond *sync.Cond

	// Request direction.
	opened     bool
	sendClosed bool
	cancelSent bool
	closed     bool

	// Response direction. terminal is sticky; terminalErr is nil only for a
	// clean end. peerEnded records that the server sent end (as opposed to a
	// local abort), so no cancel frame may follow.
	ready       bool
	terminal    bool
	terminalErr error
	peerEnded   bool
	// protocolErrors counts the local violations that terminated this stream.
	protocolErrors int
	// responseMetaBytes is the accumulated size of the Connect-Res-* headers
	// copied into CallInfo. responseMetaSealed records that the first response
	// message arrived: connect lets the caller read ResponseHeader once the
	// response is there, so the map must not change after that point.
	responseMetaBytes  int
	responseMetaSealed bool

	outbox []outboundFrame

	cardinalityDone bool
	// singleErr is the sticky outcome of a client-streaming Receive once it
	// failed. connecthttp's streaming client returns the same error from every
	// Receive after the stream failed; a unary stream instead reports io.EOF.
	singleErr error

	// recv and send are the two directions' bookkeeping: the message queues,
	// the byte budgets, the sequence gates and the credit state. The state
	// flags above stay on the stream, because the two sides reach terminal state
	// through different entry points.
	recv recvFlow
	send sendFlow

	settled         chan struct{}
	settledOnce     sync.Once
	finished        chan struct{}
	finishOnce      sync.Once
	cleanupOnce     sync.Once
	openingStopOnce sync.Once
	// slotOnce guards releaseSlot: it returns this stream's Transport
	// concurrency slot as soon as the call is terminated locally, which can be
	// before cleanup. A cancel during the opening handshake must not hold a slot
	// for the grace period.
	slotOnce sync.Once
	// detachOnce guards detach: it removes this stream from the Transport's
	// live set and routing table. cleanup calls it exactly once, after the
	// grace period when the call ended during the handshake.
	detachOnce sync.Once
	// armed enables cleanup. Close can abort a stream while its constructor is
	// still starting the reader; cleanup then defers until arm, so no goroutine
	// or subscription is created after the release.
	armed          bool
	cleanupPending bool

	// clock feeds the shared keepalive loop; keepalive is this stream's
	// reservation in it.
	clock     activityClock
	keepalive *keepaliveEntry
}

// newClientStream builds the stream and registers its token in the pool. The
// pool subscription was flushed when the Transport was built, so publishing
// open afterwards cannot race a fast server. The stream attaches to the
// Transport before any goroutine starts, so a Transport closed in the meantime
// rejects it instead of returning a call that can never be canceled.
func newClientStream(ctx context.Context, t *Transport, spec connect.Spec) (*clientStream, error) {
	route, err := t.routeFor(spec.Procedure)
	if err != nil {
		return nil, err
	}
	if err := t.reserve(); err != nil {
		return nil, err
	}
	streamID := randomToken()
	startedAt := time.Now()
	capacity := t.opts.window + controlSlack
	if t.opts.window == 0 {
		// The queue also carries control frames (ready, end, ping), so the
		// configured read buffer is data capacity and the slack stays reserved.
		capacity = t.opts.readBuffer + controlSlack
	}
	stream := &clientStream{
		conn:            t.conn,
		transport:       t,
		opts:            t.opts,
		spec:            spec,
		startedAt:       startedAt,
		streamID:        streamID,
		subject:         route.subject,
		procedureHeader: route.procedure,
		// The request inbox is server-owned: it arrives in ready and is filled
		// in by handleReady before any follow-up frame can be published.
		reqInbox:       "",
		respInbox:      t.poolPrefix + streamID + "." + inboxResponseSuffix,
		codec:          t.opts.codec(t.opts.sendCodec),
		compressor:     t.opts.compressor(t.opts.sendCompression),
		requestCoding:  t.opts.sendCompression,
		responseCoding: encodingIdentity,
		queue:          newFrameQueue(capacity),
		recv:           newRecvFlow(t.opts.window, t.opts.streamMaxBytes, 1),
		settled:        make(chan struct{}),
		finished:       make(chan struct{}),
	}
	stream.cond = sync.NewCond(&stream.mu)
	stream.callerCtx = ctx
	stream.ctx, stream.cancel = context.WithCancel(ctx)
	if info, ok := connect.CallInfoForClientContext(ctx); ok && info != nil {
		info.Spec = spec
		info.Protocol = ProtocolName
		info.Codec = t.opts.sendCodec
		info.RequestEncoding = t.opts.sendCompression
		info.ResponseEncoding = encodingIdentity
		info.TransportInfo = &ClientInfo{
			StreamID:        streamID,
			RequestSubject:  "", // filled in by ready: the server owns it
			ResponseSubject: stream.respInbox,
			ServerURL:       t.conn.ConnectedUrlRedacted(),
		}
		stream.info = info
	}
	if err := t.attach(stream); err != nil {
		stream.cancel()
		t.abandon()
		return nil, err
	}
	// The route and the concurrency slot are live from here on, but the stream
	// is not yet armed for the caller. A Metrics callback runs on this goroutine
	// and may panic; without this guard that would leave the route and the slot
	// behind, and Close would wait on drained forever. Arm before cleaning up:
	// until arm has run, cleanup only records the request.
	constructed := false
	defer func() {
		if !constructed {
			stream.arm()
			stream.cleanup()
		}
	}()
	if t.opts.wantsStreamStarted() {
		t.opts.streamStartedFromConstructor(stream.metricsInfo())
	}
	stream.clock.start(startedAt)
	// Registering before open is published lets the loop notice a server that
	// never answers; the ping itself waits for ready (protocol.md §4.1).
	stream.keepalive = t.keepalive.register(stream)
	go stream.watchContext()
	go stream.readLoop()
	stream.arm()
	constructed = true
	return stream, nil
}

// id returns the stream token used as the routing key in the pool.
func (s *clientStream) id() string { return s.streamID }

// deliver hands one pool frame to the reader without blocking. A full queue is
// a slow consumer on this stream alone: it wakes the reader, which fails the
// call with DataLoss, while the demux moves on to the next stream.
func (s *clientStream) deliver(msg *nats.Msg) { s.queue.deliver(msg) }

// SendHeaders publishes the open frame without a message. The first Send or
// Receive does this implicitly; it is idempotent.
func (s *clientStream) SendHeaders() error {
	return s.ensureOpen()
}

// Send publishes msg as the next request message.
//
// The first Send embeds the message in the open frame and returns without
// waiting for ready. Later Sends block until the server has answered ready and
// until its window has room; With WithSendStallTimeout set, a full window that
// stays full for the whole timeout returns CodeResourceExhausted instead of
// blocking forever. It returns io.EOF once the server has ended the RPC; the
// caller must call Receive to obtain the server's result or error.
func (s *clientStream) Send(msg any) error {
	// Check before encoding so a stream that is already finished rejects the
	// call without paying for a marshal.
	s.mu.Lock()
	if s.terminal || s.sendClosed {
		err := s.writeBlockerLocked()
		s.mu.Unlock()
		return err
	}
	s.mu.Unlock()

	buffer := acquireEncodeBuffer()
	defer releaseEncodeBuffer(buffer)
	payload, stats, err := s.encode(buffer, msg)
	if err != nil {
		return err
	}

	s.mu.Lock()
	err = s.sendLocked(payload, stats)
	s.mu.Unlock()
	return err
}

// sendLocked publishes one encoded message. Before its first wait for credit it
// releases mu so the CreditBlocked callback runs outside the stream lock, then
// re-acquires it; the loop re-checks the state after every wake-up, so the
// temporary unlock cannot skip a terminal state or a window update. The caller
// must hold mu, and mu is held again on return.
func (s *clientStream) sendLocked(payload []byte, stats connect.MessageStats) error {
	if !s.opened {
		if s.terminal {
			return s.terminalIOErrorLocked()
		}
		if err := s.publishOpenLocked(true, payload, stats.CompressedSize > 0); err != nil {
			return err
		}
		s.recordSendLocked(stats)
		return nil
	}
	// The first message rode on open; later ones wait for ready and credit.
	creditReported := false
	for {
		if err := s.writeBlockerLocked(); err != nil {
			s.send.stall.resetLocked()
			return err
		}
		if s.ready && s.send.canSend() {
			s.send.stall.resetLocked()
			break
		}
		if !s.ready {
			// Send is waiting for the handshake, not for credit: keepalive and
			// the call context bound this wait, not WithSendStallTimeout.
			s.cond.Wait()
			continue
		}
		if !creditReported {
			creditReported = true
			// Report the wait while it is happening, with mu released so the
			// callback can call Close on this stream without deadlocking.
			s.mu.Unlock()
			s.opts.creditBlocked(s.metricsInfo())
			s.mu.Lock()
			continue
		}
		if err := s.send.waitCreditLocked(&s.mu, s.cond, s.opts.sendStallTimeout, "server"); err != nil {
			return err
		}
	}
	frame := newFrame(frameMsg)
	next := s.send.nextSeqLocked()
	setHeaderInt(frame.header, headerSeq, next)
	if stats.CompressedSize > 0 {
		setHeaderBool(frame.header, headerCompressed, true)
	}
	if err := s.publishLocked(frame, payload); err != nil {
		return err
	}
	// Commit the sequence only after the frame reached the wire. A failed
	// publish must leave the sequence untouched so the retry carries the number
	// the peer still expects instead of opening an unrecoverable gap.
	s.send.commitLocked(next)
	s.recordSendLocked(stats)
	return nil
}

// CloseSend closes the request direction. It is idempotent and returns before
// the frame is published if ready has not arrived yet: close-send must not
// reach the request inbox before the server subscribes to it.
//
// The send direction is only marked closed after the frame reached the wire. A
// failed publish therefore leaves CloseSend retryable: publishing close-send
// twice is not an error, while reporting success for a frame that never left
// would strand the server waiting for a request end that cannot follow.
func (s *clientStream) CloseSend() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sendClosed {
		return nil
	}
	if s.terminal {
		s.sendClosed = true
		return nil
	}
	if !s.opened {
		if err := s.publishOpenLocked(false, nil, false); err != nil {
			return err
		}
	}
	frame := newFrame(frameCloseSend)
	if s.ready {
		if err := s.publishLocked(frame, nil); err != nil {
			return err
		}
		s.sendClosed = true
		return nil
	}
	s.outbox = append(s.outbox, outboundFrame{frame: frame})
	s.sendClosed = true
	return nil
}

// Receive reads the next response message into msg.
//
// For unary and client-streaming RPCs it also enforces the response
// cardinality, exactly as connecthttp does: zero messages report
// CodeUnimplemented, and a second message reports CodeUnimplemented. It
// returns io.EOF after a clean end of the response direction, and the terminal
// error is sticky.
func (s *clientStream) Receive(msg any) error {
	if err := s.ensureOpen(); err != nil {
		return err
	}
	if s.spec.StreamType == connect.StreamTypeUnary || s.spec.StreamType == connect.StreamTypeClient {
		return s.receiveSingle(msg)
	}
	return s.receiveOne(msg)
}

// terminateLocked moves the stream into its sticky terminal state, snapshots
// the pending queue for StreamMetrics, and discards responses that were never
// delivered. It reports false when the stream already terminated, so each
// caller keeps its own tail policy: Close keeps the opening grace period and
// sends cancel unless the server ended, abort logs a protocol error, and the
// context watcher returns without either.
//
// This prefix is the executable form of CI-3/CI-4: no local transition may
// leave pending messages behind, and no transition may skip the snapshot that
// StreamEnded reports. A new termination entry point only has to call it. The
// caller must hold mu.
func (s *clientStream) terminateLocked(err error) bool {
	if s.terminal {
		return false
	}
	s.terminal = true
	s.terminalErr = err
	s.recv.dropLocked()
	return true
}

// closeTerminalErrorLocked picks the error Close records: the RPC context's
// error when it already ended, otherwise Canceled. The caller must hold mu.
func (s *clientStream) closeTerminalErrorLocked() error {
	if ctxErr := s.ctx.Err(); ctxErr != nil {
		return contextError(ctxErr)
	}
	return contextError(context.Canceled)
}

// Close abandons the RPC. It is idempotent, may run concurrently with Receive,
// and publishes cancel when the server has already answered ready. After a
// server end it only releases local resources. Closing before ready follows the
// opening grace period of protocol.md §10.5 and returns without waiting for it.
func (s *clientStream) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.terminateLocked(s.closeTerminalErrorLocked())
	opened, ready, peerEnded := s.opened, s.ready, s.peerEnded
	s.cond.Broadcast()
	s.mu.Unlock()
	if opened && !ready {
		s.stopInOpening()
		return nil
	}
	if opened && !peerEnded {
		s.publishCancel()
	}
	s.cleanup()
	return nil
}

// ensureOpen publishes the open frame without a message if it has not been
// published yet.
func (s *clientStream) ensureOpen() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.opened {
		return nil
	}
	if s.terminal {
		return s.terminalIOErrorLocked()
	}
	return s.publishOpenLocked(false, nil, false)
}

// receiveSingle applies the exactly-one-response rule of unary and
// client-streaming RPCs. After a failed client-streaming Receive, every later
// Receive returns the same error; a unary stream reports io.EOF instead, which
// is what connecthttp does for each of the two stream types.
func (s *clientStream) receiveSingle(msg any) error {
	s.mu.Lock()
	if s.singleErr != nil {
		err := s.singleErr
		s.mu.Unlock()
		return err
	}
	if s.cardinalityDone {
		s.mu.Unlock()
		return io.EOF
	}
	s.cardinalityDone = true
	s.mu.Unlock()

	err := s.receiveOne(msg)
	switch {
	case err == nil:
		if drainErr := s.receiveOne(msg); drainErr == nil {
			err = errorf(connect.CodeUnimplemented, "unary stream has multiple messages")
			s.abort(err)
		} else if !errors.Is(drainErr, io.EOF) {
			err = drainErr
		}
	case errors.Is(err, io.EOF):
		err = errorf(connect.CodeUnimplemented, "unary stream has zero messages")
	}
	return s.rememberSingleErr(err)
}

// rememberSingleErr returns err and makes it sticky for a client-streaming RPC.
func (s *clientStream) rememberSingleErr(err error) error {
	if err == nil || s.spec.StreamType != connect.StreamTypeClient {
		return err
	}
	s.mu.Lock()
	s.singleErr = err
	s.mu.Unlock()
	return err
}

// receiveOne returns one queued message, blocking until one arrives or the
// response direction ends.
func (s *clientStream) receiveOne(msg any) error {
	s.mu.Lock()
	for {
		if s.recv.queuedLocked() > 0 {
			message, credit, due := s.recv.popLocked()
			s.mu.Unlock()
			if due {
				s.sendCredit(credit)
			}
			decoded, err := s.decodeMessage(message)
			if err != nil {
				s.abort(err)
				return err
			}
			if err := s.unmarshalMessage(decoded, msg); err != nil {
				s.abort(err)
				return err
			}
			return nil
		}
		if s.terminal {
			err := s.terminalErr
			opened, ready, peerEnded := s.opened, s.ready, s.peerEnded
			s.mu.Unlock()
			// A local termination during the opening handshake must keep its
			// response route for the protocol.md §10.5 grace period so an
			// in-flight ready can still be canceled. stopInOpening owns that
			// window; calling cleanup here would detach the route and drop the
			// ready. A peer end has nothing left to route, and after ready
			// there is no opening grace to preserve.
			if opened && !ready && !peerEnded {
				s.stopInOpening()
			} else {
				s.cleanup()
			}
			if err == nil {
				return io.EOF
			}
			return err
		}
		if err := s.ctx.Err(); err != nil {
			s.mu.Unlock()
			// The context can end before watchContext records the terminal
			// state. Run the same termination path here: a committed server is
			// told to stop, and a call still opening keeps its response route
			// for the grace window so an in-flight ready can still be
			// canceled.
			s.onContextDone()
			return contextError(err)
		}
		s.cond.Wait()
	}
}

// writeBlockerLocked reports why a Send cannot proceed yet, or nil. The caller
// must hold mu.
func (s *clientStream) writeBlockerLocked() error {
	if s.terminal {
		if s.peerEnded {
			return io.EOF
		}
		return s.terminalIOErrorLocked()
	}
	if s.sendClosed {
		return io.EOF
	}
	if err := s.ctx.Err(); err != nil {
		return contextError(err)
	}
	return nil
}

// terminalIOErrorLocked returns the sticky terminal error, or io.EOF for a
// clean end. The caller must hold mu.
func (s *clientStream) terminalIOErrorLocked() error {
	if s.terminalErr != nil {
		return s.terminalErr
	}
	return io.EOF
}

// publishOpenLocked publishes the session's first frame. The caller must hold
// mu and have checked that open has not been published yet.
//
// A context that ended before open reached the wire has no call to start:
// watchContext runs asynchronously, so the first Send can reach this point
// before it marks the stream terminal. Refuse here so an already-canceled or
// expired call never runs the server handler (ADR-100).
func (s *clientStream) publishOpenLocked(hasMessage bool, payload []byte, compressed bool) error {
	if err := s.ctx.Err(); err != nil {
		return contextError(err)
	}
	frame := newFrame(frameOpen)
	setHeaderValue(frame.header, headerProtocolVersion, protocolVersionValue)
	setHeader(frame.header, headerStream, s.streamID)
	setHeaderValue(frame.header, headerProcedure, s.procedureHeader)
	setHeaderValue(frame.header, headerStreamType, streamTypeHeaderValue(s.spec.StreamType))
	setHeaderValue(frame.header, headerCodec, s.opts.sendCodecValue)
	setHeaderValue(frame.header, headerContentEncoding, s.opts.codingValue(s.requestCoding))
	setHeaderInt(frame.header, headerWindow, int64(s.recv.limit))
	setHeaderBool(frame.header, headerHasMessage, hasMessage)
	setHeaderBool(frame.header, headerCompressed, compressed)
	if values := s.opts.acceptEncoding; values != nil {
		frame.header[headerAcceptEncoding] = values
	}
	if deadline, ok := s.ctx.Deadline(); ok {
		millis := int64(time.Until(deadline) / time.Millisecond)
		if millis < 1 {
			// Zero means "no deadline" on the wire, so a deadline that has
			// already passed still travels as the shortest positive budget.
			millis = 1
		}
		setHeaderInt(frame.header, headerTimeoutMs, millis)
	}
	if s.info != nil {
		if err := encodeMetadata(s.info.RequestHeader(), headerRequestPrefix, frame.header); err != nil {
			return errorf(connect.CodeInternal, "%v", err)
		}
	}
	if err := s.publishRawLocked(s.subject, s.respInbox, frame, payload); err != nil {
		return err
	}
	s.opened = true
	if hasMessage {
		// The embedded message is sequence 1 of the request direction, so the
		// next stand-alone msg frame must be 2 (protocol.md §8.1).
		s.send.commitLocked(1)
	}
	return nil
}

// publishLocked publishes a frame and piggybacks the receive credit that has
// not been advertised yet. The value is recorded as advertised only after the
// publish succeeds: a failed publish must leave the credit outstanding so the
// next outbound frame (or a keepalive ping) carries it again. The caller must
// hold mu.
func (s *clientStream) publishLocked(frame *frame, payload []byte) error {
	credit, piggyback := s.recv.stampOutstandingCredit(frame)
	if err := s.publishRawLocked(s.reqInbox, "", frame, payload); err != nil {
		return err
	}
	if piggyback {
		s.recv.markCredited(credit)
	}
	return nil
}

// publishRawLocked publishes a frame exactly as built and maps NATS failures.
// The caller must hold mu.
func (s *clientStream) publishRawLocked(subject, reply string, frame *frame, payload []byte) error {
	err := s.conn.PublishMsg(&nats.Msg{
		Subject: subject,
		Reply:   reply,
		Header:  nats.Header(frame.header),
		Data:    payload,
	})
	if err == nil {
		s.clock.markSent()
		return nil
	}
	switch {
	case errors.Is(err, nats.ErrMaxPayload):
		return errorf(connect.CodeResourceExhausted, "frame exceeds the NATS maximum payload").WithCause(err)
	case errors.Is(err, nats.ErrHeadersNotSupported):
		return errorf(connect.CodeUnimplemented, "the NATS server does not support headers").WithCause(err)
	case errors.Is(err, nats.ErrConnectionClosed), errors.Is(err, nats.ErrConnectionDraining):
		return errorf(connect.CodeUnavailable, "NATS connection closed").WithCause(err)
	default:
		return errorf(connect.CodeUnavailable, "publish frame: %v", err).WithCause(err)
	}
}

// publishCancel tells the server to abandon the call. It is best effort and
// runs at most once; after end no cancel may be sent (protocol.md §4.1).
func (s *clientStream) publishCancel() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancelSent || s.peerEnded || !s.opened || !s.ready {
		return
	}
	s.cancelSent = true
	_ = s.publishRawLocked(s.reqInbox, "", newFrame(frameCancel), nil)
}

// sendCredit publishes a stand-alone credit frame or queues it until ready.
// The value is recorded as advertised only after the frame is published: a
// failed publish (or one deferred until ready) leaves it outstanding, and the
// next outbound frame or keepalive ping carries the cumulative value again.
func (s *clientStream) sendCredit(consumed int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.terminal || s.peerEnded || !s.opened {
		return
	}
	frame := newFrame(frameCredit)
	setHeaderInt(frame.header, headerConsumed, consumed)
	if !s.ready {
		// flushOutboxLocked republishes this through publishLocked, which
		// piggybacks the then-current cumulative value and records it.
		s.outbox = append(s.outbox, outboundFrame{frame: frame})
		return
	}
	if err := s.publishRawLocked(s.reqInbox, "", frame, nil); err != nil {
		return
	}
	s.recv.markCredited(consumed)
}

// readLoop consumes this stream's frames from the pool until it terminates.
// The pool-level close and a full per-stream queue both end the call here; the
// reader is the one that releases the stream, never the demux.
//
// Resources are released when the reader exits, whether the stream ended,
// overflowed, or the transport closed. This is also what detaches a stream
// whose caller never drains Receive after a clean end.
//
// Every exit settles the handshake: no ready can arrive once the reader has
// stopped, so a pending opening-cancel grace period must not wait it out.
func (s *clientStream) readLoop() {
	defer s.cleanup()
	defer s.settle()
	for {
		select {
		case <-s.finished:
			return
		case <-s.queue.overflow:
			s.abort(errorf(
				connect.CodeDataLoss,
				"response queue overflowed: the peer sent faster than the caller drained",
			))
			return
		case msg := <-s.queue.frames:
			if !s.handleInbound(msg) {
				return
			}
		}
	}
}

// handleInbound processes one frame from the response inbox and reports whether
// the reader should keep going.
func (s *clientStream) handleInbound(msg *nats.Msg) bool {
	s.clock.markSeen()
	// A NATS status message has a Status header instead of Connect-Frame. It
	// is how a publish with no subscribers reports itself, so it means
	// Unavailable, never Internal (protocol.md §3.1).
	if status := msg.Header.Get(natsStatusHeader); status != "" {
		if _, isFrame := msg.Header[headerFrame]; !isFrame {
			description := msg.Header.Get(natsDescriptionHeader)
			s.abort(errorf(connect.CodeUnavailable, "NATS status %s: %s", status, description))
			return false
		}
	}
	var inbound frame
	if err := parseFrameInto(&inbound, msg.Header, msg.Data); err != nil {
		s.abort(err)
		return false
	}
	if err := checkHeaderBytes(inbound.header, s.opts.headerMaxBytes); err != nil {
		s.abort(err)
		return false
	}
	// Connect-Consumed may ride on any frame, not only on credit (protocol.md
	// §8.3), so merge it before dispatching by kind. A credit above the number
	// of messages this side published is a peer violation, not a duplicate.
	if consumed, ok, err := consumedOf(&inbound); err != nil {
		s.abort(err)
		return false
	} else if ok {
		if err := s.mergeConsumed(consumed); err != nil {
			s.abort(err)
			return false
		}
	}
	switch inbound.kind {
	case frameReady:
		return s.handleReady(&inbound)
	case frameHeaders:
		return s.handleHeaders(&inbound)
	case frameMsg:
		return s.handleMsg(&inbound)
	case frameCredit:
		return s.handleCredit(&inbound)
	case framePing:
		// Receiving any frame proves the server is alive. The deadline that
		// acts on this observation lives in keepalive.go, shared per Transport.
		return true
	case frameEnd:
		return s.handleEnd(&inbound)
	default:
		s.abort(errorf(connect.CodeInternal, "unexpected %s frame on the response inbox", inbound.kind))
		return false
	}
}

// handleReady processes the server's handshake frame and releases the queued
// close-send, credit, and ping frames.
//
//nolint:gocyclo // one branch per ready field; a split hides that each check gates a state change.
func (s *clientStream) handleReady(frame *frame) bool {
	ready, err := validateReady(frame, s.opts.inboxPrefix)
	if err != nil {
		s.abort(err)
		return false
	}
	// One codec per stream: the server must echo the codec the client opened
	// with. Anything else would make the two directions disagree.
	if ready.codec != s.opts.sendCodec {
		s.abort(errorf(
			connect.CodeInternal,
			"server selected codec %q, want %q",
			ready.codec,
			s.opts.sendCodec,
		))
		return false
	}
	if ready.contentCoding != encodingIdentity && s.opts.compressor(ready.contentCoding) == nil {
		s.abort(errorf(
			connect.CodeUnimplemented,
			"server selected unknown response encoding %q",
			ready.contentCoding,
		))
		return false
	}

	if ready.requestInbox == s.respInbox {
		s.abort(errorf(connect.CodeInternal, "request inbox and response inbox must differ"))
		return false
	}

	s.mu.Lock()
	if s.ready {
		s.mu.Unlock()
		s.abort(errorf(connect.CodeInternal, "duplicate ready frame"))
		return false
	}
	canceled := s.terminal
	s.ready = true
	s.openLatency = time.Since(s.startedAt)
	s.reqInbox = ready.requestInbox
	s.responseCoding = ready.contentCoding
	s.decompressor = s.opts.compressor(ready.contentCoding)
	s.send.setLimitLocked(ready.window)
	// A locally terminated call may still accept ready during the opening
	// grace period to publish cancel, but it must not mutate CallInfo fields
	// the caller may already be reading after Receive or Close returned.
	if s.info != nil && !canceled {
		s.info.Codec = ready.codec
		s.info.ResponseEncoding = ready.contentCoding
		if clientInfo, ok := s.info.TransportInfo.(*ClientInfo); ok && clientInfo != nil {
			clientInfo.RequestSubject = ready.requestInbox
		}
		// ready may already carry response metadata. It shares the per-call
		// budget with the headers and msg frames that follow.
		headerSize := 0
		for key, values := range ready.responseHeader.All() {
			headerSize += len(key)
			for _, value := range values {
				headerSize += len(value)
			}
		}
		if s.opts.headerMaxBytes > 0 && s.responseMetaBytes+headerSize > s.opts.headerMaxBytes {
			s.mu.Unlock()
			s.abort(errorf(
				connect.CodeResourceExhausted,
				"response metadata exceeds %d bytes",
				s.opts.headerMaxBytes,
			))
			return false
		}
		s.responseMetaBytes += headerSize
		for key, values := range ready.responseHeader.All() {
			s.info.ResponseHeader().SetValues(key, append([]string(nil), values...))
		}
	}
	var flushErr error
	if !canceled {
		flushErr = s.flushOutboxLocked()
	}
	latency := s.openLatency
	s.cond.Broadcast()
	s.mu.Unlock()

	s.opts.streamReady(s.metricsInfo(), latency)
	// The context ended while open was in flight. The server is listening now,
	// so tell it to stop instead of waiting for the keepalive timeout.
	s.settle()
	if canceled {
		s.publishCancel()
		s.cleanup()
		return false
	}
	if flushErr != nil {
		s.abort(flushErr)
		return false
	}
	return true
}

// flushOutboxLocked publishes the frames that were queued while waiting for
// ready, in order. The caller must hold mu.
func (s *clientStream) flushOutboxLocked() error {
	outbox := s.outbox
	s.outbox = nil
	for _, outbound := range outbox {
		if err := s.publishLocked(outbound.frame, nil); err != nil {
			return err
		}
	}
	return nil
}

// mergeResponseMetadataLocked hands response metadata to CallInfo. connect's
// contract lets the caller read ResponseHeader once the response arrives, so
// the map is filled before the first message and never touched again: metadata
// that shows up later is a protocol error, not a merge. The running total is
// capped by WithHeaderMaxBytes because a headers frame costs no credit and
// carries no stream bytes, which would otherwise make the map unbounded. The
// presence and size were computed while parseFrame canonicalized the headers,
// so a data message without response metadata costs no extra header traversal.
// The caller must hold mu.
func (s *clientStream) mergeResponseMetadataLocked(frame *frame) error {
	if !frame.responseMetaPresent {
		return nil
	}
	size := frame.responseMetaBytes
	if s.responseMetaSealed {
		return errorf(connect.CodeInternal, "response metadata after the first message")
	}
	if s.opts.headerMaxBytes > 0 && s.responseMetaBytes+size > s.opts.headerMaxBytes {
		return errorf(
			connect.CodeResourceExhausted,
			"response metadata exceeds %d bytes",
			s.opts.headerMaxBytes,
		)
	}
	if s.info != nil {
		if err := decodeMetadata(frame.header, headerResponsePrefix, headerRequestPrefix, s.info.ResponseHeader()); err != nil {
			return err
		}
	}
	s.responseMetaBytes += size
	return nil
}

// handleHeaders copies a stand-alone response header frame into CallInfo. It is
// only legal before the first response message; afterwards the caller may read
// ResponseHeader, so a late merge would race that read.
func (s *clientStream) handleHeaders(frame *frame) bool {
	s.mu.Lock()
	if s.terminal {
		s.mu.Unlock()
		return false
	}
	if !s.ready {
		s.mu.Unlock()
		s.abort(errorf(connect.CodeInternal, "frame headers before ready"))
		return false
	}
	if s.responseMetaSealed {
		s.mu.Unlock()
		s.abort(errorf(connect.CodeInternal, "headers frame after the first message"))
		return false
	}
	err := s.mergeResponseMetadataLocked(frame)
	s.mu.Unlock()
	if err != nil {
		s.abort(err)
		return false
	}
	return true
}

// handleMsg queues one response message. Decompression and unmarshaling are
// deferred to Receive.
func (s *clientStream) handleMsg(frame *frame) bool {
	seq, err := validateMsg(frame)
	if err != nil {
		s.abort(err)
		return false
	}
	s.mu.Lock()
	if s.terminal {
		s.mu.Unlock()
		return false
	}
	if !s.ready {
		s.mu.Unlock()
		s.abort(errorf(connect.CodeInternal, "frame msg before ready"))
		return false
	}
	compressed, err := frame.isCompressed(s.responseCoding)
	if err != nil {
		s.mu.Unlock()
		s.abort(err)
		return false
	}
	// Response metadata may ride on the first msg when the server never sent a
	// separate headers frame. Sealing it here is what makes the caller's later
	// reads of CallInfo.ResponseHeader race-free.
	if err := s.mergeResponseMetadataLocked(frame); err != nil {
		s.mu.Unlock()
		s.abort(err)
		return false
	}
	s.responseMetaSealed = true
	if err := s.recv.admitLocked(seq, frame.payload, compressed); err != nil {
		s.mu.Unlock()
		s.abort(err)
		return false
	}
	s.cond.Broadcast()
	s.mu.Unlock()
	return true
}

// mergeConsumed advances the send window from a Connect-Consumed value and
// wakes a Send that is waiting for room. Credits are cumulative, so duplicate
// and out-of-order values are harmless; a value beyond the messages this side
// published is a protocol violation and aborts the call.
func (s *clientStream) mergeConsumed(consumed int64) error {
	s.mu.Lock()
	advanced, err := s.send.recordConsumed(consumed)
	if err != nil {
		s.mu.Unlock()
		return err
	}
	if advanced {
		s.cond.Broadcast()
	}
	s.mu.Unlock()
	return nil
}

// handleCredit validates a stand-alone credit frame. The value itself was
// already merged by handleInbound, which reads Connect-Consumed from every
// frame; a credit frame without one is a protocol error.
func (s *clientStream) handleCredit(frame *frame) bool {
	if _, ok, _ := consumedOf(frame); !ok {
		s.abort(errorf(connect.CodeInternal, "frame credit: missing %s header", headerConsumed))
		return false
	}
	return true
}

// handleEnd records the terminal error and trailer. An end may arrive before
// ready, which is an early termination (protocol.md §4.1 rule 7).
func (s *clientStream) handleEnd(frame *frame) bool {
	endErr, trailer, err := decodeEndStream(frame.payload)
	if err != nil {
		s.abort(err)
		return false
	}
	s.mu.Lock()
	if s.terminal {
		s.mu.Unlock()
		return false
	}
	s.terminal = true
	if endErr != nil {
		// Keep a typed nil out of the error interface: a clean end must read
		// back as io.EOF, not as a non-nil error holding a nil pointer.
		s.terminalErr = endErr
	}
	s.peerEnded = true
	// Trailers must be visible before Receive can observe the terminal state:
	// the unlock below is the happens-before edge to the Receive goroutine.
	if s.info != nil && trailer != nil {
		for key, values := range trailer.All() {
			s.info.ResponseTrailer().SetValues(key, append([]string(nil), values...))
		}
	}
	s.cond.Broadcast()
	s.mu.Unlock()
	// The response direction is finished; pending messages stay in memory for
	// Receive to drain (protocol.md §5.5).
	s.stopReader()
	return false
}

// closeByTransport ends the stream because its Transport is closing. The pool
// subscription stays alive until every stream releases its route, so an
// opening call can still receive an in-flight ready and cancel the server
// within the protocol.md §10.5 grace period. Calls already past the opening
// handshake publish cancel and release immediately.
func (s *clientStream) closeByTransport(err error) {
	s.stopStream(err, true)
}

// abort stops the stream because of a local failure and discards messages that
// have not been delivered yet. It is reserved for connection or pool/queue
// failures, keepalive expiry, and protocol violations, not caller cancellation
// or an explicit Transport stop; abort therefore releases local resources
// immediately and does not enter the opening grace period of protocol.md
// §10.5.
func (s *clientStream) abort(err error) {
	s.stopStream(err, false)
}

// stopStream is the shared termination path for abort and closeByTransport.
// openingGrace lets a locally canceled opening stream keep its route and
// cleanup ownership with stopInOpening. The caller must not hold mu.
func (s *clientStream) stopStream(err error, openingGrace bool) {
	final := contextError(err)
	s.mu.Lock()
	if !s.terminateLocked(final) {
		opened, ready, peerEnded := s.opened, s.ready, s.peerEnded
		s.mu.Unlock()
		if openingGrace && opened && !ready && !peerEnded {
			// The stream is already terminal, possibly inside an earlier
			// opening grace period. Keep that window alive for a late ready
			// instead of releasing the route early.
			s.stopInOpening()
			return
		}
		// A stream can already be terminal while it is still releasing, for
		// example a cancel during the opening grace window. Release it now so
		// abort callers such as Shutdown do not wait out the grace period; an
		// abort intentionally ends that grace.
		s.cleanup()
		return
	}
	if isProtocolViolation(final) {
		s.protocolErrors++
	}
	opened, ready, peerEnded := s.opened, s.ready, s.peerEnded
	s.cond.Broadcast()
	s.mu.Unlock()
	if isProtocolFailure(final) {
		s.opts.logProtocolError(s.streamID, s.spec.Procedure, s.subject, final)
	}
	if openingGrace && opened && !ready && !peerEnded {
		s.stopInOpening()
		return
	}
	if opened && ready {
		s.publishCancel()
	}
	s.cleanup()
}

// abortPanic ends the stream after a panic in user-supplied codec or
// compressor code. The panic still propagates; this only moves the stream to a
// terminal state and releases its local resources at once, like abort rather
// than the opening-phase cancellation grace path. It deliberately skips abort:
// a user hook panic is not a protocol violation, so it neither counts in
// ProtocolErrors nor logs.
func (s *clientStream) abortPanic() {
	final := errorf(connect.CodeInternal, "panic in client codec")
	s.mu.Lock()
	// receiveSingle marks cardinalityDone before decoding, so a panic inside
	// receiveOne never reaches rememberSingleErr. Record the sticky failure
	// here for a client-streaming Receive; unary streams keep reporting io.EOF
	// after a failed Receive (ADR-025).
	if s.spec.StreamType == connect.StreamTypeClient && s.singleErr == nil {
		s.singleErr = final
	}
	if !s.terminateLocked(final) {
		s.mu.Unlock()
		s.cleanup()
		return
	}
	opened, ready := s.opened, s.ready
	s.cond.Broadcast()
	s.mu.Unlock()
	if opened && ready {
		s.publishCancel()
	}
	s.cleanup()
}

// watchContext wakes blocked calls when the RPC context ends.
func (s *clientStream) watchContext() {
	select {
	case <-s.ctx.Done():
	case <-s.finished:
		return
	}
	s.onContextDone()
}

// onContextDone stops the stream and, when needed, sends cancel.
func (s *clientStream) onContextDone() {
	ctxErr := s.ctx.Err()
	s.mu.Lock()
	if !s.terminateLocked(contextError(ctxErr)) {
		s.mu.Unlock()
		return
	}
	opened, ready := s.opened, s.ready
	s.cond.Broadcast()
	s.mu.Unlock()

	if opened && !ready {
		// The handshake is still open, so there is nothing to cancel yet. Keep
		// the response route for the grace period instead of leaving the
		// handler to run until its keepalive timeout.
		s.stopInOpening()
		return
	}
	if opened {
		s.publishCancel()
	}
	s.cleanup()
}

// stopInOpening handles a local termination that happens before the server has
// answered ready. protocol.md §10.5 requires the client to keep its route for
// a short grace period: a ready that is already in flight can then still be
// answered with cancel, and the handler stops immediately instead of waiting
// for its keepalive timeout. The grace runs in the background so neither Close
// nor the context watcher blocks on it.
//
// The concurrency slot is returned at once, before the grace starts. The route
// is what the grace period protects, and holding a slot for it would let a
// caller that immediately opens another call be rejected as
// ResourceExhausted even though nothing is in flight. A blocked Receive that
// observes the terminal state delegates here instead of calling cleanup.
func (s *clientStream) stopInOpening() {
	s.openingStopOnce.Do(func() {
		s.releaseSlot()
		go func() {
			timer := time.NewTimer(s.openingGracePeriod())
			defer timer.Stop()
			select {
			case <-s.settled:
			case <-timer.C:
			}
			// publishCancel is a no-op unless ready arrived and no end did.
			s.publishCancel()
			s.cleanup()
		}()
	})
}

// openingGracePeriod returns how long a cancel during the opening handshake
// keeps its pool route: min(keepalive interval, 5s).
func (s *clientStream) openingGracePeriod() time.Duration {
	grace := s.opts.keepaliveInterval
	if grace <= 0 || grace > maxOpeningGracePeriod {
		grace = maxOpeningGracePeriod
	}
	return grace
}

// settle closes the channel that marks ready or the end of the handshake.
func (s *clientStream) settle() {
	s.settledOnce.Do(func() { close(s.settled) })
}

// stopReader stops the reader and drops the stream's keepalive entry. The pool
// subscription is shared, so there is nothing per-stream to unsubscribe. It
// does not cancel the stream context, which Receive still needs while it drains
// pending messages.
func (s *clientStream) stopReader() {
	s.finishOnce.Do(func() {
		unregisterKeepalive(s.keepalive)
		s.settle()
		close(s.finished)
	})
}

// cleanup releases every local resource exactly once. Until arm has run, the
// request is only recorded: the constructor may still be starting the reader
// or registering the keepalive entry, and releasing early would leak them.
func (s *clientStream) cleanup() {
	s.mu.Lock()
	if !s.armed {
		s.cleanupPending = true
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	claimed := false
	s.cleanupOnce.Do(func() {
		claimed = true
		s.cancel()
		s.stopReader()
		s.releaseSlot()
		s.detach()
	})
	if !claimed {
		return
	}
	// StreamEnded runs after cleanupOnce completed, not inside it: the callback
	// may call Close, which re-enters cleanup, and sync.Once is not reentrant.
	if s.opts.wantsStreamEnded() {
		outcome := s.outcome()
		info := s.metricsEndInfo()
		info.ReconnectFailure = reconnectFailure(s.conn, outcome)
		s.opts.streamEnded(info, outcome)
	}
}

// releaseSlot returns this stream's transport concurrency slot at most once.
func (s *clientStream) releaseSlot() { s.slotOnce.Do(s.transport.releaseSlot) }

// detach removes this stream from the transport's live set at most once.
func (s *clientStream) detach() { s.detachOnce.Do(func() { s.transport.detach(s) }) }

// arm enables cleanup and runs a release that was requested while the stream
// was still being constructed.
func (s *clientStream) arm() {
	s.mu.Lock()
	s.armed = true
	pending := s.cleanupPending
	s.mu.Unlock()
	if pending {
		s.cleanup()
	}
}

// metricsInfo is the immutable identity reported to Metrics callbacks.
func (s *clientStream) metricsInfo() StreamMetrics {
	return StreamMetrics{
		StreamID:      s.streamID,
		Procedure:     s.spec.Procedure,
		StreamType:    s.spec.StreamType,
		Subscriptions: s.transport.SubscriptionCount(),
		StartedAt:     s.startedAt,
	}
}

// metricsEndInfo adds the timing and buffered messages of a released stream.
// The termination paths drop the queue, so they snapshot it first; a clean end
// that left messages queued has no snapshot and reads the live queue instead.
func (s *clientStream) metricsEndInfo() StreamMetrics {
	s.mu.Lock()
	snapshot := endSnapshot{
		sendWait:       s.send.waited,
		dropped:        s.queue.dropped.Load(),
		openLatency:    s.openLatency,
		protocolErrors: s.protocolErrors,
		startedAt:      s.startedAt,
	}
	snapshot.pendingMessages, snapshot.pendingBytes = s.recv.countLocked()
	s.mu.Unlock()
	return snapshot.apply(s.metricsInfo())
}

// outcome is the terminal error reported to Metrics. It is nil for a clean end,
// the terminal error otherwise, and Unknown for a stream released before it
// reached any terminal state.
func (s *clientStream) outcome() *connect.Error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case !s.terminal:
		return errorf(connect.CodeUnknown, "stream closed before it terminated")
	case s.terminalErr == nil:
		return nil
	default:
		return connectErrorOf(s.terminalErr)
	}
}

// keepaliveActivity reports how long ago this side last published and last
// received a frame.
func (s *clientStream) keepaliveActivity() (sent, seen time.Duration) {
	return s.clock.load()
}

// keepaliveIdle is disabled on the client: WithStreamIdleTimeout is a server
// bound, and a Transport never schedules an idle check, so this method is
// never called by design.
func (s *clientStream) keepaliveIdle() (time.Duration, bool) {
	return 0, false
}

// keepaliveIdleExpired is never called for a client stream by design: the
// client registers on a loop created without an idle bound. It exists only to
// satisfy keepalivePeer.
func (s *clientStream) keepaliveIdleExpired() {}

// sendKeepalivePing publishes one ping frame. Until ready, open is the only
// frame the client may publish (protocol.md §4.1 rule 6), so the send clock
// advances without a frame and pinging starts once the handshake completes.
//
// A stream that holds the send lock is busy, so the ping is deferred instead of
// queued behind the sender: one slow stream must not delay every other stream's
// keepalive. The loop retries soon, and the sender's own frame normally
// refreshes the clock before that retry.
func (s *clientStream) sendKeepalivePing() error {
	if !s.mu.TryLock() {
		return errPingDeferred
	}
	defer s.mu.Unlock()
	if s.terminal || !s.opened || !s.ready {
		s.clock.markSent()
		return nil
	}
	frame := newFrame(framePing)
	s.recv.stampConsumedLocked(frame)
	return s.publishLocked(frame, nil)
}

// keepaliveExpired stops the stream because the server stayed silent for the
// whole timeout (protocol.md §9). The failure is sticky and is not io.EOF:
// a missing peer must not look like a clean end.
func (s *clientStream) keepaliveExpired() {
	s.abort(errorf(
		connect.CodeUnavailable,
		"server sent no frame for %v",
		s.opts.keepaliveTimeout,
	))
}

// recordSendLocked records byte counts for the most recent Send.
func (s *clientStream) recordSendLocked(stats connect.MessageStats) {
	if s.info != nil {
		s.info.SendStats = stats
	}
}

// encode marshals and optionally compresses one request message.
func (s *clientStream) encode(buffer *bytes.Buffer, msg any) ([]byte, connect.MessageStats, error) {
	defer recoverClientPanic(s)
	return encodeMessageInto(
		s.ctx,
		buffer,
		s.codec,
		s.compressor,
		s.opts.compressMinBytes,
		s.opts.sendMaxBytes,
		msg,
	)
}

// decodeMessage decompresses and size-checks one response message.
func (s *clientStream) decodeMessage(message streamMessage) (streamMessage, error) {
	defer recoverClientPanic(s)
	return decompressMessage(message, s.decompressor, s.responseCoding, s.opts.readMaxBytes)
}

// unmarshalMessage decodes one response message and records its size. The codec
// sees callerCtx, not ctx: a clean end releases the stream (and cancels ctx)
// while the messages received before it are still queued for Receive, and a
// codec that honors cancellation would otherwise reject data that already
// arrived.
func (s *clientStream) unmarshalMessage(message streamMessage, msg any) error {
	defer recoverClientPanic(s)
	reader := acquireUnmarshalReader(message.data)
	defer releaseUnmarshalReader(reader)
	if err := s.codec.UnmarshalRead(s.callerCtx, reader, msg); err != nil {
		return errorf(connect.CodeInvalidArgument, "unmarshal message: %v", err).WithCause(err)
	}
	if s.info != nil {
		s.info.ReceiveStats = connect.MessageStats{
			Size:           message.size,
			CompressedSize: message.compressedSize,
		}
	}
	return nil
}
