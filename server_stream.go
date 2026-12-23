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
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
)

// serverStream is the server side of one RPC. It implements connect.ServerStream
// on top of the two NATS subjects of the session.
//
// One goroutine reads the request inbox and records what happened; the handler
// goroutine calls Receive and Send. All shared state is guarded by mu, and cond
// wakes a goroutine waiting for a message, for credit, or for the request
// direction to end.
//
// Receive blocks until a request message is available, the request direction
// ends (io.EOF), the call terminates (the terminating error), or ctx expires.
// Send blocks while the client's window is full, and returns io.EOF once the
// stream has ended.
type serverStream struct {
	service *Service
	conn    *nats.Conn
	opts    *options
	spec    connect.Spec
	info    *connect.CallInfo

	codec        connect.Codec
	compressor   connect.Compressor
	decompressor connect.Compressor

	streamID      string
	routeToken    string
	subject       string
	reqInbox      string
	respInbox     string
	singleRequest bool

	// Timing reported through [StreamMetrics]. startedAt is immutable after
	// construction; openLatency is guarded by mu, and the accumulated send wait
	// lives on the send direction.
	startedAt   time.Time
	openLatency time.Duration

	ctx    context.Context
	cancel context.CancelFunc

	// queue carries the request-inbox frames routed to this call. The pool
	// demux delivers without blocking, so a slow consumer fails this call
	// rather than the whole transport.
	queue *frameQueue
	// lateFrames counts frames that arrived after the end frame was published
	// or after termination was claimed. They are dropped without touching the
	// pending counts, the receive window, or any other metric.
	lateFrames atomic.Int64
	// publishFailures counts failed control-frame (headers, end) publish
	// attempts. A failed end in a termination path may be retried by finalize,
	// and a second failure counts again. The call still ends; the count and the
	// log record explain why the peer saw no terminal frame.
	publishFailures atomic.Int64

	mu   sync.Mutex
	cond *sync.Cond

	// Request direction: rxEOF and rxCardinalityDone are the direction's state;
	// the queue, the byte budget, the sequence gate and the window live in recv.
	rxEOF             bool
	rxCardinalityDone bool

	// Response direction: the flush and end flags; the peer's window, the
	// committed sequence and the stall timer live in send.
	headersFlushed bool
	endSent        bool
	endErr         *connect.Error

	recv recvFlow
	send sendFlow

	// Termination. terminating is sticky and explains why the stream stopped;
	// aborted means the peer is gone (cancel, deadline, shutdown, keepalive) so
	// no end frame may be sent.
	terminating error
	aborted     bool
	// finished reports that finalize has made its terminal decision and is
	// releasing the stream. watchContext must then leave the state alone: the
	// cancel in cleanup is bookkeeping, not a reason to overwrite the outcome
	// with Canceled when the end frame could not be published. Late abort,
	// timeout, keepalive, and inbound paths observe finished too, so none of
	// them can publish another end frame or change the publish-failure count
	// after the terminal decision.
	finished bool
	// protocolErrors counts the local violations that terminated this stream.
	protocolErrors int

	finishOnce  sync.Once
	cleanupOnce sync.Once

	// clock feeds the shared keepalive loop; keepalive is this stream's
	// reservation in it. progress records the last frame that advanced the
	// call: inbound data or credit, and outbound data. Pings touch neither, so a
	// peer that only keeps the connection alive still counts as idle.
	clock     activityClock
	progress  activityClock
	keepalive *keepaliveEntry
}

// newServerStream builds the stream for a validated open frame. The message
// embedded in the open frame, if any, is queued raw: its decompression, size
// check, and unmarshaling happen in Receive on the handler goroutine.
func newServerStream(
	service *Service,
	req *openRequest,
	spec connect.Spec,
	singleRequest bool,
	requestCoding, responseCoding string,
	subject, respInbox, routeToken, reqInbox string,
) *serverStream {
	var (
		ctx    context.Context
		cancel context.CancelFunc
	)
	// The handler sees the tighter of the client's deadline and the service's
	// own cap, so a hung call cannot outlive WithMaxCallDuration even when the
	// client asked for more or set no deadline at all.
	timeout := effectiveCallTimeout(req.timeout, service.opts.maxCallDuration)
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(context.Background(), timeout)
	} else {
		ctx, cancel = context.WithCancel(context.Background())
	}
	startSeq := int64(1)
	if req.hasMessage {
		// The embedded message occupies sequence 1, so the next stand-alone msg
		// frame must be 2.
		startSeq = 2
	}
	stream := &serverStream{
		service:       service,
		conn:          service.conn,
		opts:          service.opts,
		spec:          spec,
		startedAt:     time.Now(),
		codec:         service.opts.codec(req.codec),
		compressor:    service.opts.compressor(responseCoding),
		decompressor:  service.opts.compressor(requestCoding),
		streamID:      req.streamID,
		routeToken:    routeToken,
		subject:       subject,
		reqInbox:      reqInbox,
		respInbox:     respInbox,
		singleRequest: singleRequest,
		ctx:           ctx,
		cancel:        cancel,
		queue:         newFrameQueue(serverQueueCapacity(service.opts)),
		recv:          newRecvFlow(service.opts.window, service.opts.streamMaxBytes, startSeq),
		send:          newSendFlow(req.window),
	}
	stream.cond = sync.NewCond(&stream.mu)
	if req.hasMessage {
		// The embedded message is already accounted for: one message, one window
		// slot, its payload bytes.
		stream.recv.seedLocked(req.payload, req.compressed)
		if singleRequest {
			// A unary or server-streaming request ends at its first message:
			// no close-send is required, and any further msg frame is a
			// cardinality violation the reader reports.
			stream.rxEOF = true
		}
	}
	stream.info = &connect.CallInfo{
		Spec:             spec,
		Protocol:         ProtocolName,
		Codec:            req.codec,
		RequestEncoding:  requestCoding,
		ResponseEncoding: responseCoding,
		TransportInfo: &ServerInfo{
			Subject:         subject,
			RequestSubject:  reqInbox,
			ResponseSubject: respInbox,
			StreamID:        req.streamID,
			QueueGroup:      service.queueGroups[req.service],
		},
	}
	for key, values := range req.requestHeader.All() {
		stream.info.RequestHeader().SetValues(key, append([]string(nil), values...))
	}
	stream.clock.start(stream.startedAt)
	stream.progress.start(stream.startedAt)
	return stream
}

// serverQueueCapacity is the per-call queue size. The window bounds msg frames,
// and controlSlack reserves room for close-send, cancel, credit, and ping so a
// full data window cannot starve them. With no window, the configured read
// buffer is the data capacity.
func serverQueueCapacity(opts *options) int {
	if opts.window == 0 {
		return opts.readBuffer + controlSlack
	}
	return opts.window + controlSlack
}

// run publishes ready and serves the call. The route is registered before this
// goroutine starts, so a client that publishes after ready always finds it.
func (s *serverStream) run() {
	defer s.service.finish(s)
	// cleanup is idempotent: finalize normally calls it, and this unconditional
	// defer keeps an unexpected exit or panic from leaking the route, keepalive
	// entry, and call context before finish removes the stream.
	defer s.cleanup()

	if err := s.sendReady(); err != nil {
		s.cleanup()
		return
	}
	s.markReady()
	// Register after ready: the server must not ping before its first frame
	// (protocol.md §4.1 rule 6 and §9).
	s.keepalive = s.service.keepalive.register(s)

	go s.watchContext()
	go s.readLoop()

	s.finalize(s.callServer())
}

// callServer runs the handler and converts a panic into CodeInternal. A NATS
// callback has no net/http recovery layer, so an unhandled panic here would
// take down the process. The panic value is logged locally and never sent.
func (s *serverStream) callServer() (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			s.opts.logPanic(s.streamID, s.spec.Procedure, s.subject, recovered, debug.Stack())
			err = errorf(connect.CodeInternal, "panic in server")
		}
	}()
	return s.service.server.Call(s.ctx, s.spec.Procedure, s.info, s)
}

// watchContext wakes blocked Send and Receive calls when the call context ends.
// A deadline that the client sent as Connect-Timeout-Ms ends the RPC with an
// end frame (the peer is alive); peer cancellation and keepalive expiry stay
// abortive and publish nothing.
func (s *serverStream) watchContext() {
	<-s.ctx.Done()
	if errors.Is(s.ctx.Err(), context.DeadlineExceeded) {
		s.timeout()
		return
	}
	s.mu.Lock()
	if !s.finished && !s.endSent && s.terminating == nil {
		s.terminating = s.ctx.Err()
		s.aborted = true
	}
	s.cond.Broadcast()
	s.mu.Unlock()
}

// timeout finishes the call because the deadline the client asked for expired.
// The end frame tells the client why even if it does not enforce the deadline
// locally; the handler's blocked calls report the context error.
func (s *serverStream) timeout() {
	s.mu.Lock()
	if s.finished || s.endSent || s.terminating != nil {
		s.mu.Unlock()
		return
	}
	s.terminating = context.DeadlineExceeded
	publishErr := s.publishEndLocked(errorf(connect.CodeDeadlineExceeded, "call deadline expired"), nil)
	s.countControlPublishFailure(publishErr)
	s.cond.Broadcast()
	s.mu.Unlock()
	s.logControlPublishFailure("end", publishErr)
}

// readLoop consumes the per-call request queue. It keeps running while the
// handler works, so credit, cancel, and keepalives are handled even when the
// handler never calls Receive.
func (s *serverStream) readLoop() {
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-s.queue.overflow:
			s.terminate(errorf(
				connect.CodeDataLoss,
				"request queue overflowed: the peer sent faster than the handler drained",
			))
			return
		case msg := <-s.queue.frames:
			if !s.handleInbound(msg) {
				return
			}
		}
	}
}

// deliver routes one pool message to this call without blocking. A full queue
// marks the call for DataLoss; the pool and every other call keep working.
func (s *serverStream) deliver(msg *nats.Msg) { s.queue.deliver(msg) }

// handleInbound processes one frame from the request inbox and reports whether
// the reader should keep going.
func (s *serverStream) handleInbound(msg *nats.Msg) bool {
	s.clock.markSeen()
	// A frame that arrives after the end frame was published, or after another
	// path claimed termination, belongs to a finished call. Processing it could
	// still move the receive window or the pending-bytes check for a call that
	// will never read again, so it is dropped before any of those touch it.
	if s.late() {
		s.lateFrames.Add(1)
		return false
	}
	var inbound frame
	if err := parseFrameInto(&inbound, msg.Header, msg.Data); err != nil {
		s.terminate(err)
		return false
	}
	if err := checkHeaderBytes(inbound.header, s.opts.headerMaxBytes); err != nil {
		s.terminate(err)
		return false
	}
	// Connect-Consumed may ride on any frame, not only on credit (protocol.md
	// §8.3), so merge it before dispatching by kind.
	advanced := false
	if consumed, ok, err := consumedOf(&inbound); err != nil {
		s.terminate(err)
		return false
	} else if ok {
		advanced, err = s.mergeConsumed(consumed)
		if err != nil {
			s.terminate(err)
			return false
		}
	}
	switch inbound.kind {
	case frameMsg:
		// A data frame is the primary sign of progress.
		s.progress.markSeen()
		return s.handleInboundMsg(&inbound)
	case frameCloseSend:
		s.mu.Lock()
		if s.terminating == nil {
			s.rxEOF = true
			s.cond.Broadcast()
		}
		s.mu.Unlock()
		return true
	case frameCancel:
		s.peerCanceled()
		return false
	case frameCredit:
		// The value was merged above; a credit frame without the header is a
		// protocol error.
		if _, ok, _ := consumedOf(&inbound); !ok {
			s.terminate(errorf(connect.CodeInternal, "frame credit: missing %s header", headerConsumed))
			return false
		}
		// Credit is the only progress a long server-streaming call produces:
		// the client consumes responses and returns window. Repeating the same
		// cumulative value is not progress, though: otherwise a peer that keeps
		// restating consumed would never be reaped by WithStreamIdleTimeout.
		if advanced {
			s.progress.markSeen()
		}
		return true
	case framePing:
		// A ping only proves the peer is alive; the shared keepalive loop in
		// keepalive.go owns that judgement. It deliberately does not refresh
		// progress: a client that only pings must still be reaped by
		// WithStreamIdleTimeout.
		return true
	default:
		s.terminate(errorf(connect.CodeInternal, "unexpected %s frame on the request inbox", inbound.kind))
		return false
	}
}

// late reports whether the call already published its end frame, made its
// terminal decision, or is terminating. The check is the gate for every
// inbound frame, so a late frame cannot alter a call that is already over.
func (s *serverStream) late() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.finished || s.endSent || s.terminating != nil
}

// mergeConsumed advances the send window from a Connect-Consumed value and
// wakes a Send that is waiting for room. Credits are cumulative, so duplicate
// and out-of-order values are harmless; the return value reports whether this
// value moved the window, which is what the idle bound treats as progress. A
// value beyond the messages this side published is a protocol violation.
func (s *serverStream) mergeConsumed(consumed int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	advanced, err := s.send.recordConsumed(consumed)
	if err != nil {
		return false, err
	}
	if advanced {
		s.cond.Broadcast()
	}
	return advanced, nil
}

// handleInboundMsg validates and queues one request message.
func (s *serverStream) handleInboundMsg(frame *frame) bool {
	seq, err := validateMsg(frame)
	if err != nil {
		s.terminate(err)
		return false
	}
	compressed, err := frame.isCompressed(s.requestCoding())
	if err != nil {
		s.terminate(err)
		return false
	}

	s.mu.Lock()
	if s.terminating != nil {
		s.mu.Unlock()
		return false
	}
	if s.rxEOF {
		code := connect.CodeInternal
		message := "msg frame received after the request direction ended"
		if s.singleRequest {
			// A single-request RPC whose client sent a second message is a
			// cardinality violation; connect reports it as Unimplemented.
			code = connect.CodeUnimplemented
			message = "unary request has multiple messages"
		}
		s.mu.Unlock()
		s.terminate(errorf(code, "%s", message))
		return false
	}
	// Decompression and unmarshaling happen in Receive, so the reader stays
	// responsive while the handler is busy.
	if err := s.recv.admitLocked(seq, frame.payload, compressed); err != nil {
		s.mu.Unlock()
		s.terminate(err)
		return false
	}
	if s.singleRequest {
		// A unary or server-streaming request ends at its first message; the
		// close-send that follows is redundant and must not block Receive.
		s.rxEOF = true
	}
	s.cond.Broadcast()
	s.mu.Unlock()
	return true
}

// Receive reads the next request message into msg.
//
// For a single-request RPC (unary or server-streaming) it also enforces the
// request cardinality, exactly as connecthttp does: no message reports
// CodeUnimplemented, and an extra message reports CodeUnimplemented. For a
// streaming request it returns io.EOF once the request direction ends.
func (s *serverStream) Receive(msg any) error {
	if !s.singleRequest {
		return s.receiveOne(msg)
	}
	if s.rxEnded() {
		return io.EOF
	}
	s.markRxEnded()
	if err := s.receiveOne(msg); err != nil {
		if errors.Is(err, io.EOF) {
			return errorf(connect.CodeUnimplemented, "unary request has zero messages")
		}
		return err
	}
	if err := s.receiveOne(msg); err == nil {
		return errorf(connect.CodeUnimplemented, "unary request has multiple messages")
	} else if !errors.Is(err, io.EOF) {
		return err
	}
	return nil
}

// rxEnded reports whether the cardinality check already ran.
func (s *serverStream) rxEnded() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.rxCardinalityDone
}

func (s *serverStream) markRxEnded() {
	s.mu.Lock()
	s.rxCardinalityDone = true
	s.mu.Unlock()
}

// receiveOne reads a single request message, blocking until one is available or
// the direction ends.
func (s *serverStream) receiveOne(msg any) error {
	s.mu.Lock()
	for {
		if s.terminating != nil {
			err := s.terminating
			s.mu.Unlock()
			return err
		}
		if s.recv.queuedLocked() > 0 {
			message, credit, due := s.recv.popLocked()
			s.mu.Unlock()
			if due {
				s.sendCredit(credit)
			}
			decoded, err := s.decodeMessage(message)
			if err != nil {
				return err
			}
			return s.unmarshalMessage(decoded, msg)
		}
		if s.rxEOF {
			s.mu.Unlock()
			return io.EOF
		}
		if err := s.ctx.Err(); err != nil {
			s.mu.Unlock()
			return err
		}
		s.cond.Wait()
	}
}

// SendHeaders flushes the response headers without sending a message. The first
// Send does this implicitly. It blocks while the stream is not yet writable and
// returns io.EOF once the call has ended.
func (s *serverStream) SendHeaders() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.headersFlushed {
		return nil
	}
	if err := s.writeBlockerLocked(); err != nil {
		return err
	}
	return s.flushHeadersLocked()
}

// flushHeadersLocked publishes the buffered response headers exactly once. The
// caller must hold mu.
func (s *serverStream) flushHeadersLocked() error {
	if s.headersFlushed {
		return nil
	}
	frame := newFrame(frameHeaders)
	if err := encodeMetadata(s.info.ResponseHeader(), headerResponsePrefix, frame.header); err != nil {
		return errorf(connect.CodeInternal, "%v", err)
	}
	if err := s.publishLocked(s.respInbox, frame, nil); err != nil {
		return err
	}
	s.headersFlushed = true
	return nil
}

// Send publishes msg as the next response message. It blocks while the client's
// receive window is full, and returns io.EOF once the call has ended. With
// WithSendStallTimeout set, a full window that stays full for the whole timeout
// returns CodeResourceExhausted instead of blocking the handler forever.
func (s *serverStream) Send(msg any) error {
	buffer := acquireEncodeBuffer()
	defer releaseEncodeBuffer(buffer)
	payload, stats, err := s.marshalMessage(buffer, msg)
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
func (s *serverStream) sendLocked(payload []byte, stats connect.MessageStats) error {
	if err := s.writeBlockerLocked(); err != nil {
		return err
	}
	creditReported := false
	for !s.send.canSend() {
		if err := s.writeBlockerLocked(); err != nil {
			s.send.stall.resetLocked()
			return err
		}
		if !creditReported {
			creditReported = true
			// Report the wait while it is happening, with mu released so the
			// callback can touch the stream without deadlocking.
			s.mu.Unlock()
			s.opts.creditBlocked(s.metricsInfo())
			s.mu.Lock()
			continue
		}
		if err := s.send.waitCreditLocked(&s.mu, s.cond, s.opts.sendStallTimeout, "client"); err != nil {
			return err
		}
	}
	s.send.stall.resetLocked()
	frame := newFrame(frameMsg)
	next := s.send.nextSeqLocked()
	setHeaderInt(frame.header, headerSeq, next)
	flushHeaders := false
	if !s.headersFlushed {
		if err := encodeMetadata(s.info.ResponseHeader(), headerResponsePrefix, frame.header); err != nil {
			return errorf(connect.CodeInternal, "%v", err)
		}
		flushHeaders = true
	}
	if stats.CompressedSize > 0 {
		setHeaderBool(frame.header, headerCompressed, true)
	}
	if err := s.publishLocked(s.respInbox, frame, payload); err != nil {
		return err
	}
	// Commit the sequence and the header flush only after the frame reached the
	// wire, so a failed publish leaves both for the retry.
	s.send.commitLocked(next)
	// A published response is progress too. With an unlimited window the client
	// never returns credit, so without this a busy server-streaming call would
	// look idle to WithStreamIdleTimeout.
	s.progress.markSent()
	if flushHeaders {
		s.headersFlushed = true
	}
	s.info.SendStats = stats
	return nil
}

// writeBlockerLocked reports why the response direction cannot accept a write
// yet, or nil when it can. The caller must hold mu.
func (s *serverStream) writeBlockerLocked() error {
	// The abort reason is more useful than io.EOF when both apply: a handler
	// blocked in Send should learn that the call was canceled, not just that
	// the direction closed.
	if s.terminating != nil {
		return s.terminating
	}
	if s.endSent {
		return io.EOF
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}
	return nil
}

// sendReady publishes the first server-to-client frame.
func (s *serverStream) sendReady() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	frame := newFrame(frameReady)
	setHeaderValue(frame.header, headerProtocolVersion, protocolVersionValue)
	setHeaderValue(frame.header, headerCodec, s.opts.codecValue(s.info.Codec))
	setHeaderValue(frame.header, headerContentEncoding, s.opts.codingValue(s.info.ResponseEncoding))
	setHeaderInt(frame.header, headerWindow, int64(s.recv.limit))
	setHeader(frame.header, headerRequestSubject, s.reqInbox)
	return s.publishLocked(s.respInbox, frame, nil)
}

// markReady records the handshake latency and reports it, outside the stream
// lock, to the optional StreamReady callback.
func (s *serverStream) markReady() {
	s.mu.Lock()
	s.openLatency = time.Since(s.startedAt)
	latency := s.openLatency
	s.mu.Unlock()
	s.opts.streamReady(s.metricsInfo(), latency)
}

// sendCredit publishes a stand-alone credit frame. The value is recorded as
// advertised only after the publish succeeds: on failure the credit stays
// outstanding and the next outbound frame or keepalive ping carries it again.
func (s *serverStream) sendCredit(consumed int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.endSent {
		return
	}
	frame := newFrame(frameCredit)
	setHeaderInt(frame.header, headerConsumed, consumed)
	if err := s.publishRawLocked(s.respInbox, frame, nil); err != nil {
		return
	}
	s.recv.markCredited(consumed)
}

// publishLocked publishes a frame and piggybacks the receive credit that has
// not been advertised yet (protocol.md §8.3). The value is recorded only after
// the publish succeeds. The caller must hold mu.
func (s *serverStream) publishLocked(subject string, frame *frame, payload []byte) error {
	credit, piggyback := s.recv.stampOutstandingCredit(frame)
	if err := s.publishRawLocked(subject, frame, payload); err != nil {
		return err
	}
	if piggyback {
		s.recv.markCredited(credit)
	}
	return nil
}

// publishRawLocked publishes a frame exactly as built. Nothing may follow the
// end frame, so a publish after termination reports io.EOF. The caller must
// hold mu.
func (s *serverStream) publishRawLocked(subject string, frame *frame, payload []byte) error {
	if s.endSent {
		return io.EOF
	}
	err := s.conn.PublishMsg(&nats.Msg{
		Subject: subject,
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

// terminate stops the stream because of a protocol or transport failure. The
// handler context is canceled, blocked Send and Receive calls report the
// failure, and finalize reports it to the peer in the end frame. Setting the
// reason before canceling keeps watchContext from mistaking the failure for a
// silent abort.
func (s *serverStream) terminate(err error) {
	s.mu.Lock()
	switched := !s.finished && s.terminating == nil && !s.endSent
	if switched {
		s.terminating = connectErrorOf(err)
		if isProtocolViolation(err) {
			s.protocolErrors++
		}
		s.cancel()
		s.cond.Broadcast()
	}
	s.mu.Unlock()
	if switched {
		s.opts.logProtocolError(s.streamID, s.spec.Procedure, s.subject, err)
	}
}

// peerCanceled records that the client abandoned the call. No end frame is
// sent: the client is gone.
func (s *serverStream) peerCanceled() {
	s.mu.Lock()
	if !s.finished && s.terminating == nil && !s.endSent {
		s.terminating = context.Canceled
		s.aborted = true
		s.cancel()
		s.cond.Broadcast()
	}
	s.mu.Unlock()
}

// abortWith ends an in-flight call from the server side, as Shutdown does. The
// handler context is canceled and a Send from the handler reports the abort
// reason (for example Unavailable); only a normal end frame makes it io.EOF.
//
// A stream that already chose a terminal reason keeps it: a peer cancel, a
// deadline, keepalive expiry, a protocol error, or an earlier abort owns the
// outcome and, for an abort, has already published (or deliberately withheld)
// the end frame. Publishing Unavailable here would both add a frame after a
// cancel and overwrite the code the caller sees in Metrics.
func (s *serverStream) abortWith(err *connect.Error) {
	s.mu.Lock()
	if s.finished || s.endSent || s.terminating != nil {
		s.mu.Unlock()
		return
	}
	s.terminating = err
	publishErr := s.publishEndLocked(err, nil)
	s.countControlPublishFailure(publishErr)
	s.cancel()
	s.cond.Broadcast()
	s.mu.Unlock()
	s.logControlPublishFailure("end", publishErr)
}

// finalize publishes the end frame exactly once and tears the stream down.
func (s *serverStream) finalize(handlerErr error) {
	s.finishOnce.Do(func() {
		// The handler has returned, so its trailers are final. Filtering them
		// here lets each drop be logged after the lock is released.
		trailer, dropped := representableTrailer(s.info.ResponseTrailer())
		s.mu.Lock()
		var headerErr, endErr error
		attemptedEnd := false
		if !s.aborted && !s.endSent {
			final := scrubHandlerError(handlerErr)
			if s.terminating != nil {
				if protocolErr, ok := errors.AsType[*connect.Error](s.terminating); ok {
					final = protocolErr
				}
			}
			// A handler that never sent anything may still have set response
			// headers; they travel in a headers frame before the end frame,
			// since end carries only the trailers (protocol.md §5).
			if !s.headersFlushed && s.info.ResponseHeader().Len() > 0 {
				headerErr = s.flushHeadersLocked()
			}
			endErr = s.publishEndLocked(final, trailer)
			attemptedEnd = true
		}
		s.countControlPublishFailure(headerErr)
		s.countControlPublishFailure(endErr)
		// Claim the terminal state before cleanup cancels the context, so
		// watchContext cannot relabel a failed end publish as Canceled. The
		// failure counts are taken under mu before finished becomes visible,
		// so a late abort or timeout sees finished and adds nothing.
		s.finished = true
		s.mu.Unlock()
		if attemptedEnd {
			for _, entry := range dropped {
				s.opts.logDroppedMetadata(s.streamID, s.spec.Procedure, "trailer", entry.name, entry.reason)
			}
		}
		s.logControlPublishFailure("headers", headerErr)
		s.logControlPublishFailure("end", endErr)
		s.cleanup()
	})
}

// countControlPublishFailure records a headers or end frame that never reached
// the peer, including an end frame that still failed after the single
// ErrMaxPayload retry in publishEndLocked. Callers count while holding mu, and
// finalize counts before it sets finished; every later termination path leaves
// a finished stream alone. StreamEnded therefore cannot snapshot a stale or
// post-release count. The call is over either way, so the failure is counted
// rather than returned.
func (s *serverStream) countControlPublishFailure(err error) {
	if err != nil {
		s.publishFailures.Add(1)
	}
}

// logControlPublishFailure writes the warning for a control frame that never
// reached the peer. It runs outside mu, like the rest of the logging path.
func (s *serverStream) logControlPublishFailure(kind string, err error) {
	if err == nil {
		return
	}
	s.opts.logControlPublishFailure(s.streamID, s.spec.Procedure, kind, err)
}

// publishEndLocked publishes the terminal frame.
func (s *serverStream) publishEndLocked(err *connect.Error, trailer *connect.Header) error {
	payload, encodeErr := encodeEndStream(err, trailer, int(s.conn.MaxPayload()))
	if encodeErr != nil {
		payload = []byte(`{"error":{"code":"internal"}}`)
	}
	frame := newFrame(frameEnd)
	publishErr := s.publishRawLocked(s.respInbox, frame, payload)
	if errors.Is(publishErr, nats.ErrMaxPayload) {
		// encodeEndStream sizes the payload alone, but nats.go rejects on the
		// payload plus the serialized headers. The trailer is the only optional
		// part left, so retry once with the code-only payload: the caller can
		// still branch on the code instead of waiting for its deadline.
		publishErr = s.publishRawLocked(s.respInbox, frame, minimalEndPayload(err))
	}
	if publishErr == nil {
		s.endSent = true
		s.endErr = err
	}
	return publishErr
}

// cleanup releases the route and the call context exactly once. Removing the
// route first makes every later frame on the old request subject invisible.
func (s *serverStream) cleanup() {
	s.cleanupOnce.Do(func() {
		s.service.poolRoutes.Delete(s.routeToken)
		unregisterKeepalive(s.keepalive)
		s.cancel()
	})
}

// requestCoding returns the content coding of request payloads.
func (s *serverStream) requestCoding() string {
	return s.info.RequestEncoding
}

// keepaliveActivity reports how long ago this side last published and last
// received a frame.
func (s *serverStream) keepaliveActivity() (sent, seen time.Duration) {
	return s.clock.load()
}

// keepaliveIdle reports how long ago the call last made progress in either
// direction. It is enabled only when WithStreamIdleTimeout is set on the mounted
// service.
func (s *serverStream) keepaliveIdle() (progress time.Duration, ok bool) {
	if s.opts.streamIdleTimeout <= 0 {
		return 0, false
	}
	// Both halves are elapsed durations, so the larger stamp is the more recent
	// progress.
	sent, seen := s.progress.load()
	if seen > sent {
		return seen, true
	}
	return sent, true
}

// metricsInfo is the immutable identity reported to Metrics callbacks.
func (s *serverStream) metricsInfo() StreamMetrics {
	return StreamMetrics{
		StreamID:      s.streamID,
		Procedure:     s.spec.Procedure,
		StreamType:    s.spec.StreamType,
		Server:        true,
		Subscriptions: s.service.SubscriptionCount(),
		StartedAt:     s.startedAt,
	}
}

// metricsEndInfo adds the timing and requests that the handler left buffered.
// The stream has finished when finish calls this, so the queue is final.
func (s *serverStream) metricsEndInfo() StreamMetrics {
	s.mu.Lock()
	snapshot := endSnapshot{
		sendWait:       s.send.waited,
		dropped:        s.queue.dropped.Load(),
		openLatency:    s.openLatency,
		protocolErrors: s.protocolErrors,
		startedAt:      s.startedAt,
	}
	snapshot.pendingMessages, snapshot.pendingBytes = s.recv.countLocked()
	publishFailures := s.publishFailures.Load()
	s.mu.Unlock()
	info := snapshot.apply(s.metricsInfo())
	info.PublishFailures = saturateInt(publishFailures)
	return info
}

// outcome is the terminal error reported to Metrics: nil for a clean end, the
// published error for a failed call, and Unavailable for a stream that never got
// as far as writing an end frame.
func (s *serverStream) outcome() *connect.Error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.endSent:
		return s.endErr
	case s.terminating != nil:
		return contextError(s.terminating)
	default:
		return errorf(connect.CodeUnavailable, "stream closed before end")
	}
}

// sendKeepalivePing publishes one ping frame. After the end frame nothing may
// follow, so a ping for a stream that is already finished only advances the
// clock to keep the loop from retrying.
//
// A stream that holds the send lock is busy, so the ping is deferred instead of
// queued behind the sender: one slow stream must not delay every other stream's
// keepalive. The loop retries soon, and the sender's own frame normally
// refreshes the clock before that retry.
func (s *serverStream) sendKeepalivePing() error {
	if !s.mu.TryLock() {
		return errPingDeferred
	}
	defer s.mu.Unlock()
	if s.endSent {
		s.clock.markSent()
		return nil
	}
	frame := newFrame(framePing)
	s.recv.stampConsumedLocked(frame)
	return s.publishLocked(s.respInbox, frame, nil)
}

// keepaliveExpired releases the handler because the client stayed silent for
// the whole timeout (protocol.md §9). No end frame is sent: the peer is
// presumed dead, so publishing would only add traffic for nobody.
func (s *serverStream) keepaliveExpired() {
	s.mu.Lock()
	if !s.finished && !s.endSent && s.terminating == nil {
		s.terminating = context.Canceled
		s.aborted = true
		s.cancel()
		s.cond.Broadcast()
	}
	s.mu.Unlock()
}

// keepaliveIdleExpired ends a call that made no progress for the whole idle
// timeout. Unlike keepaliveExpired the peer is demonstrably alive (it kept the
// frame clock fresh), so the server reports DeadlineExceeded through an end
// frame and the caller learns why the call stopped.
func (s *serverStream) keepaliveIdleExpired() {
	s.mu.Lock()
	var publishErr error
	if !s.finished && !s.endSent && s.terminating == nil {
		s.terminating = context.DeadlineExceeded
		publishErr = s.publishEndLocked(errorf(
			connect.CodeDeadlineExceeded,
			"stream made no progress for %v",
			s.opts.streamIdleTimeout,
		), nil)
		s.countControlPublishFailure(publishErr)
		s.cancel()
		s.cond.Broadcast()
	}
	s.mu.Unlock()
	s.logControlPublishFailure("end", publishErr)
}

// decodeMessage decompresses and size-checks one inbound message. It runs on
// the handler goroutine, never on the NATS subscription callback, and is
// idempotent.
func (s *serverStream) decodeMessage(message streamMessage) (streamMessage, error) {
	return decompressMessage(message, s.decompressor, s.requestCoding(), s.opts.readMaxBytes)
}

// unmarshalMessage decodes one request message and records its size.
func (s *serverStream) unmarshalMessage(message streamMessage, msg any) error {
	if len(message.data) > 0 {
		reader := acquireUnmarshalReader(message.data)
		defer releaseUnmarshalReader(reader)
		if err := s.codec.UnmarshalRead(s.ctx, reader, msg); err != nil {
			return errorf(connect.CodeInvalidArgument, "unmarshal message: %v", err).WithCause(err)
		}
	}
	s.info.ReceiveStats = connect.MessageStats{
		Size:           message.size,
		CompressedSize: message.compressedSize,
	}
	return nil
}

// marshalMessage encodes and optionally compresses one response message.
func (s *serverStream) marshalMessage(buffer *bytes.Buffer, msg any) ([]byte, connect.MessageStats, error) {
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
