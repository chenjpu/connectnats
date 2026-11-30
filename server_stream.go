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
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"runtime/debug"
	"sync"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
)

// streamMessage is one request message taken off the wire. Decoding (decompress
// and size check) is deferred to Receive, so the subscription callback and the
// per-call reader never block on a large payload.
type streamMessage struct {
	raw        []byte
	compressed bool

	// Filled by decodeMessage.
	data           []byte
	size           int
	compressedSize int
	decoded        bool
}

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
	reqInbox      string
	respInbox     string
	singleRequest bool

	ctx    context.Context
	cancel context.CancelFunc

	sub *nats.Subscription

	mu   sync.Mutex
	cond *sync.Cond

	// Request direction.
	pending           []streamMessage
	rxEOF             bool
	rxCardinalityDone bool
	seq               seqGate
	recv              recvWindow

	// Response direction.
	send           sendWindow
	sendSeq        int64
	headersFlushed bool
	endSent        bool

	// Termination. terminating is sticky and explains why the stream stopped;
	// aborted means the peer is gone (cancel, deadline, shutdown, keepalive) so
	// no end frame may be sent.
	terminating error
	aborted     bool

	finishOnce  sync.Once
	cleanupOnce sync.Once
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
	subject, respInbox string,
) *serverStream {
	var (
		ctx    context.Context
		cancel context.CancelFunc
	)
	if req.timeout > 0 {
		ctx, cancel = context.WithTimeout(context.Background(), req.timeout)
	} else {
		ctx, cancel = context.WithCancel(context.Background())
	}
	stream := &serverStream{
		service:       service,
		conn:          service.conn,
		opts:          service.opts,
		spec:          spec,
		codec:         service.opts.codec(req.codec),
		compressor:    service.opts.compressor(responseCoding),
		decompressor:  service.opts.compressor(requestCoding),
		streamID:      req.streamID,
		reqInbox:      req.requestInbox,
		respInbox:     respInbox,
		singleRequest: singleRequest,
		ctx:           ctx,
		cancel:        cancel,
		seq:           newSeqGate(1),
		recv:          recvWindow{limit: service.opts.window},
		send:          sendWindow{limit: req.window},
	}
	stream.cond = sync.NewCond(&stream.mu)
	if req.hasMessage {
		// The embedded message occupies sequence 1 and one slot of the receive
		// window, exactly as it does on the sender side.
		stream.seq = newSeqGate(2)
		stream.recv.received = 1
		stream.pending = append(stream.pending, streamMessage{
			raw:        req.payload,
			compressed: req.compressed,
		})
		if singleRequest {
			// A unary or server-streaming request ends at its first message:
			// no close-send is required, and any further msg frame is a
			// cardinality violation the reader reports.
			stream.rxEOF = true
		}
	}
	stream.info = &connect.CallInfo{
		Spec:             spec,
		Protocol:         protocolName,
		Codec:            req.codec,
		RequestEncoding:  requestCoding,
		ResponseEncoding: responseCoding,
		TransportInfo: &ServerInfo{
			Subject:       subject,
			RequestInbox:  req.requestInbox,
			ResponseInbox: respInbox,
			StreamID:      req.streamID,
			QueueGroup:    queueGroupFor(service.opts.queueGroup, req.service),
		},
	}
	for key, values := range req.requestHeader.All() {
		stream.info.RequestHeader().SetValues(key, append([]string(nil), values...))
	}
	return stream
}

// run subscribes to the request inbox, publishes ready, and serves the call.
// The subscription exists before ready is published, so a client that waits for
// ready cannot publish into the void.
func (s *serverStream) run() {
	defer s.service.finish(s)

	capacity := s.opts.window + controlSlack
	if s.opts.window == 0 {
		capacity = s.opts.readBuffer
	}
	frames := make(chan *nats.Msg, capacity)
	subscription, err := s.conn.ChanSubscribe(s.reqInbox, frames)
	if err != nil {
		s.service.reject(s.respInbox, errorf(connect.CodeUnavailable, "subscribe request inbox: %v", err))
		s.cleanup()
		return
	}
	s.sub = subscription
	// The client only publishes after ready, so the subscription must be known
	// to the NATS server before ready is. FlushWithContext requires a deadline,
	// so bound the round trip even when the call itself has no timeout.
	flushCtx, flushCancel := context.WithTimeout(s.ctx, mountFlushTimeout)
	flushErr := s.conn.FlushWithContext(flushCtx)
	flushCancel()
	if flushErr != nil {
		s.service.reject(s.respInbox, errorf(connect.CodeUnavailable, "flush request inbox subscription: %v", flushErr))
		s.cleanup()
		return
	}
	if err := s.sendReady(); err != nil {
		s.cleanup()
		return
	}

	go s.watchContext()
	go s.readLoop(frames)

	s.finalize(s.callServer())
}

// callServer runs the handler and converts a panic into CodeInternal. A NATS
// callback has no net/http recovery layer, so an unhandled panic here would
// take down the process. The panic value is logged locally and never sent.
func (s *serverStream) callServer() (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			slog.Error(
				"connectnats: panic in handler",
				"procedure", s.spec.Procedure,
				"stream", s.streamID,
				"panic", recovered,
				"stack", string(debug.Stack()),
			)
			err = errorf(connect.CodeInternal, "panic in server")
		}
	}()
	return s.service.server.Call(s.ctx, s.spec.Procedure, s.info, s)
}

// watchContext wakes blocked Send and Receive calls when the call context ends,
// and records that no end frame should be sent.
func (s *serverStream) watchContext() {
	<-s.ctx.Done()
	s.mu.Lock()
	if !s.endSent && s.terminating == nil {
		s.terminating = s.ctx.Err()
		s.aborted = true
	}
	s.cond.Broadcast()
	s.mu.Unlock()
}

// readLoop consumes the request inbox. It keeps running while the handler
// works, so credit, cancel, and keepalives are handled even when the handler
// never calls Receive.
func (s *serverStream) readLoop(frames <-chan *nats.Msg) {
	for {
		select {
		case <-s.ctx.Done():
			return
		case msg, ok := <-frames:
			if !ok {
				return
			}
			if !s.handleInbound(msg) {
				return
			}
		}
	}
}

// handleInbound processes one frame from the request inbox and reports whether
// the reader should keep going.
func (s *serverStream) handleInbound(msg *nats.Msg) bool {
	if s.sub != nil {
		if dropped, err := s.sub.Dropped(); err == nil && dropped > 0 {
			s.terminate(errorf(connect.CodeDataLoss, "NATS subscription dropped %d messages", dropped))
			return false
		}
	}
	frame, err := parseFrame(msg.Header, msg.Data)
	if err != nil {
		s.terminate(err)
		return false
	}
	switch frame.kind {
	case frameMsg:
		return s.handleInboundMsg(frame)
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
		consumed, ok, err := consumedOf(frame)
		if err != nil {
			s.terminate(err)
			return false
		}
		if !ok {
			s.terminate(errorf(connect.CodeInternal, "frame credit: missing %s header", headerConsumed))
			return false
		}
		s.mu.Lock()
		if s.send.recordConsumed(consumed) {
			s.cond.Broadcast()
		}
		s.mu.Unlock()
		return true
	case framePing:
		// A ping only proves the peer is alive, which is M6's keepalive.
		return true
	default:
		s.terminate(errorf(connect.CodeInternal, "unexpected %s frame on the request inbox", frame.kind))
		return false
	}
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
	if err := s.seq.check(seq); err != nil {
		s.mu.Unlock()
		s.terminate(err)
		return false
	}
	if err := s.recv.accept(); err != nil {
		s.mu.Unlock()
		s.terminate(err)
		return false
	}
	// Decompression and unmarshaling happen in Receive, so the reader stays
	// responsive while the handler is busy.
	s.pending = append(s.pending, streamMessage{raw: frame.payload, compressed: compressed})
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
		if len(s.pending) > 0 {
			message := s.pending[0]
			s.pending[0] = streamMessage{}
			s.pending = s.pending[1:]
			s.recv.dequeue()
			credit, due := s.recv.creditDue()
			if due {
				s.recv.markCredited(credit)
			}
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
// receive window is full, and returns io.EOF once the call has ended.
func (s *serverStream) Send(msg any) error {
	payload, stats, err := s.marshalMessage(msg)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.writeBlockerLocked(); err != nil {
		return err
	}
	for !s.send.canSend() {
		if err := s.writeBlockerLocked(); err != nil {
			return err
		}
		s.cond.Wait()
	}
	frame := newFrame(frameMsg)
	s.sendSeq++
	setHeaderInt(frame.header, headerSeq, s.sendSeq)
	s.send.recordSent()
	if !s.headersFlushed {
		if err := encodeMetadata(s.info.ResponseHeader(), headerResponsePrefix, frame.header); err != nil {
			return errorf(connect.CodeInternal, "%v", err)
		}
		s.headersFlushed = true
	}
	if stats.CompressedSize > 0 {
		setHeaderBool(frame.header, headerCompressed, true)
	}
	if err := s.publishLocked(s.respInbox, frame, payload); err != nil {
		return err
	}
	s.info.SendStats = stats
	return nil
}

// writeBlockerLocked reports why the response direction cannot accept a write
// yet, or nil when it can. The caller must hold mu.
func (s *serverStream) writeBlockerLocked() error {
	if s.endSent {
		return io.EOF
	}
	if s.terminating != nil {
		return s.terminating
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
	setHeaderInt(frame.header, headerProtocolVersion, protocolVersion)
	setHeader(frame.header, headerCodec, s.info.Codec)
	setHeader(frame.header, headerContentEncoding, s.info.ResponseEncoding)
	setHeaderInt(frame.header, headerWindow, int64(s.recv.limit))
	return s.publishLocked(s.respInbox, frame, nil)
}

// sendCredit publishes a stand-alone credit frame. It is best effort: a failing
// publish means the connection is already gone.
func (s *serverStream) sendCredit(consumed int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.endSent {
		return
	}
	frame := newFrame(frameCredit)
	setHeaderInt(frame.header, headerConsumed, consumed)
	_ = s.publishRawLocked(s.respInbox, frame, nil)
}

// publishLocked publishes a frame and piggybacks the receive credit that has
// not been advertised yet (protocol.md §8.3). The caller must hold mu.
func (s *serverStream) publishLocked(subject string, frame *frame, payload []byte) error {
	if s.recv.dequeued > s.recv.lastCredited {
		setHeaderInt(frame.header, headerConsumed, s.recv.dequeued)
		s.recv.markCredited(s.recv.dequeued)
	}
	return s.publishRawLocked(subject, frame, payload)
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
		return nil
	}
	switch {
	case errors.Is(err, nats.ErrMaxPayload):
		return errorf(connect.CodeResourceExhausted, "frame exceeds the NATS maximum payload").WithCause(err)
	case errors.Is(err, nats.ErrConnectionClosed):
		return errorf(connect.CodeUnavailable, "NATS connection closed").WithCause(err)
	default:
		return errorf(connect.CodeUnavailable, "publish frame: %v", err).WithCause(err)
	}
}

// terminate stops the stream because of a protocol or transport failure. The
// handler context is canceled and the failure is reported to the peer in the
// end frame.
func (s *serverStream) terminate(err error) {
	s.mu.Lock()
	if s.terminating == nil && !s.endSent {
		s.terminating = connectErrorOf(err)
		s.cancel()
		s.cond.Broadcast()
	}
	s.mu.Unlock()
}

// peerCanceled records that the client abandoned the call. No end frame is
// sent: the client is gone.
func (s *serverStream) peerCanceled() {
	s.mu.Lock()
	if s.terminating == nil && !s.endSent {
		s.terminating = context.Canceled
		s.aborted = true
		s.cancel()
		s.cond.Broadcast()
	}
	s.mu.Unlock()
}

// abortWith ends an in-flight call from the server side, as Shutdown does. The
// handler context is canceled and a Send from the handler reports io.EOF.
func (s *serverStream) abortWith(err *connect.Error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.endSent {
		return
	}
	_ = s.publishEndLocked(err, nil)
	if s.terminating == nil {
		s.terminating = err
	}
	s.cancel()
	s.cond.Broadcast()
}

// finalize publishes the end frame exactly once and tears the stream down.
func (s *serverStream) finalize(handlerErr error) {
	s.finishOnce.Do(func() {
		s.mu.Lock()
		if !s.aborted && !s.endSent {
			final := scrubHandlerError(handlerErr)
			if s.terminating != nil {
				var protocolErr *connect.Error
				if errors.As(s.terminating, &protocolErr) {
					final = protocolErr
				}
			}
			// A handler that never sent anything may still have set response
			// headers; they travel in a headers frame before the end frame,
			// since end carries only the trailers (protocol.md §5).
			if !s.headersFlushed && s.info.ResponseHeader().Len() > 0 {
				_ = s.flushHeadersLocked()
			}
			_ = s.publishEndLocked(final, s.info.ResponseTrailer())
		}
		s.mu.Unlock()
		s.cleanup()
	})
}

// publishEndLocked publishes the terminal frame.
func (s *serverStream) publishEndLocked(err *connect.Error, trailer *connect.Header) error {
	payload, encodeErr := encodeEndStream(err, trailer, int(s.conn.MaxPayload()))
	if encodeErr != nil {
		payload = []byte(`{"error":{"code":"internal"}}`)
	}
	frame := newFrame(frameEnd)
	publishErr := s.publishRawLocked(s.respInbox, frame, payload)
	if publishErr == nil {
		s.endSent = true
	}
	return publishErr
}

// cleanup releases the subscription and the call context exactly once.
func (s *serverStream) cleanup() {
	s.cleanupOnce.Do(func() {
		if s.sub != nil {
			_ = s.sub.Unsubscribe()
		}
		s.cancel()
	})
}

// requestCoding returns the content coding of request payloads.
func (s *serverStream) requestCoding() string {
	return s.info.RequestEncoding
}

// decodeMessage decompresses and size-checks one inbound message. It runs on
// the handler goroutine, never on the NATS subscription callback, and is
// idempotent.
func (s *serverStream) decodeMessage(message streamMessage) (streamMessage, error) {
	if message.decoded {
		return message, nil
	}
	size := len(message.raw)
	if !message.compressed {
		if s.opts.readMaxBytes > 0 && size > s.opts.readMaxBytes {
			return streamMessage{}, errorf(
				connect.CodeResourceExhausted,
				"message is larger than configured max %d",
				s.opts.readMaxBytes,
			)
		}
		return streamMessage{data: message.raw, size: size, decoded: true}, nil
	}
	if s.decompressor == nil {
		return streamMessage{}, errorf(
			connect.CodeInternal,
			"frame claims compression but %q has no decompressor",
			s.requestCoding(),
		)
	}
	reader, err := s.decompressor.Decompress(bytes.NewReader(message.raw))
	if err != nil {
		return streamMessage{}, errorf(connect.CodeInternal, "decompress: %v", err).WithCause(err)
	}
	defer reader.Close()
	source := io.Reader(reader)
	if s.opts.readMaxBytes > 0 {
		source = io.LimitReader(reader, int64(s.opts.readMaxBytes)+1)
	}
	data, err := io.ReadAll(source)
	if err != nil {
		return streamMessage{}, errorf(connect.CodeInternal, "decompress: %v", err).WithCause(err)
	}
	if s.opts.readMaxBytes > 0 && len(data) > s.opts.readMaxBytes {
		return streamMessage{}, errorf(
			connect.CodeResourceExhausted,
			"message is larger than configured max %d",
			s.opts.readMaxBytes,
		)
	}
	return streamMessage{data: data, size: len(data), compressedSize: size, decoded: true}, nil
}

// unmarshalMessage decodes one request message and records its size.
func (s *serverStream) unmarshalMessage(message streamMessage, msg any) error {
	if len(message.data) > 0 {
		if err := s.codec.UnmarshalRead(s.ctx, bytes.NewReader(message.data), msg); err != nil {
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
func (s *serverStream) marshalMessage(msg any) ([]byte, connect.MessageStats, error) {
	var buffer bytes.Buffer
	if err := s.codec.MarshalWrite(s.ctx, &buffer, msg); err != nil {
		return nil, connect.MessageStats{}, errorf(connect.CodeInternal, "marshal message: %v", err).WithCause(err)
	}
	size := buffer.Len()
	stats := connect.MessageStats{Size: size}
	if s.compressor == nil || size < s.opts.compressMinBytes {
		if s.opts.sendMaxBytes > 0 && size > s.opts.sendMaxBytes {
			return nil, connect.MessageStats{}, errorf(
				connect.CodeResourceExhausted,
				"message size %d exceeds sendMaxBytes %d",
				size,
				s.opts.sendMaxBytes,
			)
		}
		return buffer.Bytes(), stats, nil
	}
	// When compression applies, the limit is checked against the bytes that
	// actually go on the wire, exactly as connecthttp does.
	var compressed bytes.Buffer
	writer, err := s.compressor.Compress(&compressed)
	if err != nil {
		return nil, connect.MessageStats{}, errorf(connect.CodeUnknown, "get compressor: %v", err).WithCause(err)
	}
	if _, err := writer.Write(buffer.Bytes()); err != nil {
		_ = writer.Close()
		return nil, connect.MessageStats{}, errorf(connect.CodeInternal, "compress: %v", err).WithCause(err)
	}
	if err := writer.Close(); err != nil {
		return nil, connect.MessageStats{}, errorf(connect.CodeInternal, "compress: %v", err).WithCause(err)
	}
	if s.opts.sendMaxBytes > 0 && compressed.Len() > s.opts.sendMaxBytes {
		return nil, connect.MessageStats{}, errorf(
			connect.CodeResourceExhausted,
			"compressed message size %d exceeds sendMaxBytes %d",
			compressed.Len(),
			s.opts.sendMaxBytes,
		)
	}
	stats.CompressedSize = compressed.Len()
	return compressed.Bytes(), stats, nil
}
