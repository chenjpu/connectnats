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
	"compress/gzip"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	testPingProcedure = "/acme.ping.v1.PingService/Ping"
	testQuietTimeout  = 150 * time.Millisecond
)

// namedCompressor is a Compressor whose name is chosen by the test, for
// exercising the construction-time name validation.
type namedCompressor struct{ name string }

func (c namedCompressor) Name() string { return c.name }

func (namedCompressor) Compress(io.Writer) (io.WriteCloser, error) { return nil, nil }

func (namedCompressor) Decompress(io.Reader) (io.ReadCloser, error) { return nil, nil }

// rawFrame is one frame observed on a response inbox. status is non-empty when
// the message was a NATS status message (no Connect-Frame), such as the 503 that
// a publish gets when nothing is subscribed to its subject.
type rawFrame struct {
	kind    frameKind
	header  map[string][]string
	payload []byte
	status  string
}

// rawCall drives one RPC with hand-built frames, without the client transport.
// It is how the server is tested in isolation.
type rawCall struct {
	t          *testing.T
	conn       *nats.Conn
	sub        *nats.Subscription
	procedure  string
	subject    string
	streamType string
	window     int
	reqInbox   string
	respInbox  string
	sentSeq    int64
}

func newRawCall(t *testing.T, conn *nats.Conn, procedure, streamType string) *rawCall {
	t.Helper()
	subject, err := subjectForProcedure(testSubjectPrefix, procedure)
	if err != nil {
		t.Fatalf("subjectForProcedure: %v", err)
	}
	call := &rawCall{
		t:          t,
		conn:       conn,
		procedure:  procedure,
		subject:    subject,
		streamType: streamType,
		window:     16,
		// Frame-form request inboxes are server-assigned; this placeholder only
		// gives tests a subject no subscriber watches until ready returns the
		// real one.
		reqInbox:  nats.NewInbox() + ".raw.req",
		respInbox: nats.NewInbox() + ".raw.resp",
	}
	sub, err := conn.SubscribeSync(call.respInbox)
	if err != nil {
		t.Fatalf("subscribe response inbox: %v", err)
	}
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush subscription: %v", err)
	}
	call.sub = sub
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	return call
}

// openHeaders returns a canonical open header set.
func (c *rawCall) openHeaders(hasMessage bool) map[string][]string {
	headers := make(map[string][]string, 10)
	setHeader(headers, headerFrame, frameOpen.String())
	setHeaderInt(headers, headerProtocolVersion, protocolVersion)
	setHeader(headers, headerStream, "raw")
	setHeader(headers, headerProcedure, c.procedure)
	setHeader(headers, headerStreamType, c.streamType)
	setHeader(headers, headerCodec, "proto")
	setHeaderInt(headers, headerWindow, int64(c.window))
	setHeaderBool(headers, headerHasMessage, hasMessage)
	return headers
}

// open publishes the open frame, optionally carrying the first request message.
func (c *rawCall) open(req *wrapperspb.StringValue, mutate func(map[string][]string)) {
	c.t.Helper()
	headers := c.openHeaders(req != nil)
	var payload []byte
	if req != nil {
		payload = marshalString(c.t, req)
		c.sentSeq = 1
	}
	if mutate != nil {
		mutate(headers)
	}
	c.publish(c.subject, c.respInbox, headers, payload)
}

// openOn publishes an open frame for an arbitrary subject and reply, so tests
// can feed the server frames it must reject or ignore.
func (c *rawCall) openOn(subject, reply string, headers map[string][]string, payload []byte) {
	c.publish(subject, reply, headers, payload)
}

func (c *rawCall) publish(subject, reply string, headers map[string][]string, payload []byte) {
	c.t.Helper()
	if err := c.conn.PublishMsg(&nats.Msg{
		Subject: subject,
		Reply:   reply,
		Header:  nats.Header(headers),
		Data:    payload,
	}); err != nil {
		c.t.Fatalf("publish %q: %v", subject, err)
	}
}

// send publishes the next request message. The sequence number follows the
// embedded open message, if any.
func (c *rawCall) send(req *wrapperspb.StringValue) {
	c.t.Helper()
	c.sentSeq++
	headers := map[string][]string{}
	setHeader(headers, headerFrame, frameMsg.String())
	setHeaderInt(headers, headerSeq, c.sentSeq)
	c.publish(c.reqInbox, "", headers, marshalString(c.t, req))
}

// closeSend ends the request direction.
func (c *rawCall) closeSend() {
	c.publish(c.reqInbox, "", map[string][]string{headerFrame: {frameCloseSend.String()}}, nil)
}

// cancel abandons the call.
func (c *rawCall) cancel() {
	c.publish(c.reqInbox, "", map[string][]string{headerFrame: {frameCancel.String()}}, nil)
}

// next waits for the next frame on the response inbox.
func (c *rawCall) next() *rawFrame {
	c.t.Helper()
	msg, err := c.sub.NextMsg(5 * time.Second)
	if errors.Is(err, nats.ErrNoResponders) {
		// nats.go surfaces the "no responders" status message as an error
		// instead of returning the message, because its Data is empty.
		return &rawFrame{status: "503"}
	}
	if err != nil {
		c.t.Fatalf("next frame: %v", err)
	}
	header, err := canonicalizeHeaders(msg.Header)
	if err != nil {
		c.t.Fatalf("canonicalize headers: %v", err)
	}
	if status, ok, _ := headerSingle(header, "Status"); ok {
		return &rawFrame{header: header, status: status}
	}
	frame, err := parseFrame(msg.Header, msg.Data)
	if err != nil {
		c.t.Fatalf("parseFrame: %v", err)
	}
	if frame.kind == frameReady {
		// Frame form: the server owns the request inbox and returns it here.
		// Follow-up frames go to this subject, not to the client-guessed one.
		if values := frame.header[headerRequestSubject]; len(values) == 1 {
			c.reqInbox = values[0]
		}
	}
	return &rawFrame{kind: frame.kind, header: frame.header, payload: frame.payload}
}

// expect waits for the next frame and asserts its kind.
func (c *rawCall) expect(kind frameKind) *rawFrame {
	c.t.Helper()
	frame := c.next()
	if frame.status != "" {
		c.t.Fatalf("want %s frame, got NATS status %s", kind, frame.status)
	}
	if frame.kind != kind {
		if frame.kind == frameEnd {
			if endErr, _, err := decodeEndStream(frame.payload); err == nil && endErr != nil {
				c.t.Fatalf("want %s frame, got end: %s: %s", kind, endErr.Code(), endErr.Message())
			}
		}
		c.t.Fatalf("want %s frame, got %s", kind, frame.kind)
	}
	return frame
}

// expectEnd waits for the end frame and decodes it.
func (c *rawCall) expectEnd() (*connect.Error, *connect.Header) {
	c.t.Helper()
	frame := c.expect(frameEnd)
	endErr, trailer, err := decodeEndStream(frame.payload)
	if err != nil {
		c.t.Fatalf("decode end stream: %v", err)
	}
	return endErr, trailer
}

// expectSilence asserts that no frame arrives within the quiet timeout.
func (c *rawCall) expectSilence() {
	c.t.Helper()
	msg, err := c.sub.NextMsg(testQuietTimeout)
	if err == nil {
		c.t.Fatalf("unexpected frame %v with payload %q", msg.Header, msg.Data)
	}
}

// headerValue returns the only value for key, or "".
func headerValue(frame *rawFrame, key string) string {
	values := frame.header[key]
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func marshalString(t *testing.T, value *wrapperspb.StringValue) []byte {
	t.Helper()
	data, err := proto.Marshal(value)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return data
}

func unmarshalString(t *testing.T, data []byte) string {
	t.Helper()
	var value wrapperspb.StringValue
	if err := proto.Unmarshal(data, &value); err != nil {
		t.Fatalf("unmarshal %q: %v", data, err)
	}
	return value.Value
}

// echoMethod returns a unary method that echoes its request with a prefix.
func echoMethod(procedure, prefix string) connect.Method {
	return connect.Method{
		Spec: connect.Spec{Procedure: procedure, StreamType: connect.StreamTypeUnary},
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: prefix + req.Value})
		},
	}
}

func TestMountGroupsProceduresByService(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(
		echoMethod("/acme.one.v1.One/Foo", "foo:"),
		echoMethod("/acme.one.v1.One/Bar", "bar:"),
		echoMethod("/acme.two.v1.Two/Baz", "baz:"),
	)
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	if got := len(service.subs); got != 4 {
		t.Errorf("subscriptions = %d, want a method and a cancellation subscription per service (4)", got)
	}
	if got := len(service.routes); got != 3 {
		t.Errorf("routes = %d, want 3", got)
	}
}

func TestMountRejectsInvalidOptions(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	cases := []struct {
		name string
		opt  Option
	}{
		{"empty subject prefix", WithSubjectPrefix("")},
		{"wildcard subject prefix", WithSubjectPrefix("connect.>")},
		{"empty inbox prefix", WithInboxPrefix("")},
		{"wildcard inbox prefix", WithInboxPrefix("_INBOX.*")},
		{"inbox prefix with a slash", WithInboxPrefix("_INBOX/a")},
		{"negative window", WithWindow(-1)},
		{"window above the implementation limit", WithWindow(maxBufferCount + 1)},
		{"read buffer above the implementation limit", WithReadBuffer(maxBufferCount + 1)},
		{"negative header limit", WithHeaderMaxBytes(-1)},
		{"negative concurrency", WithMaxConcurrentCalls(-1)},
		{"unknown send codec", WithSendCodec("thrift")},
		{"unknown send compression", WithSendCompression("snappy")},
		{"no codecs", WithCodecs()},
		{"nil codec element", WithCodecs(nil)},
		{"nil compressor element", WithCompressors(nil)},
		{"compressor name with a space", WithCompressors(namedCompressor{name: "bad name"})},
		{"compressor name with a comma", WithCompressors(namedCompressor{name: "bad,name"})},
		{"empty compressor name", WithCompressors(namedCompressor{name: ""})},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			if service, err := Mount(conn, server, testCase.opt); err == nil {
				_ = service.Shutdown(context.Background())
				t.Fatal("want error, got nil")
			}
		})
	}
}

// TestWithCodecsDefaultsSendCodecToFirst pins the documented contract: a caller
// that replaces the codec list without naming a send codec gets the first entry,
// instead of the "proto is not registered" error WithCodecs(JSON) used to raise.
func TestWithCodecsDefaultsSendCodecToFirst(t *testing.T) {
	t.Parallel()
	opts, err := newOptions([]Option{WithCodecs(connectproto.NewJSONCodec())})
	if err != nil {
		t.Fatalf("newOptions(WithCodecs(json)): %v", err)
	}
	if opts.sendCodec != "json" {
		t.Fatalf("sendCodec = %q, want json", opts.sendCodec)
	}
	// An explicit name still wins, so a typo is still a configuration error.
	if _, err := newOptions([]Option{
		WithCodecs(connectproto.NewJSONCodec()),
		WithSendCodec("proto"),
	}); err == nil {
		t.Fatal("explicit unregistered send codec: want error, got nil")
	}
}

func TestOptionsDefaults(t *testing.T) {
	t.Parallel()
	opts, err := newOptions(nil)
	if err != nil {
		t.Fatalf("newOptions: %v", err)
	}
	if opts.subjectPrefix != "connect.rpc" || opts.inboxPrefix != "_INBOX" {
		t.Errorf("prefixes = %q, %q", opts.subjectPrefix, opts.inboxPrefix)
	}
	if opts.window != 16 || opts.maxConcurrent != 1024 {
		t.Errorf("window = %d, maxConcurrent = %d", opts.window, opts.maxConcurrent)
	}
	if opts.keepaliveInterval != defaultKeepaliveInterval || opts.keepaliveTimeout != defaultKeepaliveTimeout {
		t.Errorf("keepalive = %v/%v, want %v/%v", opts.keepaliveInterval, opts.keepaliveTimeout, defaultKeepaliveInterval, defaultKeepaliveTimeout)
	}
	if opts.sendStallTimeout != 0 {
		t.Errorf("sendStallTimeout = %v, want 0", opts.sendStallTimeout)
	}
	if opts.headerMaxBytes != defaultHeaderMaxBytes {
		t.Errorf("headerMaxBytes = %d, want %d", opts.headerMaxBytes, defaultHeaderMaxBytes)
	}
	if opts.logger != nil {
		t.Errorf("logger = %v, want nil", opts.logger)
	}
	if got := opts.codecNames(); len(got) != 2 || got[0] != "proto" || got[1] != "json" {
		t.Errorf("codecs = %v", got)
	}
	if got := opts.compressionNames(); len(got) != 1 || got[0] != "gzip" {
		t.Errorf("compressors = %v", got)
	}
}

// TestCodecNamesAreCached pins N10: the registered names are built once by
// newOptions, so neither a unary request nor an open frame rebuilds the slice.
func TestCodecNamesAreCached(t *testing.T) {
	t.Parallel()
	opts, err := newOptions(nil)
	if err != nil {
		t.Fatalf("newOptions: %v", err)
	}
	first := opts.codecNames()
	second := opts.codecNames()
	if len(first) == 0 || len(first) != len(second) {
		t.Fatalf("codecNames = %v / %v", first, second)
	}
	if &first[0] != &second[0] {
		t.Fatal("codecNames rebuilt the slice on every call")
	}
}

// serverCallCapture records what the handler observed, so assertions happen on
// the test goroutine rather than the handler's.
type serverCallCapture struct {
	spec             connect.Spec
	protocol         string
	codec            string
	requestEncoding  string
	responseEncoding string
	requestHeader    string
	streamID         string
	queueGroup       string
	subject          string
}

func TestServerUnaryRoundTrip(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	captured := make(chan serverCallCapture, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: connect.Spec{Procedure: testPingProcedure, StreamType: connect.StreamTypeUnary},
		Handler: func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
			info, ok := connect.CallInfoForServerContext(ctx)
			if !ok {
				return connect.NewError(connect.CodeInternal, "missing CallInfo")
			}
			transport, ok := ServerInfoForContext(ctx)
			if !ok {
				return connect.NewError(connect.CodeInternal, "missing ServerInfo")
			}
			captured <- serverCallCapture{
				spec:             spec,
				protocol:         info.Protocol,
				codec:            info.Codec,
				requestEncoding:  info.RequestEncoding,
				responseEncoding: info.ResponseEncoding,
				requestHeader:    info.RequestHeader().Get("X-Trace-Id"),
				streamID:         transport.StreamID,
				queueGroup:       transport.QueueGroup,
				subject:          transport.Subject,
			}
			info.ResponseHeader().Set("X-From-Server", "yes")
			info.ResponseTrailer().Set("X-Trailer", "done")
			info.ResponseTrailer().Add("X-Multi", "a")
			info.ResponseTrailer().Add("X-Multi", "b")
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
		},
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.sendString("hello", func(h nats.Header) {
		setHeader(h, headerRequestPrefix+"X-Trace-Id", "abc")
	})

	message := call.expectSuccess()
	if got := singleHeaderValue(message.header, headerResponsePrefix+"X-From-Server"); got != "yes" {
		t.Errorf("response header = %q, want yes", got)
	}
	if got := unmarshalString(t, message.data); got != "pong:hello" {
		t.Errorf("response = %q, want pong:hello", got)
	}
	if got := message.header[headerTrailerPrefix+"X-Trailer"]; len(got) != 1 || got[0] != "done" {
		t.Errorf("trailer X-Trailer = %v, want [done]", got)
	}
	if got := message.header[headerTrailerPrefix+"X-Multi"]; len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Errorf("trailer X-Multi = %v, want [a b]", got)
	}
	call.expectSilence()

	got := <-captured
	if got.spec.Procedure != testPingProcedure {
		t.Errorf("Spec.Procedure = %q", got.spec.Procedure)
	}
	if got.protocol != ProtocolName {
		t.Errorf("Protocol = %q, want %q", got.protocol, ProtocolName)
	}
	if got.codec != "proto" || got.requestEncoding != encodingIdentity || got.responseEncoding != encodingIdentity {
		t.Errorf("codec/encodings = %q/%q/%q", got.codec, got.requestEncoding, got.responseEncoding)
	}
	if got.requestHeader != "abc" {
		t.Errorf("request header X-Trace-Id = %q, want abc", got.requestHeader)
	}
	if got.streamID != call.streamID {
		t.Errorf("StreamID = %q, want %q", got.streamID, call.streamID)
	}
	if got.subject != testOpenSubject {
		t.Errorf("Subject = %q, want %q", got.subject, testOpenSubject)
	}
	if got.queueGroup != "connectnats-"+testService {
		t.Errorf("QueueGroup = %q", got.queueGroup)
	}
}

func TestServerEarlyTermination(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		mutate func(nats.Header)
		code   connect.Code
	}{
		{
			name:   "missing protocol version",
			mutate: func(h nats.Header) { delete(h, headerProtocolVersion) },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:   "unsupported protocol version",
			mutate: func(h nats.Header) { h.Set(headerProtocolVersion, "2") },
			code:   connect.CodeUnimplemented,
		},
		{
			name:   "unknown codec",
			mutate: func(h nats.Header) { h.Set(headerCodec, "thrift") },
			code:   connect.CodeUnimplemented,
		},
		{
			name:   "unknown compression",
			mutate: func(h nats.Header) { h.Set(headerContentEncoding, "snappy") },
			code:   connect.CodeUnimplemented,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			conn, _ := natstest.RunServer(t)
			service := mountEcho(t, conn)
			defer func() { _ = service.Shutdown(context.Background()) }()

			call := newRawUnaryCall(t, conn, testPingProcedure)
			call.sendString("hello", testCase.mutate)
			natstest.RequireCode(t, call.expectError(), testCase.code)
			call.expectSilence()
		})
	}
}

// TestServerRejectsFrameUnaryOpen pins the shape discriminator: unary is a
// single message, so an open frame that declares unary is not served. Rejecting
// it here keeps the handler from running and the server from publishing a frame
// response no peer reads (protocol.md §13.1).
func TestServerRejectsFrameUnaryOpen(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	ran := make(chan struct{}, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: connect.Spec{Procedure: testPingProcedure, StreamType: connect.StreamTypeUnary},
		Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			ran <- struct{}{}
			return nil
		},
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testPingProcedure, "unary")
	call.open(&wrapperspb.StringValue{Value: "hi"}, nil)
	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeUnimplemented)
	select {
	case <-ran:
		t.Fatal("handler ran for a frame-based unary open")
	default:
	}
	call.expectSilence()
}

// TestServerRejectsFrameOpenForRegisteredUnaryDeclaredAsStream pins that the
// registered Spec decides the shape, not the declared Connect-Stream-Type
// (protocol.md §5.3): a client that declares server streaming cannot turn a
// registered unary method into a framed call.
func TestServerRejectsFrameOpenForRegisteredUnaryDeclaredAsStream(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	ran := make(chan struct{}, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: connect.Spec{Procedure: testPingProcedure, StreamType: connect.StreamTypeUnary},
		Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			ran <- struct{}{}
			return nil
		},
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testPingProcedure, "server")
	call.open(&wrapperspb.StringValue{Value: "hi"}, nil)
	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeUnimplemented)
	select {
	case <-ran:
		t.Fatal("handler ran for a frame-based open of a registered unary method")
	default:
	}
	call.expectSilence()
}

// TestServerServesRegisteredServerStreamDeclaredAsUnary is the converse: the
// declaration is authoritative only for an unknown procedure, so a registered
// server-streaming method is served even when the peer declares unary.
func TestServerServesRegisteredServerStreamDeclaredAsUnary(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
		},
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testServerStreamProcedure, "unary")
	call.open(&wrapperspb.StringValue{Value: "hi"}, nil)
	call.expect(frameReady)
	message := call.expect(frameMsg)
	if got := unmarshalString(t, message.payload); got != "pong:hi" {
		t.Errorf("response = %q, want pong:hi", got)
	}
	call.expect(frameEnd)
}

func TestServerIgnoresInvalidReply(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	service := mountEcho(t, conn)
	defer func() { _ = service.Shutdown(context.Background()) }()

	// The reply subject comes from the peer. The server must not publish to a
	// subject outside the inbox namespace, even to report an error.
	evil := nats.NewInbox() + ".evil"
	subscription, err := conn.SubscribeSync(evil)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer func() { _ = subscription.Unsubscribe() }()

	call := newRawUnaryCall(t, conn, testPingProcedure)
	headers := call.headers()
	// Force a validation failure so the server would want to reply.
	delete(headers, headerProtocolVersion)
	call.publish(call.subject, evil, headers, marshalString(t, &wrapperspb.StringValue{Value: "x"}))

	if msg, err := subscription.NextMsg(testQuietTimeout); err == nil {
		t.Fatalf("server published to a non-inbox reply: %v %q", msg.Header, msg.Data)
	}
}

func TestServerConcurrencyLimit(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	release := make(chan struct{})
	started := make(chan struct{})
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: connect.Spec{Procedure: testPingProcedure, StreamType: connect.StreamTypeUnary},
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			return stream.Send(&wrapperspb.StringValue{Value: "ok"})
		},
	})
	service, err := Mount(conn, server, WithMaxConcurrentCalls(1))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	defer func() { _ = service.Shutdown(context.Background()) }()

	first := newRawUnaryCall(t, conn, testPingProcedure)
	first.sendString("one", nil)
	awaitClosed(t, started, "the first handler to receive its request")

	second := newRawUnaryCall(t, conn, testPingProcedure)
	second.sendString("two", nil)
	natstest.RequireCode(t, second.expectError(), connect.CodeResourceExhausted)
	second.expectSilence()

	close(release)
	response := first.expectSuccess()
	if got := unmarshalString(t, response.data); got != "ok" {
		t.Errorf("first response = %q, want ok", got)
	}
	first.expectSilence()
}

// TestServerConcurrencyLimitRejectsWithoutRouting checks the second half of
// M7-T2: a rejected call never gets a request route or any subscription, and
// the slot accounting returns to zero after the accepted calls finish.
//
// The service uses its own connection so that NumSubscriptions counts only
// server-side subscriptions. A single-message call needs no per-call
// subscription, so the count is two per mounted service (methods plus
// cancellation) no matter how many calls run.
func TestServerConcurrencyLimitRejectsWithoutRouting(t *testing.T) {
	t.Parallel()
	serverConn, srv := natstest.RunServer(t)
	handled := make(chan struct{}, 2)
	release := make(chan struct{})
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: connect.Spec{Procedure: testPingProcedure, StreamType: connect.StreamTypeUnary},
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			handled <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			return stream.Send(&wrapperspb.StringValue{Value: "ok"})
		},
	})
	service, err := Mount(serverConn, server, WithMaxConcurrentCalls(2))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	defer func() { _ = service.Shutdown(context.Background()) }()

	clientConn, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	t.Cleanup(clientConn.Close)

	baseline := serverConn.NumSubscriptions()
	accepted := make([]*rawUnaryCall, 0, 2)
	for i := 0; i < 2; i++ {
		call := newRawUnaryCall(t, clientConn, testPingProcedure)
		call.sendString("ok", nil)
		accepted = append(accepted, call)
	}
	for i := 0; i < 2; i++ {
		select {
		case <-handled:
		case <-time.After(5 * time.Second):
			t.Fatal("handler did not start")
		}
	}
	if got := serverConn.NumSubscriptions(); got != baseline {
		t.Fatalf("subscriptions = %d with two calls in flight, want %d", got, baseline)
	}

	// The slots are taken, so these requests are rejected while the accepted
	// calls are still blocked.
	for i := 0; i < 3; i++ {
		rejected := newRawUnaryCall(t, clientConn, testPingProcedure)
		rejected.sendString("over", nil)
		natstest.RequireCode(t, rejected.expectError(), connect.CodeResourceExhausted)
		rejected.expectSilence()
	}
	if got, want := serverConn.NumSubscriptions(), baseline; got != want {
		t.Fatalf("subscriptions = %d after rejections, want %d (rejected calls add no subscriptions)", got, want)
	}

	close(release)
	for _, call := range accepted {
		response := call.expectSuccess()
		if got := unmarshalString(t, response.data); got != "ok" {
			t.Errorf("accepted response = %q, want ok", got)
		}
		call.expectSilence()
	}

	// Both slots are free again, so a later call is accepted.
	later := newRawUnaryCall(t, clientConn, testPingProcedure)
	later.sendString("later", nil)
	response := later.expectSuccess()
	if got := unmarshalString(t, response.data); got != "ok" {
		t.Errorf("later response = %q, want ok", got)
	}
	later.expectSilence()
}

func TestServerPanicIsInternal(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: connect.Spec{Procedure: testPingProcedure, StreamType: connect.StreamTypeUnary},
		Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			panic("boom")
		},
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	defer func() { _ = service.Shutdown(context.Background()) }()

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.sendString("hello", nil)
	endErr := call.expectError()
	natstest.RequireCode(t, endErr, connect.CodeInternal)
	if got := endErr.Message(); got != "panic in server" {
		t.Errorf("panic message = %q, want a fixed message without the panic value", got)
	}
	call.expectSilence()
}

func TestServerShutdownUnsubscribes(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	if err := service.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := service.Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.sendString("hi", nil)
	// Nothing is subscribed to the method subject any more, so the NATS server
	// answers the publish with a 503 status message.
	response := call.next()
	if response.status != "503" {
		t.Fatalf("status = %q, want 503", response.status)
	}
}

func TestServerShutdownEndsInFlightCalls(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	started := make(chan struct{})
	server := connect.NewServer()
	server.Register(shutdownMethod(testPingProcedure, started, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}))
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.sendString("hi", nil)
	awaitClosed(t, started, "the handler to receive its request")

	if err := service.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	natstest.RequireCode(t, call.expectError(), connect.CodeUnavailable)
}

func TestServerErrorScrubbing(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	remote := connect.NewError(connect.CodePermissionDenied, "remote secret").WithRemote()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: connect.Spec{Procedure: testPingProcedure, StreamType: connect.StreamTypeUnary},
		Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			return remote
		},
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	defer func() { _ = service.Shutdown(context.Background()) }()

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.sendString("hi", nil)
	endErr := call.expectError()
	// A remote error must not be forwarded verbatim: that would let one caller
	// speak in the service's name.
	natstest.RequireCode(t, endErr, connect.CodeInternal)
	if endErr.Message() != "" {
		t.Errorf("scrubbed message = %q, want empty", endErr.Message())
	}
	call.expectSilence()
}

func TestServerPlainErrorIsUnknown(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: connect.Spec{Procedure: testPingProcedure, StreamType: connect.StreamTypeUnary},
		Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			return errors.New("database on fire")
		},
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	defer func() { _ = service.Shutdown(context.Background()) }()

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.sendString("hi", nil)
	endErr := call.expectError()
	natstest.RequireCode(t, endErr, connect.CodeUnknown)
	if endErr.Message() != "" {
		t.Errorf("message = %q, want empty so internal text stays local", endErr.Message())
	}
	call.expectSilence()
}

func TestServerRequestDecodeFailures(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		options []Option
		payload []byte
		code    connect.Code
		want    string
	}{
		{
			name:    "invalid protobuf",
			payload: []byte{0xff, 0xff, 0xff},
			code:    connect.CodeInvalidArgument,
			want:    "unmarshal message",
		},
		{
			name:    "over read limit",
			options: []Option{WithReadMaxBytes(4)},
			payload: marshalString(t, &wrapperspb.StringValue{Value: "too long"}),
			code:    connect.CodeResourceExhausted,
			want:    "larger than configured max",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			conn, _ := natstest.RunServer(t)
			server := connect.NewServer()
			server.Register(echoMethod(testPingProcedure, "pong:"))
			service, err := Mount(conn, server, testCase.options...)
			if err != nil {
				t.Fatalf("Mount: %v", err)
			}
			defer func() { _ = service.Shutdown(context.Background()) }()

			call := newRawUnaryCall(t, conn, testPingProcedure)
			call.publish(call.subject, call.respInbox, call.headers(), testCase.payload)
			endErr := call.expectError()
			natstest.RequireCode(t, endErr, testCase.code)
			if !strings.Contains(endErr.Message(), testCase.want) {
				t.Errorf("message = %q, want it to contain %q", endErr.Message(), testCase.want)
			}
			call.expectSilence()
		})
	}
}

func TestServerCompressedRoundTrip(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := Mount(conn, server, WithCompressMinBytes(1))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	defer func() { _ = service.Shutdown(context.Background()) }()

	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := writer.Write(marshalString(t, &wrapperspb.StringValue{Value: "hello"})); err != nil {
		t.Fatalf("compress: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close compressor: %v", err)
	}

	call := newRawUnaryCall(t, conn, testPingProcedure)
	headers := call.headers()
	setHeader(headers, headerContentEncoding, "gzip")
	setHeaderList(headers, []string{"gzip"})
	setHeaderBool(headers, headerCompressed, true)
	call.publish(call.subject, call.respInbox, headers, compressed.Bytes())

	message := call.expectSuccess()
	if got := singleHeaderValue(message.header, headerContentEncoding); got != "gzip" {
		t.Errorf("response content encoding = %q, want gzip", got)
	}
	if got := singleHeaderValue(message.header, headerCompressed); got != "1" {
		t.Errorf("response %s = %q, want 1", headerCompressed, got)
	}
	reader, err := gzip.NewReader(bytes.NewReader(message.data))
	if err != nil {
		t.Fatalf("decompress: %v", err)
	}
	decoded, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read decompressed: %v", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("close decompressor: %v", err)
	}
	if got := unmarshalString(t, decoded); got != "pong:hello" {
		t.Errorf("response = %q, want pong:hello", got)
	}
	call.expectSilence()
}

// TestRejectClosedAnswersBothForms pins the shutdown-window reply: a request
// that lands after Shutdown set the closed flag but before the subscription is
// removed gets Unavailable in the shape its caller reads, instead of silence
// until the caller's own deadline.
func TestRejectClosedAnswersBothForms(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	service := mountEcho(t, conn)
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	reply := service.poolPrefix + "closedtest." + inboxResponseSuffix
	sub, err := conn.SubscribeSync(reply)
	if err != nil {
		t.Fatalf("SubscribeSync: %v", err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })

	// Frame form: an open is answered with an end frame.
	service.rejectClosed(&nats.Msg{
		Subject: testPingProcedure,
		Reply:   reply,
		Header:  nats.Header{headerFrame: {"open"}},
	})
	msg, err := sub.NextMsg(2 * time.Second)
	if err != nil {
		t.Fatalf("frame rejection was not published: %v", err)
	}
	if got := msg.Header.Get(headerFrame); got != frameEnd.String() {
		t.Fatalf("frame rejection header = %q, want %q", got, frameEnd)
	}
	endErr, _, decodeErr := decodeEndStream(msg.Data)
	if decodeErr != nil || endErr == nil {
		t.Fatalf("frame rejection payload = %v, %v; want an error", endErr, decodeErr)
	}
	if endErr.Code() != connect.CodeUnavailable {
		t.Fatalf("frame rejection code = %v, want unavailable", endErr.Code())
	}

	// Single-message form: a request without Connect-Frame is answered with a
	// status response instead.
	service.rejectClosed(&nats.Msg{Subject: testPingProcedure, Reply: reply})
	msg, err = sub.NextMsg(2 * time.Second)
	if err != nil {
		t.Fatalf("status rejection was not published: %v", err)
	}
	if got := msg.Header.Get(headerFrame); got != "" {
		t.Fatalf("status rejection carries frame %q, want none", got)
	}
	if got := msg.Header.Get(headerErrorCode); got != connect.CodeUnavailable.String() {
		t.Fatalf("status rejection code = %q, want %q", got, connect.CodeUnavailable.String())
	}
}

// TestRejectClosedWithoutReplyIsSilent pins the no-reply half of the shutdown
// window: a request with no inbox has no peer to answer, so it is dropped
// silently instead of being reported as a failed rejection publish.
func TestRejectClosedWithoutReplyIsSilent(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	service := mountEcho(t, conn)
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })
	logs := &syncBuffer{}
	service.opts.logger = slog.New(slog.NewTextHandler(logs, nil))

	service.rejectClosed(&nats.Msg{
		Subject: testPingProcedure,
		Header:  nats.Header{headerFrame: {"open"}},
	})
	service.rejectClosed(&nats.Msg{Subject: testPingProcedure})
	if got := logs.String(); got != "" {
		t.Fatalf("rejectClosed without a reply logged:\n%s", got)
	}
}

// mountEcho mounts a single unary echo service and returns the running Service.
func mountEcho(t *testing.T, conn *nats.Conn) *Service {
	t.Helper()
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	return service
}
