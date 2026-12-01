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
	"compress/gzip"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	testPingProcedure = "/acme.ping.v1.PingService/Ping"
	testQuietTimeout  = 150 * time.Millisecond
)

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
		// Version 2 request inboxes are server-assigned; this placeholder only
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
	setHeader(headers, headerFrame, string(frameOpen))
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
	setHeader(headers, headerFrame, string(frameMsg))
	setHeaderInt(headers, headerSeq, c.sentSeq)
	c.publish(c.reqInbox, "", headers, marshalString(c.t, req))
}

// closeSend ends the request direction.
func (c *rawCall) closeSend() {
	c.publish(c.reqInbox, "", map[string][]string{headerFrame: {string(frameCloseSend)}}, nil)
}

// cancel abandons the call.
func (c *rawCall) cancel() {
	c.publish(c.reqInbox, "", map[string][]string{headerFrame: {string(frameCancel)}}, nil)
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
		// Version 2: the server owns the request inbox and returns it here.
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
	service, err := legacyMount(conn, server)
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
		{"negative window", WithWindow(-1)},
		{"negative header limit", WithHeaderMaxBytes(-1)},
		{"negative concurrency", WithMaxConcurrentCalls(-1)},
		{"unknown send codec", WithSendCodec("thrift")},
		{"unknown send compression", WithSendCompression("snappy")},
		{"no codecs", WithCodecs()},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			if service, err := legacyMount(conn, server, testCase.opt); err == nil {
				_ = service.Shutdown(context.Background())
				t.Fatal("want error, got nil")
			}
		})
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
	service, err := legacyMount(conn, server, WithWindow(16))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testPingProcedure, "unary")
	call.open(&wrapperspb.StringValue{Value: "hello"}, func(h map[string][]string) {
		setHeader(h, headerRequestPrefix+"X-Trace-Id", "abc")
	})

	ready := call.expect(frameReady)
	if got := headerValue(ready, headerCodec); got != "proto" {
		t.Errorf("ready codec = %q, want proto", got)
	}
	if got := headerValue(ready, headerContentEncoding); got != encodingIdentity {
		t.Errorf("ready content encoding = %q, want identity", got)
	}
	if got := headerValue(ready, headerWindow); got != "16" {
		t.Errorf("ready window = %q, want 16", got)
	}
	if got := headerValue(ready, headerProtocolVersion); got != "2" {
		t.Errorf("ready protocol version = %q, want 2", got)
	}

	call.closeSend()

	message := call.expect(frameMsg)
	if got := headerValue(message, headerSeq); got != "1" {
		t.Errorf("msg sequence = %q, want 1", got)
	}
	if got := headerValue(message, headerResponsePrefix+"X-From-Server"); got != "yes" {
		t.Errorf("response header = %q, want yes", got)
	}
	if got := unmarshalString(t, message.payload); got != "pong:hello" {
		t.Errorf("response = %q, want pong:hello", got)
	}

	endErr, trailer := call.expectEnd()
	if endErr != nil {
		t.Fatalf("end error = %v, want clean end", endErr)
	}
	if got := trailer.Get("X-Trailer"); got != "done" {
		t.Errorf("trailer X-Trailer = %q, want done", got)
	}
	if got := trailer.Values("X-Multi"); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Errorf("trailer X-Multi = %v, want [a b]", got)
	}
	call.expectSilence()

	got := <-captured
	if got.spec.Procedure != testPingProcedure {
		t.Errorf("Spec.Procedure = %q", got.spec.Procedure)
	}
	if got.protocol != protocolName {
		t.Errorf("Protocol = %q, want %q", got.protocol, protocolName)
	}
	if got.codec != "proto" || got.requestEncoding != encodingIdentity || got.responseEncoding != encodingIdentity {
		t.Errorf("codec/encodings = %q/%q/%q", got.codec, got.requestEncoding, got.responseEncoding)
	}
	if got.requestHeader != "abc" {
		t.Errorf("request header X-Trace-Id = %q, want abc", got.requestHeader)
	}
	if got.streamID != "raw" {
		t.Errorf("StreamID = %q, want raw", got.streamID)
	}
	if got.subject != testOpenSubject {
		t.Errorf("Subject = %q, want %q", got.subject, testOpenSubject)
	}
	if got.queueGroup != "connectnats-"+testService {
		t.Errorf("QueueGroup = %q", got.queueGroup)
	}
}

func TestServerUnaryZeroMessages(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	service := mountEcho(t, conn)
	defer func() { _ = service.Shutdown(context.Background()) }()

	call := newRawCall(t, conn, testPingProcedure, "unary")
	call.open(nil, nil)
	call.expect(frameReady)
	call.closeSend()

	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeUnimplemented)
	if !strings.Contains(endErr.Message(), "zero messages") {
		t.Errorf("message = %q, want zero messages", endErr.Message())
	}
}

func TestServerUnaryMultipleMessages(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: connect.Spec{Procedure: testPingProcedure, StreamType: connect.StreamTypeUnary},
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			// The second message is a cardinality violation the reader detects;
			// it cancels the call context, which is how the handler learns about
			// it. Waiting on ctx.Done makes the test deterministic instead of
			// racing the reader.
			<-ctx.Done()
			return ctx.Err()
		},
	})
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	defer func() { _ = service.Shutdown(context.Background()) }()

	call := newRawCall(t, conn, testPingProcedure, "unary")
	call.open(&wrapperspb.StringValue{Value: "one"}, nil)
	call.expect(frameReady)
	call.send(&wrapperspb.StringValue{Value: "two"})

	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeUnimplemented)
	if !strings.Contains(endErr.Message(), "multiple messages") {
		t.Errorf("message = %q, want multiple messages", endErr.Message())
	}
}

func TestServerEarlyTermination(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		mutate func(map[string][]string)
		code   connect.Code
	}{
		{
			name:   "missing protocol version",
			mutate: func(h map[string][]string) { delete(h, headerProtocolVersion) },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:   "unsupported protocol version",
			mutate: func(h map[string][]string) { setHeaderInt(h, headerProtocolVersion, 1) },
			code:   connect.CodeUnimplemented,
		},
		{
			name:   "unknown codec",
			mutate: func(h map[string][]string) { setHeader(h, headerCodec, "thrift") },
			code:   connect.CodeUnimplemented,
		},
		{
			name:   "unknown compression",
			mutate: func(h map[string][]string) { setHeader(h, headerContentEncoding, "snappy") },
			code:   connect.CodeUnimplemented,
		},
		{
			name:   "missing window",
			mutate: func(h map[string][]string) { delete(h, headerWindow) },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:   "payload without has-message",
			mutate: func(h map[string][]string) { delete(h, headerHasMessage) },
			code:   connect.CodeInternal,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			conn, _ := natstest.RunServer(t)
			service := mountEcho(t, conn)
			defer func() { _ = service.Shutdown(context.Background()) }()

			call := newRawCall(t, conn, testPingProcedure, "unary")
			// An early termination is the first and only frame on the response
			// inbox: ready is never published.
			call.open(&wrapperspb.StringValue{Value: "hello"}, testCase.mutate)
			endErr, _ := call.expectEnd()
			natstest.RequireCode(t, endErr, testCase.code)
			call.expectSilence()
			// Ready never arrived, so the call has no route in the instance
			// pool; a later frame on the client's placeholder subject is
			// dropped by NATS.
			call.closeSend()
			call.expectSilence()
		})
	}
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

	call := newRawCall(t, conn, testPingProcedure, "unary")
	headers := call.openHeaders(true)
	// Force a validation failure so the server would want to reply.
	delete(headers, headerProtocolVersion)
	call.openOn(call.subject, evil, headers, marshalString(t, &wrapperspb.StringValue{Value: "x"}))

	if msg, err := subscription.NextMsg(testQuietTimeout); err == nil {
		t.Fatalf("server published to a non-inbox reply: %v %q", msg.Header, msg.Data)
	}
}

func TestServerUnknownProcedureUsesDeclaredCardinality(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	unknownSpec := make(chan connect.Spec, 1)
	server := connect.NewServer()
	// Mount subscribes per registered service, so the unknown method must
	// live under a service that has at least one registered method.
	server.Register(echoMethod(testPingProcedure, "pong:"))
	server.SetUnknownHandler(func(_ context.Context, spec connect.Spec, stream connect.ServerStream) error {
		unknownSpec <- spec
		var req wrapperspb.StringValue
		if err := stream.Receive(&req); err != nil {
			return err
		}
		return stream.Send(&wrapperspb.StringValue{Value: "unknown:" + req.Value})
	})
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	defer func() { _ = service.Shutdown(context.Background()) }()

	const procedure = "/acme.ping.v1.PingService/Unknown"
	call := newRawCall(t, conn, procedure, "unary")
	// No close-send: an RPC declared unary ends the request direction at its
	// first message. If the transport used the registry's (bidi) default, the
	// handler would block forever.
	call.open(&wrapperspb.StringValue{Value: "hi"}, nil)
	call.expect(frameReady)
	message := call.expect(frameMsg)
	if got := unmarshalString(t, message.payload); got != "unknown:hi" {
		t.Errorf("response = %q", got)
	}
	if endErr, _ := call.expectEnd(); endErr != nil {
		t.Errorf("end error = %v", endErr)
	}
	if spec := <-unknownSpec; spec.StreamType != connect.StreamTypeBidi {
		t.Errorf("unknown handler Spec.StreamType = %v, want bidi (core contract)", spec.StreamType)
	}
}

func TestServerConcurrencyLimit(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	release := make(chan struct{})
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: connect.Spec{Procedure: testPingProcedure, StreamType: connect.StreamTypeUnary},
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			return stream.Send(&wrapperspb.StringValue{Value: "ok"})
		},
	})
	service, err := legacyMount(conn, server, WithMaxConcurrentCalls(1))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	defer func() { _ = service.Shutdown(context.Background()) }()

	first := newRawCall(t, conn, testPingProcedure, "unary")
	first.open(&wrapperspb.StringValue{Value: "one"}, nil)
	first.expect(frameReady) // the first call holds the only slot

	second := newRawCall(t, conn, testPingProcedure, "unary")
	second.open(&wrapperspb.StringValue{Value: "two"}, nil)
	endErr, _ := second.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeResourceExhausted)
	second.expectSilence()

	close(release)
	first.expect(frameMsg)
	if endErr, _ := first.expectEnd(); endErr != nil {
		t.Errorf("first call end error = %v", endErr)
	}
	first.closeSend()
}

// TestServerConcurrencyLimitRejectsWithoutRouting checks the second half of
// M7-T2: a rejected call never gets a request route or any subscription, and
// the slot accounting returns to zero after the accepted calls finish.
//
// The service uses its own connection so that NumSubscriptions counts only
// server-side subscriptions. Both directions are pooled, so the count is one
// per mounted service plus the request-inbox pool, no matter how many calls run.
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
	service, err := legacyMount(serverConn, server, WithMaxConcurrentCalls(2))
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
	accepted := make([]*rawCall, 0, 2)
	for i := 0; i < 2; i++ {
		call := newRawCall(t, clientConn, testPingProcedure, "unary")
		call.open(&wrapperspb.StringValue{Value: "ok"}, nil)
		call.expect(frameReady)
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

	// The slot is taken, so these opens are rejected while the accepted calls
	// are still blocked. No ready frame may precede the end.
	for i := 0; i < 3; i++ {
		rejected := newRawCall(t, clientConn, testPingProcedure, "unary")
		rejected.open(&wrapperspb.StringValue{Value: "over"}, nil)
		endErr, _ := rejected.expectEnd()
		natstest.RequireCode(t, endErr, connect.CodeResourceExhausted)
		rejected.expectSilence()
	}
	if got, want := serverConn.NumSubscriptions(), baseline; got != want {
		t.Fatalf("subscriptions = %d after rejections, want %d (rejected calls add no subscriptions)", got, want)
	}

	close(release)
	for _, call := range accepted {
		call.expect(frameMsg)
		if endErr, _ := call.expectEnd(); endErr != nil {
			t.Errorf("accepted call end error = %v", endErr)
		}
		call.closeSend()
	}

	// Both slots are free again, so a later call is accepted.
	later := newRawCall(t, clientConn, testPingProcedure, "unary")
	later.open(&wrapperspb.StringValue{Value: "later"}, nil)
	later.expect(frameReady)
	later.expect(frameMsg)
	if endErr, _ := later.expectEnd(); endErr != nil {
		t.Errorf("later call end error = %v", endErr)
	}
	later.closeSend()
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
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	defer func() { _ = service.Shutdown(context.Background()) }()

	call := newRawCall(t, conn, testPingProcedure, "unary")
	call.open(&wrapperspb.StringValue{Value: "hello"}, nil)
	call.expect(frameReady)
	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeInternal)
	if got := endErr.Message(); got != "panic in server" {
		t.Errorf("panic message = %q, want a fixed message without the panic value", got)
	}
}

func TestServerServiceMismatchIsDropped(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	// "acme.ping.v1" is a strict prefix of "acme.ping.v1.PingService", so its
	// subscription also matches the Ping subject.
	server.Register(
		echoMethod(testPingProcedure, "pong:"),
		echoMethod("/acme.ping.v1/Other", "other:"),
	)
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	defer func() { _ = service.Shutdown(context.Background()) }()

	call := newRawCall(t, conn, testPingProcedure, "unary")
	call.open(&wrapperspb.StringValue{Value: "hi"}, nil)
	call.expect(frameReady)
	call.expect(frameMsg)
	if endErr, _ := call.expectEnd(); endErr != nil {
		t.Fatalf("end error = %v", endErr)
	}
	// The non-owning subscription must stay silent: a second end would race the
	// real one on the client.
	call.expectSilence()
}

func TestServerShutdownUnsubscribes(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	if err := service.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := service.Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}

	call := newRawCall(t, conn, testPingProcedure, "unary")
	call.open(&wrapperspb.StringValue{Value: "hi"}, nil)
	// Nothing is subscribed to the open subject any more, so the NATS server
	// answers the publish with a 503 status message.
	frame := call.next()
	if frame.status != "503" {
		t.Fatalf("status = %q, want 503", frame.status)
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
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}

	call := newRawCall(t, conn, testPingProcedure, "unary")
	call.open(&wrapperspb.StringValue{Value: "hi"}, nil)
	call.expect(frameReady)
	awaitClosed(t, started, "the handler to receive its request")

	if err := service.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeUnavailable)
}

func TestServerClientCancelSendsNoEnd(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: connect.Spec{Procedure: testPingProcedure, StreamType: connect.StreamTypeUnary},
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			<-ctx.Done()
			return ctx.Err()
		},
	})
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	defer func() { _ = service.Shutdown(context.Background()) }()

	call := newRawCall(t, conn, testPingProcedure, "unary")
	call.open(&wrapperspb.StringValue{Value: "hi"}, nil)
	call.expect(frameReady)
	call.cancel()
	// The client abandoned the call, so the server must not publish an end.
	call.expectSilence()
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
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	defer func() { _ = service.Shutdown(context.Background()) }()

	call := newRawCall(t, conn, testPingProcedure, "unary")
	call.open(&wrapperspb.StringValue{Value: "hi"}, nil)
	call.expect(frameReady)
	endErr, _ := call.expectEnd()
	// A remote error must not be forwarded verbatim: that would let one caller
	// speak in the service's name.
	natstest.RequireCode(t, endErr, connect.CodeInternal)
	if endErr.Message() != "" {
		t.Errorf("scrubbed message = %q, want empty", endErr.Message())
	}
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
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	defer func() { _ = service.Shutdown(context.Background()) }()

	call := newRawCall(t, conn, testPingProcedure, "unary")
	call.open(&wrapperspb.StringValue{Value: "hi"}, nil)
	call.expect(frameReady)
	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeUnknown)
	if endErr.Message() != "" {
		t.Errorf("message = %q, want empty so internal text stays local", endErr.Message())
	}
}

func TestServerHeadersWithoutMessage(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: connect.Spec{Procedure: testPingProcedure, StreamType: connect.StreamTypeUnary},
		Handler: func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			info, ok := connect.CallInfoForServerContext(ctx)
			if !ok {
				return connect.NewError(connect.CodeInternal, "missing CallInfo")
			}
			info.ResponseHeader().Set("X-Reason", "nope")
			info.ResponseTrailer().Set("X-Detail", "one")
			return connect.NewError(connect.CodePermissionDenied, "denied")
		},
	})
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	defer func() { _ = service.Shutdown(context.Background()) }()

	call := newRawCall(t, conn, testPingProcedure, "unary")
	call.open(&wrapperspb.StringValue{Value: "hi"}, nil)
	call.expect(frameReady)

	// The handler never sent a message, so the response headers still have to
	// reach the client: they travel in a headers frame ahead of end.
	headers := call.expect(frameHeaders)
	if got := headerValue(headers, headerResponsePrefix+"X-Reason"); got != "nope" {
		t.Errorf("response header = %q, want nope", got)
	}
	endErr, trailer := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodePermissionDenied)
	if endErr.Message() != "denied" {
		t.Errorf("end message = %q, want denied", endErr.Message())
	}
	if got := trailer.Get("X-Detail"); got != "one" {
		t.Errorf("trailer X-Detail = %q, want one", got)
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
			service, err := legacyMount(conn, server, testCase.options...)
			if err != nil {
				t.Fatalf("Mount: %v", err)
			}
			defer func() { _ = service.Shutdown(context.Background()) }()

			call := newRawCall(t, conn, testPingProcedure, "unary")
			call.openOn(call.subject, call.respInbox, call.openHeaders(true), testCase.payload)
			// The payload is decoded on the handler goroutine, after ready.
			call.expect(frameReady)
			endErr, _ := call.expectEnd()
			natstest.RequireCode(t, endErr, testCase.code)
			if !strings.Contains(endErr.Message(), testCase.want) {
				t.Errorf("message = %q, want it to contain %q", endErr.Message(), testCase.want)
			}
		})
	}
}

func TestServerCompressedRoundTrip(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := legacyMount(conn, server, WithCompressMinBytes(1))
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

	call := newRawCall(t, conn, testPingProcedure, "unary")
	headers := call.openHeaders(true)
	setHeader(headers, headerContentEncoding, "gzip")
	setHeaderList(headers, []string{"gzip"})
	setHeaderBool(headers, headerCompressed, true)
	call.openOn(call.subject, call.respInbox, headers, compressed.Bytes())

	ready := call.expect(frameReady)
	if got := headerValue(ready, headerContentEncoding); got != "gzip" {
		t.Errorf("ready content encoding = %q, want gzip", got)
	}
	message := call.expect(frameMsg)
	if got := headerValue(message, headerCompressed); got != "1" {
		t.Errorf("msg %s = %q, want 1", headerCompressed, got)
	}
	reader, err := gzip.NewReader(bytes.NewReader(message.payload))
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
	if endErr, _ := call.expectEnd(); endErr != nil {
		t.Errorf("end error = %v", endErr)
	}
}

// mountEcho mounts a single unary echo service and returns the running Service.
func mountEcho(t *testing.T, conn *nats.Conn) *Service {
	t.Helper()
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	return service
}
