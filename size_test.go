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
	"log/slog"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats-server/v2/server"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestReadLimitAboveMaxPayloadWarns pins the effective receive limit: the
// option may exceed the server's max_payload, but a message that large is
// rejected before it arrives, so the transport logs once instead of letting the
// operator believe the larger limit is in force. A limit that is reachable must
// not log anything, or the warning turns into noise.
func TestReadLimitAboveMaxPayloadWarns(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServerWithOptions(t, func(opts *server.Options) {
		opts.MaxPayload = 1024
	})

	above := &syncBuffer{}
	if _, err := NewTransport(
		conn,
		WithReadMaxBytes(1<<20),
		WithLogger(slog.New(slog.NewTextHandler(above, nil))),
	); err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	if !strings.Contains(above.String(), "max_payload") {
		t.Fatalf("NewTransport log has no max_payload warning:\n%s", above.String())
	}

	mountLogs := &syncBuffer{}
	service, err := Mount(
		conn,
		connect.NewServer(),
		WithReadMaxBytes(1<<20),
		WithLogger(slog.New(slog.NewTextHandler(mountLogs, nil))),
	)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })
	if !strings.Contains(mountLogs.String(), "max_payload") {
		t.Fatalf("Mount log has no max_payload warning:\n%s", mountLogs.String())
	}

	reachable := &syncBuffer{}
	if _, err := NewTransport(
		conn,
		WithReadMaxBytes(1024),
		WithLogger(slog.New(slog.NewTextHandler(reachable, nil))),
	); err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	if got := reachable.String(); got != "" {
		t.Fatalf("unexpected log output for a reachable limit: %s", got)
	}
}

// TestMountWarnsAboutLargeDefaultMemoryBudget pins the Mount-time warning for
// the default worst-case receive budget: 1024 concurrent calls x 16-message
// window x 1 MiB effective limit is about 16 GiB. That is an upper bound, not a
// working set, but it is easy to mistake for one; a configuration below 1 GiB
// must stay silent or the warning becomes background noise.
func TestMountWarnsAboutLargeDefaultMemoryBudget(t *testing.T) {
	t.Parallel()

	largeConn, _ := natstest.RunServer(t)
	large := &syncBuffer{}
	largeService, err := Mount(
		largeConn,
		connect.NewServer(),
		WithLogger(slog.New(slog.NewTextHandler(large, nil))),
	)
	if err != nil {
		t.Fatalf("Mount (defaults): %v", err)
	}
	t.Cleanup(func() { _ = largeService.Shutdown(context.Background()) })
	if !strings.Contains(large.String(), "memory budget") {
		t.Fatalf("Mount log has no memory budget warning:\n%s", large.String())
	}

	smallConn, _ := natstest.RunServer(t)
	small := &syncBuffer{}
	smallService, err := Mount(
		smallConn,
		connect.NewServer(),
		WithMaxConcurrentCalls(8),
		WithLogger(slog.New(slog.NewTextHandler(small, nil))),
	)
	if err != nil {
		t.Fatalf("Mount (narrow budget): %v", err)
	}
	t.Cleanup(func() { _ = smallService.Shutdown(context.Background()) })
	if got := small.String(); strings.Contains(got, "memory budget") {
		t.Fatalf("unexpected memory budget warning for a narrow configuration:\n%s", got)
	}
}

// TestMountWarnsAboutUnboundedMemoryBudget pins the configurations that used to
// skip the estimate entirely. With unlimited calls no finite total can be named,
// so the warning says the budget is unbounded; with no count window the
// per-stream byte budget is the bound, and a large one over few calls still
// trips the threshold.
func TestMountWarnsAboutUnboundedMemoryBudget(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		opts  []Option
		wants string
	}{
		{
			name:  "unlimited calls",
			opts:  []Option{WithMaxConcurrentCalls(0), WithWindow(2)},
			wants: "unbounded",
		},
		{
			name: "byte-only window",
			// 1 GiB fits in a 32-bit int; four calls still exceed the warning
			// threshold, so the byte-only branch runs on every architecture.
			opts:  []Option{WithWindow(0), WithStreamMaxBytes(1 << 30), WithMaxConcurrentCalls(4)},
			wants: "memory budget",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			conn, _ := natstest.RunServer(t)
			var log syncBuffer
			opts := append([]Option{WithLogger(slog.New(slog.NewTextHandler(&log, nil)))}, testCase.opts...)
			service, err := Mount(conn, connect.NewServer(), opts...)
			if err != nil {
				t.Fatalf("Mount: %v", err)
			}
			t.Cleanup(func() { _ = service.Shutdown(context.Background()) })
			if got := log.String(); !strings.Contains(got, testCase.wants) {
				t.Fatalf("Mount log has no %q warning:\n%s", testCase.wants, got)
			}
		})
	}
}

// TestMountWarnsAboutUnboundedCallDuration pins the Mount-time warning for a
// service with neither server-side call bound: WithMaxCallDuration and
// WithStreamIdleTimeout are both zero. Either bound silences the warning.
func TestMountWarnsAboutUnboundedCallDuration(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		opts  []Option
		wants bool
	}{
		{name: "neither bound", wants: true},
		{name: "max call duration", opts: []Option{WithMaxCallDuration(time.Second)}},
		{name: "stream idle timeout", opts: []Option{WithStreamIdleTimeout(time.Second)}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			conn, _ := natstest.RunServer(t)
			var log syncBuffer
			opts := append([]Option{WithLogger(slog.New(slog.NewTextHandler(&log, nil)))}, testCase.opts...)
			service, err := Mount(conn, connect.NewServer(), opts...)
			if err != nil {
				t.Fatalf("Mount: %v", err)
			}
			t.Cleanup(func() { _ = service.Shutdown(context.Background()) })
			got := strings.Contains(log.String(), msgCallDurationUnbounded)
			if got != testCase.wants {
				t.Fatalf("Mount logged duration warning = %v, want %v:\n%s", got, testCase.wants, log.String())
			}
		})
	}
}

// TestClientSendMaxBytes checks the client half of WithSendMaxBytes: a request
// over the limit fails in Send before any frame is published, so the server
// never sees the call, and the Transport still works for a later call.
func TestClientSendMaxBytes(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	invoked := make(chan struct{}, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			select {
			case invoked <- struct{}{}:
			default:
			}
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: req.Value})
		},
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn, WithSendMaxBytes(8))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	client := connect.NewClient(transport)

	var res wrapperspb.StringValue
	err = client.CallUnary(
		context.Background(),
		testSpec(),
		&wrapperspb.StringValue{Value: "far too long"},
		&res,
	)
	natstest.RequireCode(t, err, connect.CodeResourceExhausted)
	if !strings.Contains(err.Error(), "sendMaxBytes") {
		t.Errorf("error = %q, want it to mention sendMaxBytes", err)
	}
	// Nothing was published, so the handler cannot have run.
	select {
	case <-invoked:
		t.Fatal("server handler ran for a request the client rejected")
	default:
	}

	// The failed Send is a per-message error, not a broken Transport.
	if err := client.CallUnary(
		context.Background(),
		testSpec(),
		&wrapperspb.StringValue{Value: "ok"},
		&res,
	); err != nil {
		t.Fatalf("later call: %v", err)
	}
	if res.Value != "ok" {
		t.Fatalf("response = %q, want ok", res.Value)
	}
}

// TestClientSendMaxBytesCompressed checks that the limit applies to the bytes
// on the wire: a 4 KiB message that compresses below the limit is accepted.
// connect's sendMaxBytes has the same semantics.
func TestClientSendMaxBytesCompressed(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, ""))
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(
		conn,
		WithSendCompression("gzip"),
		WithCompressMinBytes(1),
		WithSendMaxBytes(128),
	)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	payload := strings.Repeat("x", 4096)
	var res wrapperspb.StringValue
	if err := connect.NewClient(transport).CallUnary(
		context.Background(),
		testSpec(),
		&wrapperspb.StringValue{Value: payload},
		&res,
	); err != nil {
		t.Fatalf("compressed request under the limit failed: %v", err)
	}
	if res.Value != payload {
		t.Fatalf("response length = %d, want %d", len(res.Value), len(payload))
	}
}

// TestServerSendMaxBytes checks the server half: a handler response over the
// limit makes Send fail with ResourceExhausted, and the status carries that
// code because the handler returns the error.
func TestServerSendMaxBytes(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: strings.Repeat("x", 32)})
		},
	})
	service, err := Mount(conn, server, WithSendMaxBytes(8))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.sendString("hi", nil)
	endErr := call.expectError()
	natstest.RequireCode(t, endErr, connect.CodeResourceExhausted)
	if !strings.Contains(endErr.Message(), "sendMaxBytes") {
		t.Errorf("end message = %q, want it to mention sendMaxBytes", endErr.Message())
	}
	call.expectSilence()
}

// TestClientMaxPayload checks the max_payload precheck on the client: nats.go
// refuses an oversized frame before it reaches the wire, and the transport maps
// that to ResourceExhausted instead of a generic publish failure.
func TestClientMaxPayload(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServerWithOptions(t, func(opts *server.Options) {
		opts.MaxPayload = 1024
	})
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, ""))
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	var res wrapperspb.StringValue
	err = connect.NewClient(transport).CallUnary(
		context.Background(),
		testSpec(),
		&wrapperspb.StringValue{Value: strings.Repeat("x", 4096)},
		&res,
	)
	natstest.RequireCode(t, err, connect.CodeResourceExhausted)
	if !strings.Contains(err.Error(), "maximum payload") {
		t.Errorf("error = %q, want it to mention the NATS maximum payload", err)
	}
}

// TestServerHeaderLimit checks the default request header budget: metadata that
// pushes the single request over 64 KiB is rejected before the handler runs, so
// the client sees one status message.
func TestServerHeaderLimit(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawUnaryCall(t, conn, testPingProcedure)
	headers := call.headers()
	setHeader(headers, headerRequestPrefix+"X-Big", strings.Repeat("x", defaultHeaderMaxBytes))
	call.publish(
		call.subject,
		call.respInbox,
		headers,
		marshalString(t, &wrapperspb.StringValue{Value: "hi"}),
	)
	endErr := call.expectError()
	natstest.RequireCode(t, endErr, connect.CodeResourceExhausted)
	if !strings.Contains(endErr.Message(), "header") {
		t.Errorf("end message = %q, want it to mention headers", endErr.Message())
	}
	call.expectSilence()
}

// TestServerHeaderLimitOption checks that WithHeaderMaxBytes replaces the
// default on both sides of the boundary: a request under the limit is served
// and one over it is rejected.
func TestServerHeaderLimitOption(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	const limit = 1024
	service, err := Mount(conn, server, WithHeaderMaxBytes(limit))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	under := newRawUnaryCall(t, conn, testPingProcedure)
	headers := under.headers()
	setHeader(headers, headerRequestPrefix+"X-Fill", strings.Repeat("x", limit/2))
	under.publish(
		under.subject,
		under.respInbox,
		headers,
		marshalString(t, &wrapperspb.StringValue{Value: "hi"}),
	)
	under.expectSuccess()

	over := newRawUnaryCall(t, conn, testPingProcedure)
	headers = over.headers()
	setHeader(headers, headerRequestPrefix+"X-Fill", strings.Repeat("x", limit*2))
	over.publish(
		over.subject,
		over.respInbox,
		headers,
		marshalString(t, &wrapperspb.StringValue{Value: "hi"}),
	)
	natstest.RequireCode(t, over.expectError(), connect.CodeResourceExhausted)
}

// bigResponseHeaderMethod returns a unary method that sets a response header of
// size bytes, so the client's inbound header budget has something to reject.
func bigResponseHeaderMethod(size int) connect.Method {
	return connect.Method{
		Spec: testSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			info, ok := connect.CallInfoForServerContext(ctx)
			if !ok {
				return connect.NewError(connect.CodeInternal, "missing CallInfo")
			}
			info.ResponseHeader().Set("X-Big", strings.Repeat("x", size))
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "ok"})
		},
	}
}

// TestClientHeaderLimit checks the client half: response metadata over the
// client's budget fails the call with ResourceExhausted.
func TestClientHeaderLimit(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(bigResponseHeaderMethod(2048))
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn, WithHeaderMaxBytes(1024))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	var res wrapperspb.StringValue
	err = connect.NewClient(transport).CallUnary(
		context.Background(),
		testSpec(),
		&wrapperspb.StringValue{Value: "hi"},
		&res,
	)
	natstest.RequireCode(t, err, connect.CodeResourceExhausted)
	if !strings.Contains(err.Error(), "header") {
		t.Errorf("error = %q, want it to mention headers", err)
	}
}

// TestServerStreamHeaderLimit checks that the budget covers frames after open:
// a later request message carrying over-budget metadata is rejected by the
// stream itself, not only by the dispatcher.
func TestServerStreamHeaderLimit(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var msg wrapperspb.StringValue
			if err := stream.Receive(&msg); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "unreachable"})
		},
	})
	service, err := Mount(conn, server, WithHeaderMaxBytes(1024))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testBidiProcedure, "bidi")
	call.open(nil, nil)
	call.expect(frameReady)

	headers := map[string][]string{}
	setHeader(headers, headerFrame, frameMsg.String())
	setHeaderInt(headers, headerSeq, 1)
	setHeader(headers, headerRequestPrefix+"X-Big", strings.Repeat("x", 2048))
	call.publish(call.reqInbox, "", headers, marshalString(t, &wrapperspb.StringValue{Value: "hi"}))
	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeResourceExhausted)
}

// TestClientHeaderLimitDisabled checks that WithHeaderMaxBytes(0) turns the
// budget off: the same response metadata the previous test rejects is accepted.
func TestClientHeaderLimitDisabled(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(bigResponseHeaderMethod(2048))
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn, WithHeaderMaxBytes(0))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	ctx, info := connect.NewClientContext(context.Background())
	var res wrapperspb.StringValue
	if err := connect.NewClient(transport).CallUnary(
		ctx,
		testSpec(),
		&wrapperspb.StringValue{Value: "hi"},
		&res,
	); err != nil {
		t.Fatalf("call with the limit disabled: %v", err)
	}
	if got := info.ResponseHeader().Get("X-Big"); len(got) != 2048 {
		t.Fatalf("response header length = %d, want 2048", len(got))
	}
}

// TestServerMaxPayload checks the same precheck on the server side: an
// oversized response fails in Send and reaches the client as a status message.
func TestServerMaxPayload(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServerWithOptions(t, func(opts *server.Options) {
		opts.MaxPayload = 1024
	})
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: strings.Repeat("x", 4096)})
		},
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.sendString("hi", nil)
	endErr := call.expectError()
	natstest.RequireCode(t, endErr, connect.CodeResourceExhausted)
	if !strings.Contains(endErr.Message(), "maximum payload") {
		t.Errorf("end message = %q, want it to mention the NATS maximum payload", endErr.Message())
	}
	call.expectSilence()
}

// compressedBomb is the payload the decoded-size tests send: one MiB of the same
// byte compresses to about a kilobyte, so it passes both the NATS max_payload
// precheck and the stream byte budget and only the decoded-size check can stop
// it.
func compressedBomb() *wrapperspb.StringValue {
	return &wrapperspb.StringValue{Value: strings.Repeat("x", 1<<20)}
}

// TestServerRejectsCompressedRequestOverReadLimit checks the decoded-size rule on
// the server's unary request path. decompressMessage runs inside Receive, so the
// handler is entered and its Receive returns the error; the client sees one
// status message with that code.
func TestServerRejectsCompressedRequestOverReadLimit(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			return stream.Receive(&req)
		},
	})
	service, err := Mount(conn, server, WithReadMaxBytes(1024))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn, WithSendCompression("gzip"), WithCompressMinBytes(1))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	var res wrapperspb.StringValue
	err = connect.NewClient(transport).CallUnary(
		context.Background(),
		testSpec(),
		compressedBomb(),
		&res,
	)
	natstest.RequireCode(t, err, connect.CodeResourceExhausted)
	if !strings.Contains(err.Error(), "larger than configured max") {
		t.Errorf("error = %q, want it to mention the configured max", err)
	}
}

// TestClientRejectsCompressedResponseOverReadLimit checks the same rule on the
// client's response path: the server compresses a one MiB response, the transport
// only accepts one KiB decoded, and the call fails instead of allocating the
// expansion.
func TestClientRejectsCompressedResponseOverReadLimit(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			return stream.Send(compressedBomb())
		},
	})
	service, err := Mount(conn, server, WithCompressMinBytes(1))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(
		conn,
		WithReadMaxBytes(1024),
		WithSendCompression("gzip"),
		WithCompressMinBytes(1),
	)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	var res wrapperspb.StringValue
	err = connect.NewClient(transport).CallUnary(
		context.Background(),
		testSpec(),
		&wrapperspb.StringValue{Value: "hi"},
		&res,
	)
	natstest.RequireCode(t, err, connect.CodeResourceExhausted)
	if !strings.Contains(err.Error(), "larger than configured max") {
		t.Errorf("error = %q, want it to mention the configured max", err)
	}
}

// TestServerRejectsCompressedStreamMessageOverReadLimit checks the framed path:
// the stream budget counts the bytes on the wire, so a compressed bomb passes
// admission and the decoded-size check in Receive is the only bound left.
func TestServerRejectsCompressedStreamMessageOverReadLimit(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "unexpected"})
		},
	})
	service, err := Mount(conn, server, WithReadMaxBytes(1024))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn, WithSendCompression("gzip"), WithCompressMinBytes(1))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	stream, err := connect.NewClient(transport).CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	if err := stream.Send(compressedBomb()); err != nil {
		t.Fatalf("Send: %v", err)
	}
	var res wrapperspb.StringValue
	natstest.RequireCode(t, stream.Receive(&res), connect.CodeResourceExhausted)
}
