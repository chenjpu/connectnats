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
	"context"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connectnats/internal/natstest"
	"github.com/nats-io/nats-server/v2/server"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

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
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := legacyNewTransport(conn, WithSendMaxBytes(8))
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
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := legacyNewTransport(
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
// limit makes Send fail with ResourceExhausted, and the end frame carries that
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
	service, err := legacyMount(conn, server, WithSendMaxBytes(8))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testPingProcedure, "unary")
	call.open(&wrapperspb.StringValue{Value: "hi"}, nil)
	call.expect(frameReady)
	endErr, _ := call.expectEnd()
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
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := legacyNewTransport(conn)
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

// TestServerMaxPayload checks the same precheck on the server side: an
// oversized response fails in Send and reaches the client as an end frame.
// TestServerOpenHeaderLimit checks the default per-frame header budget: request
// metadata that pushes the open frame's headers over 64 KiB is rejected before
// ready, so the client sees only an end frame.
func TestServerOpenHeaderLimit(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testPingProcedure, "unary")
	headers := call.openHeaders(true)
	setHeader(headers, headerRequestPrefix+"X-Big", strings.Repeat("x", defaultHeaderMaxBytes))
	call.openOn(
		call.subject,
		call.respInbox,
		headers,
		marshalString(t, &wrapperspb.StringValue{Value: "hi"}),
	)
	// expectEnd also proves no ready frame came first.
	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeResourceExhausted)
	if !strings.Contains(endErr.Message(), "header") {
		t.Errorf("end message = %q, want it to mention headers", endErr.Message())
	}
}

// TestServerOpenHeaderLimitOption checks that WithHeaderMaxBytes replaces the
// default on both sides of the boundary: a frame under the limit is served and
// one over it is rejected.
func TestServerOpenHeaderLimitOption(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	const limit = 1024
	service, err := legacyMount(conn, server, WithHeaderMaxBytes(limit))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	under := newRawCall(t, conn, testPingProcedure, "unary")
	headers := under.openHeaders(true)
	setHeader(headers, headerRequestPrefix+"X-Fill", strings.Repeat("x", limit/2))
	under.openOn(
		under.subject,
		under.respInbox,
		headers,
		marshalString(t, &wrapperspb.StringValue{Value: "hi"}),
	)
	under.expect(frameReady)
	under.expect(frameMsg)
	if endErr, _ := under.expectEnd(); endErr != nil {
		t.Fatalf("under-limit call failed: %v", endErr)
	}

	over := newRawCall(t, conn, testPingProcedure, "unary")
	headers = over.openHeaders(true)
	setHeader(headers, headerRequestPrefix+"X-Fill", strings.Repeat("x", limit*2))
	over.openOn(
		over.subject,
		over.respInbox,
		headers,
		marshalString(t, &wrapperspb.StringValue{Value: "hi"}),
	)
	endErr, _ := over.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeResourceExhausted)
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
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := legacyNewTransport(conn, WithHeaderMaxBytes(1024))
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
	service, err := legacyMount(conn, server, WithHeaderMaxBytes(1024))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testBidiProcedure, "bidi")
	call.open(nil, nil)
	call.expect(frameReady)

	headers := map[string][]string{}
	setHeader(headers, headerFrame, string(frameMsg))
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
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := legacyNewTransport(conn, WithHeaderMaxBytes(0))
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
// oversized response fails in Send and reaches the client as an end frame.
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
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testPingProcedure, "unary")
	call.open(&wrapperspb.StringValue{Value: "hi"}, nil)
	call.expect(frameReady)
	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeResourceExhausted)
	if !strings.Contains(endErr.Message(), "maximum payload") {
		t.Errorf("end message = %q, want it to mention the NATS maximum payload", endErr.Message())
	}
}
