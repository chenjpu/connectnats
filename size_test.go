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
	"github.com/nats-io/nats-server/v2/server"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"connectrpc.com/connectnats/internal/natstest"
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
	service, err := Mount(conn, server, WithSendMaxBytes(8))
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
	service, err := Mount(conn, server)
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
