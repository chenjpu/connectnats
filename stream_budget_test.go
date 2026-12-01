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

// TestDefaultSizeLimits pins the v0.2 defaults: per-message limits mirror
// connect's HTTP transports (4 MiB), while the per-stream byte budget is off
// because the default message window already bounds buffering.
func TestDefaultSizeLimits(t *testing.T) {
	t.Parallel()
	opts, err := newOptions(nil)
	if err != nil {
		t.Fatalf("newOptions: %v", err)
	}
	if got, want := opts.readMaxBytes, 4<<20; got != want {
		t.Errorf("readMaxBytes = %d, want %d", got, want)
	}
	if got := opts.streamMaxBytes; got != 0 {
		t.Errorf("streamMaxBytes = %d, want 0 (disabled)", got)
	}
	if got, want := opts.window, defaultWindow; got != want {
		t.Errorf("window = %d, want %d", got, want)
	}
}

// TestUnlimitedWindowRequiresStreamMaxBytes checks the one configuration that
// has no other bound on pending messages: an unlimited count window without a
// byte budget is rejected on both sides.
func TestUnlimitedWindowRequiresStreamMaxBytes(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	if _, err := legacyNewTransport(conn, WithWindow(0)); err == nil {
		t.Fatal("NewTransport(WithWindow(0)) succeeded without a byte budget")
	} else if !strings.Contains(err.Error(), "WithStreamMaxBytes") {
		t.Fatalf("error = %q, want it to mention WithStreamMaxBytes", err)
	}

	mount := func() error {
		rpcServer := connect.NewServer()
		rpcServer.Register(echoMethod(testPingProcedure, ""))
		_, err := legacyMount(conn, rpcServer, WithWindow(0))
		return err
	}
	if err := mount(); err == nil {
		t.Fatal("Mount(WithWindow(0)) succeeded without a byte budget")
	}

	if _, err := legacyNewTransport(conn, WithWindow(0), WithStreamMaxBytes(1<<20)); err != nil {
		t.Fatalf("NewTransport with an explicit budget: %v", err)
	}
}

// TestStreamBudgetClientRejectsSlowConsumer checks the client half: with the
// count window disabled, responses that pile up past the byte budget fail the
// call with ResourceExhausted instead of growing without limit.
func TestStreamBudgetClientRejectsSlowConsumer(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	const (
		messageSize = 512 << 10
		budget      = 1 << 20
	)
	sent := make(chan struct{})
	rpcServer := connect.NewServer()
	rpcServer.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			defer close(sent)
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			for i := 0; i < 3; i++ {
				if err := stream.Send(&wrapperspb.StringValue{
					Value: strings.Repeat("x", messageSize),
				}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	service, err := legacyMount(conn, rpcServer, WithWindow(0), WithStreamMaxBytes(budget), WithCompressMinBytes(1<<30))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := legacyNewTransport(conn, WithWindow(0), WithStreamMaxBytes(budget), WithCompressMinBytes(1<<30))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	stream, err := connect.NewClient(transport).CallServerStream(
		context.Background(),
		serverStreamSpec(),
		&wrapperspb.StringValue{Value: "hi"},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	defer func() { _ = stream.Close() }()

	// Do not consume until the stream ends. The queue holds at most two
	// messages (1 MiB), so the reader must reject the third; waiting on the
	// stream's own condition makes the test independent of reader scheduling.
	<-sent
	cs, ok := stream.(*clientStream)
	if !ok {
		t.Fatalf("stream is %T, want *clientStream", stream)
	}
	cs.mu.Lock()
	for !cs.terminal {
		cs.cond.Wait()
	}
	cs.mu.Unlock()
	var res wrapperspb.StringValue
	natstest.RequireCode(t, stream.Receive(&res), connect.CodeResourceExhausted)
}

// TestStreamBudgetServerRejectsOversizedRequest checks the server half: one
// request larger than the budget is rejected by the stream reader before the
// handler can consume it.
func TestStreamBudgetServerRejectsOversizedRequest(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	const (
		messageSize = 512 << 10
		budget      = 256 << 10
	)
	rpcServer := connect.NewServer()
	rpcServer.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			return stream.Receive(&req)
		},
	})
	service, err := legacyMount(conn, rpcServer, WithWindow(0), WithStreamMaxBytes(budget), WithCompressMinBytes(1<<30))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := legacyNewTransport(conn, WithWindow(0), WithStreamMaxBytes(budget), WithCompressMinBytes(1<<30))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	stream, err := connect.NewClient(transport).CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	defer func() { _ = stream.Close() }()

	// Send failures depend on whether the rejection wins the race with this
	// call; the Receive below is the observable assertion either way.
	_ = stream.Send(&wrapperspb.StringValue{Value: strings.Repeat("x", messageSize)})
	_ = stream.CloseSend()
	var res wrapperspb.StringValue
	natstest.RequireCode(t, stream.Receive(&res), connect.CodeResourceExhausted)
}

// TestStreamBudgetRejectsOversizedUnaryRequest checks the dispatcher precheck:
// the message embedded in open is measured before a slot or subscription is
// created, so the handler never runs.
func TestStreamBudgetRejectsOversizedUnaryRequest(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServerWithOptions(t, func(opts *server.Options) {
		opts.MaxPayload = 8 << 20
	})
	invoked := make(chan struct{}, 1)
	rpcServer := connect.NewServer()
	rpcServer.Register(connect.Method{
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
			return stream.Send(&wrapperspb.StringValue{Value: "ok"})
		},
	})
	service, err := legacyMount(conn, rpcServer, WithStreamMaxBytes(1<<20))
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
		&wrapperspb.StringValue{Value: strings.Repeat("x", 2<<20)},
		&res,
	)
	natstest.RequireCode(t, err, connect.CodeResourceExhausted)
	select {
	case <-invoked:
		t.Fatal("handler ran for a request the dispatcher rejected")
	default:
	}
}

// TestStreamBudgetCountsOnlyPendingBytes checks the budget is a buffer bound,
// not a stream-size bound: a stream whose total exceeds the budget succeeds as
// long as the window keeps the unconsumed queue below it.
func TestStreamBudgetCountsOnlyPendingBytes(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	const (
		messageSize = 256 << 10
		messages    = 8 // 2 MiB total, twice the budget
		budget      = 1 << 20
	)
	rpcServer := connect.NewServer()
	rpcServer.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			for i := 0; i < messages; i++ {
				if err := stream.Send(&wrapperspb.StringValue{
					Value: strings.Repeat("x", messageSize),
				}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	options := []Option{WithWindow(2), WithStreamMaxBytes(budget), WithCompressMinBytes(1 << 30)}
	service, err := legacyMount(conn, rpcServer, options...)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := legacyNewTransport(conn, options...)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	stream, err := connect.NewClient(transport).CallServerStream(
		context.Background(),
		serverStreamSpec(),
		&wrapperspb.StringValue{Value: "hi"},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	defer func() { _ = stream.Close() }()

	for i := 0; i < messages; i++ {
		var res wrapperspb.StringValue
		if err := stream.Receive(&res); err != nil {
			t.Fatalf("Receive %d: %v", i, err)
		}
		if len(res.Value) != messageSize {
			t.Fatalf("message %d length = %d, want %d", i, len(res.Value), messageSize)
		}
	}
}

// TestDefaultReadMaxBytes checks the 4 MiB default end to end: a request over
// it is rejected with ResourceExhausted, the same code connect's HTTP
// transports use.
func TestDefaultReadMaxBytes(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServerWithOptions(t, func(opts *server.Options) {
		opts.MaxPayload = 8 << 20
	})
	rpcServer := connect.NewServer()
	rpcServer.Register(echoMethod(testPingProcedure, ""))
	service, err := legacyMount(conn, rpcServer)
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
		&wrapperspb.StringValue{Value: strings.Repeat("x", 5<<20)},
		&res,
	)
	natstest.RequireCode(t, err, connect.CodeResourceExhausted)
	if !strings.Contains(err.Error(), "configured max") {
		t.Errorf("error = %q, want it to mention the configured per-message max", err)
	}
}
