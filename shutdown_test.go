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
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// shutdownMethod is a unary method whose handler runs fn after receiving the
// request. It closes started, when non-nil, between receiving and running fn so
// a test can wait for the handler to be past Receive before it shuts down. That
// matters because a context canceled before Receive makes the handler return
// immediately, which would skip the behavior under test.
func shutdownMethod(procedure string, started chan struct{}, fn func(context.Context) error) connect.Method {
	return connect.Method{
		Spec: connect.Spec{Procedure: procedure, StreamType: connect.StreamTypeUnary},
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			if started != nil {
				close(started)
			}
			return fn(ctx)
		},
	}
}

// awaitClosed fails the test if ch is not closed within five seconds.
func awaitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// TestServerShutdownWaitsForHandler is M7-T1: Shutdown cancels the handler
// context and does not return until the handler has actually exited.
func TestServerShutdownWaitsForHandler(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	const releaseDelay = 100 * time.Millisecond
	started := make(chan struct{})
	server := connect.NewServer()
	server.Register(shutdownMethod(testPingProcedure, started, func(ctx context.Context) error {
		<-ctx.Done()
		// A handler that needs a moment to unwind must still be awaited.
		time.Sleep(releaseDelay)
		return ctx.Err()
	}))
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.sendString("hi", nil)
	awaitClosed(t, started, "the handler to receive its request")

	start := time.Now()
	if err := service.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if elapsed := time.Since(start); elapsed < releaseDelay/2 {
		t.Fatalf("Shutdown returned after %v, want it to wait for the handler", elapsed)
	}
	natstest.RequireCode(t, call.expectError(), connect.CodeUnavailable)
}

// TestServerShutdownRespectsContext is the deadline half of M7-T1: a handler
// that ignores cancellation cannot keep Shutdown past its context, and a later
// Shutdown still waits for the handler to finish.
func TestServerShutdownRespectsContext(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	gate := make(chan struct{})
	started := make(chan struct{})
	server := connect.NewServer()
	server.Register(shutdownMethod(testPingProcedure, started, func(context.Context) error {
		<-gate
		return nil
	}))
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.sendString("hi", nil)
	awaitClosed(t, started, "the handler to receive its request")

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = service.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("Shutdown took %v after its context expired", elapsed)
	}
	// The status response was published before Shutdown started waiting.
	natstest.RequireCode(t, call.expectError(), connect.CodeUnavailable)

	// Releasing the handler drains the service, so the next Shutdown returns.
	close(gate)
	if err := service.Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
}

// TestServerShutdownConcurrentCallersWait is M7-T1's concurrency rule: a second
// Shutdown that arrives while calls are still unwinding waits for the same
// completion instead of returning immediately.
func TestServerShutdownConcurrentCallersWait(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	release := make(chan struct{})
	started := make(chan struct{})
	server := connect.NewServer()
	server.Register(shutdownMethod(testPingProcedure, started, func(ctx context.Context) error {
		<-ctx.Done()
		<-release
		return ctx.Err()
	}))
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.sendString("hi", nil)
	awaitClosed(t, started, "the handler to receive its request")

	first := make(chan error, 1)
	go func() { first <- service.Shutdown(context.Background()) }()
	// Seeing the status response proves the first Shutdown has canceled the
	// handler; it is now blocked on release.
	natstest.RequireCode(t, call.expectError(), connect.CodeUnavailable)

	second := make(chan error, 1)
	go func() { second <- service.Shutdown(context.Background()) }()
	select {
	case err := <-second:
		t.Fatalf("second Shutdown returned %v before the handler finished", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(release)
	select {
	case err := <-second:
		if err != nil {
			t.Fatalf("second Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second Shutdown did not return after the handler finished")
	}
	if err := <-first; err != nil {
		t.Fatalf("first Shutdown: %v", err)
	}
}

// TestServerShutdownClientRetriesElsewhere is M7-T10: during a rolling restart
// an in-flight call is ended with Unavailable, and the client's retry reaches
// the replacement instance and succeeds.
func TestServerShutdownClientRetriesElsewhere(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	started := make(chan struct{})
	draining := connect.NewServer()
	draining.Register(shutdownMethod(testPingProcedure, started, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}))
	oldService, err := Mount(conn, draining)
	if err != nil {
		t.Fatalf("Mount draining: %v", err)
	}
	t.Cleanup(func() { _ = oldService.Shutdown(context.Background()) })

	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	client := connect.NewClient(transport)

	// Only the draining instance is subscribed, so this call is guaranteed to
	// land on it.
	var inFlight wrapperspb.StringValue
	callErr := make(chan error, 1)
	go func() {
		callErr <- client.CallUnary(
			context.Background(),
			testSpec(),
			&wrapperspb.StringValue{Value: "in flight"},
			&inFlight,
		)
	}()
	awaitClosed(t, started, "the draining handler to receive its request")

	// The replacement joins the same queue group before the old instance
	// leaves, so the subject is never without a subscriber.
	replacement := connect.NewServer()
	replacement.Register(echoMethod(testPingProcedure, "pong:"))
	newService, err := Mount(conn, replacement)
	if err != nil {
		t.Fatalf("Mount replacement: %v", err)
	}
	t.Cleanup(func() { _ = newService.Shutdown(context.Background()) })

	if err := oldService.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	select {
	case err := <-callErr:
		natstest.RequireCode(t, err, connect.CodeUnavailable)
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight call did not fail after its instance shut down")
	}

	// The retry uses the same Transport and reaches the replacement.
	var retry wrapperspb.StringValue
	if err := client.CallUnary(
		context.Background(),
		testSpec(),
		&wrapperspb.StringValue{Value: "retry"},
		&retry,
	); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if got, want := retry.Value, "pong:retry"; got != want {
		t.Fatalf("retry response = %q, want %q", got, want)
	}
}

// TestServerShutdownIdleIgnoresExpiredContext checks that completion wins over
// an expired context: with no calls to drain, Shutdown succeeds even when its
// context is already canceled.
func TestServerShutdownIdleIgnoresExpiredContext(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := service.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown = %v, want nil when nothing is in flight", err)
	}
}

// TestShutdownKeepsPeerCanceledOutcome pins that a shutdown does not rewrite
// the terminal reason of a call the peer already canceled. Service.Shutdown
// calls abortWith on every call still registered; a canceled call is removed
// only after its handler returns, so that abort can run with the cancel frame
// already processed. It must leave Canceled in place instead of publishing an
// Unavailable status, which would both add a frame after the cancel and make
// Metrics disagree with the code the handler observed.
//
// The handler is held on release after its context ends, so abortWith runs
// while the call is still registered. Shutdown would make the same call, but
// its own snapshot is not observable from the test.
func TestShutdownKeepsPeerCanceledOutcome(t *testing.T) {
	t.Parallel()

	t.Run("frame", func(t *testing.T) {
		release := make(chan struct{})
		started := make(chan struct{})
		var code atomic.Int32
		server := connect.NewServer()
		server.Register(connect.Method{
			Spec: bidiSpec(),
			Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.Int32Value
				if err := stream.Receive(&req); err != nil {
					return err
				}
				if err := stream.Send(&wrapperspb.Int32Value{Value: req.Value}); err != nil {
					return err
				}
				close(started)
				<-ctx.Done()
				<-release
				return ctx.Err()
			},
		})
		service, transport, _, _ := startServicePoolPair(t, server, WithMetrics(Metrics{
			StreamEnded: func(info StreamMetrics, err *connect.Error) {
				if info.Server {
					code.Store(int32(connect.CodeOf(err)))
				}
			},
		}))
		stream, err := transport.NewClientStream(context.Background(), bidiSpec())
		if err != nil {
			t.Fatalf("NewClientStream: %v", err)
		}
		if err := stream.Send(&wrapperspb.Int32Value{Value: 1}); err != nil {
			t.Fatalf("Send: %v", err)
		}
		var echo wrapperspb.Int32Value
		if err := stream.Receive(&echo); err != nil {
			t.Fatalf("Receive: %v", err)
		}
		awaitClosed(t, started, "the handler to receive its request")

		service.mu.Lock()
		if live := len(service.streams); live != 1 {
			service.mu.Unlock()
			t.Fatalf("live streams = %d, want 1", live)
		}
		var live *serverStream
		for stream := range service.streams {
			live = stream
		}
		service.mu.Unlock()

		live.peerCanceled()
		live.abortWith(errorf(connect.CodeUnavailable, "server is shutting down"))
		close(release)

		eventually(t, 5*time.Second, "the server StreamEnded callback", func() bool {
			return code.Load() != 0
		})
		if got := connect.Code(code.Load()); got != connect.CodeCanceled {
			t.Fatalf("server StreamEnded code = %v, want canceled", got)
		}
		if err := transport.Close(); err != nil {
			t.Fatalf("Transport.Close: %v", err)
		}
	})

	t.Run("unary", func(t *testing.T) {
		release := make(chan struct{})
		started := make(chan struct{})
		var code atomic.Int32
		server := connect.NewServer()
		server.Register(shutdownMethod(testPingProcedure, started, func(ctx context.Context) error {
			<-ctx.Done()
			<-release
			return ctx.Err()
		}))
		service, transport, _, _ := startServicePoolPair(t, server, WithMetrics(Metrics{
			StreamEnded: func(info StreamMetrics, err *connect.Error) {
				if info.Server {
					code.Store(int32(connect.CodeOf(err)))
				}
			},
		}))
		client := connect.NewClient(transport)
		results := make(chan error, 1)
		go func() {
			var out wrapperspb.StringValue
			results <- client.CallUnary(
				context.Background(),
				testSpec(),
				&wrapperspb.StringValue{Value: "hi"},
				&out,
			)
		}()
		awaitClosed(t, started, "the handler to receive its request")

		calls := service.snapshotUnaryCalls()
		if len(calls) != 1 {
			t.Fatalf("live unary calls = %d, want 1", len(calls))
		}
		calls[0].cancelFromPeer()
		calls[0].abortWith(errorf(connect.CodeUnavailable, "server is shutting down"))
		close(release)

		eventually(t, 5*time.Second, "the server StreamEnded callback", func() bool {
			return code.Load() != 0
		})
		if got := connect.Code(code.Load()); got != connect.CodeCanceled {
			t.Fatalf("server StreamEnded code = %v, want canceled", got)
		}
		if err := transport.Close(); err != nil {
			t.Fatalf("Transport.Close: %v", err)
		}
		select {
		case err := <-results:
			natstest.RequireCode(t, err, connect.CodeCanceled)
		case <-time.After(5 * time.Second):
			t.Fatal("the call did not end after Transport.Close")
		}
	})
}
