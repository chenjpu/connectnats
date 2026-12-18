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
	"errors"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// blockingBidiMethod receives one message, echoes it so the client knows the
// handshake completed, and then blocks until the call context ends. It gives
// Close and Shutdown a call that is genuinely in flight with ready already
// observed by the client.
func blockingBidiMethod(started, done chan struct{}) connect.Method {
	return connect.Method{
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
			close(done)
			return ctx.Err()
		},
	}
}

// openBlockingBidi starts the one call the close tests act on.
func openBlockingBidi(t *testing.T, transport *Transport) connect.ClientStream {
	t.Helper()
	stream, err := transport.NewClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	if err := stream.Send(&wrapperspb.Int32Value{Value: 1}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	// Receiving the echo proves ready arrived, which is what lets Close send a
	// cancel instead of waiting out the opening grace period.
	var echo wrapperspb.Int32Value
	if err := stream.Receive(&echo); err != nil {
		t.Fatalf("Receive: %v", err)
	}
	return stream
}

// TestTransportCloseAbortsInflightCalls checks the client half of ADR-027:
// Close ends the call with CodeCanceled, tells the handler to stop, releases the
// response inbox, and leaves the caller's NATS connection open.
func TestTransportCloseAbortsInflightCalls(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	done := make(chan struct{})
	server := connect.NewServer()
	server.Register(blockingBidiMethod(started, done))
	transport := startService(t, server)
	conn := transport.conn
	baseline := conn.NumSubscriptions()

	stream := openBlockingBidi(t, transport)
	awaitClosed(t, started, "the handler to receive its request")
	// The fixture shares one connection between the client and the service, but
	// both inboxes are pooled now, so an in-flight call adds no subscription.
	if got := conn.NumSubscriptions(); got != baseline {
		t.Fatalf("subscriptions = %d with one call in flight, want %d", got, baseline)
	}

	if err := transport.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if conn.IsClosed() {
		t.Fatal("Close closed the caller's NATS connection")
	}

	var res wrapperspb.Int32Value
	if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeCanceled {
		t.Fatalf("Receive after Close = %v, want canceled", err)
	}
	awaitClosed(t, done, "the handler to observe cancellation")
	// Close releases the pool subscription too, so the count drops one below
	// the baseline captured while the Transport was open.
	eventually(t, 5*time.Second, "subscriptions to return to the baseline", func() bool {
		return conn.NumSubscriptions() == baseline-1
	})
}

// TestTransportCloseIsIdempotent checks that concurrent Close calls agree and
// wait for the same completion.
func TestTransportCloseIsIdempotent(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	done := make(chan struct{})
	server := connect.NewServer()
	server.Register(blockingBidiMethod(started, done))
	transport := startService(t, server)

	stream := openBlockingBidi(t, transport)
	awaitClosed(t, started, "the handler to receive its request")

	const callers = 8
	errs := make(chan error, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- transport.Close()
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	}

	var res wrapperspb.Int32Value
	if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeCanceled {
		t.Fatalf("Receive after Close = %v, want canceled", err)
	}
	awaitClosed(t, done, "the handler to observe cancellation")
}

// TestTransportCloseRejectsNewCalls checks that a closed transport fails fast
// without subscribing, so it cannot leak an inbox per rejected attempt.
func TestTransportCloseRejectsNewCalls(t *testing.T) {
	t.Parallel()
	transport := startService(t, connect.NewServer())
	if err := transport.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	baseline := transport.conn.NumSubscriptions()

	stream, err := transport.NewClientStream(context.Background(), testSpec())
	if connect.CodeOf(err) != connect.CodeCanceled {
		t.Fatalf("NewClientStream on a closed transport = %v, want canceled", err)
	}
	if stream != nil {
		t.Fatalf("NewClientStream on a closed transport = %v, want nil", stream)
	}
	if got := transport.conn.NumSubscriptions(); got != baseline {
		t.Fatalf("subscriptions = %d after a rejected call, want %d", got, baseline)
	}
}

// TestTransportShutdownEndsCalls checks that Shutdown drains the same way Close
// does while bounding the wait with its context.
func TestTransportShutdownEndsCalls(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	done := make(chan struct{})
	server := connect.NewServer()
	server.Register(blockingBidiMethod(started, done))
	transport := startService(t, server)
	conn := transport.conn
	baseline := conn.NumSubscriptions()

	stream := openBlockingBidi(t, transport)
	awaitClosed(t, started, "the handler to receive its request")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := transport.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	var res wrapperspb.Int32Value
	if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeCanceled {
		t.Fatalf("Receive after Shutdown = %v, want canceled", err)
	}
	awaitClosed(t, done, "the handler to observe cancellation")
	// Close releases the pool subscription too, so the count drops one below
	// the baseline captured while the Transport was open.
	eventually(t, 5*time.Second, "subscriptions to return to the baseline", func() bool {
		return conn.NumSubscriptions() == baseline-1
	})
}

// TestTransportCloseRacesNewCalls checks the setup/close race: every call that
// accepts a slot must either attach before Close aborts it or fail to attach,
// and no response inbox may survive. Close waits for calls still subscribing.
func TestTransportCloseRacesNewCalls(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(cumSumMethod())
	transport := startService(t, server)
	conn := transport.conn
	baseline := conn.NumSubscriptions()

	const callers = 32
	streams := make(chan connect.ClientStream, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			stream, err := transport.NewClientStream(context.Background(), bidiSpec())
			if err == nil {
				streams <- stream
			}
		}()
	}
	if err := transport.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	wg.Wait()
	close(streams)
	for stream := range streams {
		_ = stream.Close()
	}
	// Close releases the pool subscription too, so the count drops one below
	// the baseline captured while the Transport was open.
	eventually(t, 5*time.Second, "subscriptions to return to the baseline", func() bool {
		return conn.NumSubscriptions() == baseline-1
	})
}

// newShutdownTransport returns a Transport on a fresh NATS server and closes
// it in cleanup so a failed assertion cannot leak the pool subscription.
func newShutdownTransport(t *testing.T) *Transport {
	t.Helper()
	conn, _ := natstest.RunServer(t)
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	return transport
}

// TestTransportShutdownWaitsForPendingSetup pins the graceful bounded-wait
// path: a reservation that has not attached yet keeps Shutdown waiting even
// after beginClose has marked the transport closed, and releasing the
// reservation lets an unbounded Shutdown finish and flush without a deadline.
func TestTransportShutdownWaitsForPendingSetup(t *testing.T) {
	t.Parallel()
	transport := newShutdownTransport(t)
	if err := transport.reserve(); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	released := false
	release := func() {
		if released {
			return
		}
		released = true
		transport.abandon()
	}
	t.Cleanup(release)

	result := make(chan error, 1)
	go func() { result <- transport.Shutdown(context.Background()) }()
	eventually(t, 5*time.Second, "Shutdown to mark the transport closed", func() bool {
		transport.mu.Lock()
		defer transport.mu.Unlock()
		return transport.closed
	})
	select {
	case err := <-result:
		t.Fatalf("Shutdown returned %v while a setup reservation was pending", err)
	default:
	}
	release()
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return after the pending setup was abandoned")
	}
}

// TestTransportShutdownHonorsContextWhilePending checks the expired and
// canceled context paths while a reservation keeps the drain open: Shutdown
// returns the context error instead of waiting for a setup that has not
// finished.
func TestTransportShutdownHonorsContextWhilePending(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		newContext func() (context.Context, context.CancelFunc)
		wantErr    error
	}{
		{
			name: "canceled",
			newContext: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx, cancel
			},
			wantErr: context.Canceled,
		},
		{
			name: "deadline",
			newContext: func() (context.Context, context.CancelFunc) {
				return context.WithTimeout(context.Background(), 50*time.Millisecond)
			},
			wantErr: context.DeadlineExceeded,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			transport := newShutdownTransport(t)
			if err := transport.reserve(); err != nil {
				t.Fatalf("reserve: %v", err)
			}
			released := false
			release := func() {
				if released {
					return
				}
				released = true
				transport.abandon()
			}
			t.Cleanup(release)

			ctx, cancel := testCase.newContext()
			defer cancel()
			if err := transport.Shutdown(ctx); !errors.Is(err, testCase.wantErr) {
				t.Fatalf("Shutdown = %v, want %v", err, testCase.wantErr)
			}
			release()
		})
	}
}

// TestTransportShutdownWithClosedConnection checks that Shutdown skips the
// flush when the caller's connection is already closed and still completes
// cleanly, releasing the pool subscription.
func TestTransportShutdownWithClosedConnection(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	conn.Close()
	if err := transport.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown on a closed connection = %v, want nil", err)
	}
	if got := transport.SubscriptionCount(); got != 0 {
		t.Fatalf("SubscriptionCount after Shutdown = %d, want 0", got)
	}
}
