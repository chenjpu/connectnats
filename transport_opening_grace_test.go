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
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestTransportStopDuringOpeningKeepsGraceAndCancelsServer pins that an
// explicit Transport.Close or bounded Shutdown keeps the response route alive
// for an opening call long enough to receive an in-flight ready and cancel the
// server handler. The pool subscription must stay up until the grace finishes;
// only then may Close return.
func TestTransportStopDuringOpeningKeepsGraceAndCancelsServer(t *testing.T) {
	cases := []struct {
		name string
		stop func(t *testing.T, transport *Transport) error
	}{
		{
			name: "close",
			stop: func(_ *testing.T, transport *Transport) error {
				return transport.Close()
			},
		},
		{
			name: "shutdown",
			stop: func(t *testing.T, transport *Transport) error {
				t.Helper()
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				return transport.Shutdown(ctx)
			},
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			h := startOpeningGraceHarness(t)
			h.proxy.SetLatency(300 * time.Millisecond)

			stream, err := h.client.CallServerStream(
				context.Background(),
				serverStreamSpec(),
				&wrapperspb.UInt64Value{Value: 100},
			)
			if err != nil {
				t.Fatalf("CallServerStream: %v", err)
			}
			t.Cleanup(func() { _ = stream.Close() })
			receiveErr := make(chan error, 1)
			go func() {
				var msg wrapperspb.UInt64Value
				receiveErr <- stream.Receive(&msg)
			}()
			select {
			case <-h.handlerStart:
			case <-time.After(5 * time.Second):
				t.Fatal("server handler did not start")
			}

			stopped := make(chan error, 1)
			go func() { stopped <- testCase.stop(t, h.transport) }()
			select {
			case err := <-stopped:
				if err != nil {
					t.Fatalf("stop: %v", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("Transport stop did not finish after the in-flight ready arrived")
			}
			select {
			case err := <-receiveErr:
				natstest.RequireCode(t, err, connect.CodeCanceled)
			case <-time.After(time.Second):
				t.Fatal("Receive did not return after Transport stop")
			}

			eventually(t, 3*time.Second, "the in-flight ready to cancel the server stream", func() bool {
				return h.metrics.clientReady.Load() == 1 &&
					h.metrics.clientEnded.Load() == 1 &&
					h.metrics.serverEnded.Load() == 1 &&
					h.transport.routeCount() == 0 &&
					transportLiveStreams(h.transport) == 0 &&
					h.transport.SubscriptionCount() == 0
			})
			if got := h.metrics.serverCode.Load(); got != int32(connect.CodeCanceled) {
				t.Fatalf("server StreamEnded code = %v, want canceled", connect.Code(got))
			}
		})
	}
}

// TestTransportCloseWaitsForOpeningGraceWithoutReady pins the other half of
// the opening grace contract: when no ready arrives, Transport.Close keeps the
// pool and route alive until the grace timer fires, then releases everything
// before returning.
func TestTransportCloseWaitsForOpeningGraceWithoutReady(t *testing.T) {
	cases := []struct {
		name         string
		cancelBefore bool
	}{
		{name: "close_during_opening"},
		{name: "close_after_stream_close", cancelBefore: true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			conn, _ := natstest.RunServer(t)
			swallowProcedureOpen(t, conn, bidiSpec())

			var ended atomic.Int32
			transport, err := NewTransport(conn,
				WithKeepalive(time.Second, 2*time.Second),
				WithMetrics(Metrics{
					StreamEnded: func(StreamMetrics, *connect.Error) { ended.Add(1) },
				}),
			)
			if err != nil {
				t.Fatalf("NewTransport: %v", err)
			}
			t.Cleanup(func() { _ = transport.Close() })

			stream, err := transport.NewClientStream(context.Background(), bidiSpec())
			if err != nil {
				t.Fatalf("NewClientStream: %v", err)
			}
			t.Cleanup(func() { _ = stream.Close() })
			if err := stream.SendHeaders(); err != nil {
				t.Fatalf("SendHeaders: %v", err)
			}
			if testCase.cancelBefore {
				if err := stream.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				var msg wrapperspb.StringValue
				natstest.RequireCode(t, stream.Receive(&msg), connect.CodeCanceled)
			}

			closed := make(chan error, 1)
			go func() { closed <- transport.Close() }()
			eventually(t, 5*time.Second, "Transport.Close to mark the transport closed", func() bool {
				transport.mu.Lock()
				defer transport.mu.Unlock()
				return transport.closed
			})
			if got := transport.routeCount(); got != 1 {
				t.Fatalf("routeCount during opening grace = %d, want 1", got)
			}
			if got := transport.SubscriptionCount(); got != 1 {
				t.Fatalf("SubscriptionCount during opening grace = %d, want 1", got)
			}
			select {
			case err := <-closed:
				t.Fatalf("Transport.Close returned %v before the opening grace expired", err)
			default:
			}

			select {
			case err := <-closed:
				if err != nil {
					t.Fatalf("Transport.Close: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Transport.Close did not return after the opening grace expired")
			}
			if got := transport.routeCount(); got != 0 {
				t.Fatalf("routeCount after Transport.Close = %d, want 0", got)
			}
			if got := transportLiveStreams(transport); got != 0 {
				t.Fatalf("live streams after Transport.Close = %d, want 0", got)
			}
			if got := transport.SubscriptionCount(); got != 0 {
				t.Fatalf("SubscriptionCount after Transport.Close = %d, want 0", got)
			}
			if got := ended.Load(); got != 1 {
				t.Fatalf("StreamEnded count after Transport.Close = %d, want 1", got)
			}
		})
	}
}

// TestTransportShutdownExpiredContextLeavesOpeningGraceRunning pins the
// bounded-wait branch: Shutdown returns ctx.Err while the opening grace keeps
// the route and pool alive, then the background drain releases both. A later
// Close must observe the completed drain and return nil.
func TestTransportShutdownExpiredContextLeavesOpeningGraceRunning(t *testing.T) {
	conn, _ := natstest.RunServer(t)
	swallowProcedureOpen(t, conn, bidiSpec())

	var ended atomic.Int32
	transport, err := NewTransport(conn,
		WithKeepalive(time.Second, 2*time.Second),
		WithMetrics(Metrics{
			StreamEnded: func(StreamMetrics, *connect.Error) { ended.Add(1) },
		}),
	)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	stream, err := transport.NewClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	if err := stream.SendHeaders(); err != nil {
		t.Fatalf("SendHeaders: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if err := transport.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown = %v, want context.DeadlineExceeded before the grace expires", err)
	}
	if got := transport.routeCount(); got != 1 {
		t.Fatalf("routeCount after early Shutdown return = %d, want the grace route", got)
	}
	if got := transport.SubscriptionCount(); got != 1 {
		t.Fatalf("SubscriptionCount after early Shutdown return = %d, want the grace pool", got)
	}

	eventually(t, 5*time.Second, "the background opening grace to release route and pool", func() bool {
		transport.mu.Lock()
		live := len(transport.streams)
		transport.mu.Unlock()
		return transport.routeCount() == 0 && live == 0 && transport.SubscriptionCount() == 0 && ended.Load() == 1
	})
	if err := transport.Close(); err != nil {
		t.Fatalf("Close after the background grace completed: %v", err)
	}
}
