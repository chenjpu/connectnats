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
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// openingGraceMetrics records both sides' lifecycle callbacks. Mount and
// NewTransport share one option set, so StreamMetrics.Server separates them.
type openingGraceMetrics struct {
	clientStarted atomic.Int32
	clientReady   atomic.Int32
	clientEnded   atomic.Int32
	serverStarted atomic.Int32
	serverReady   atomic.Int32
	serverEnded   atomic.Int32
	clientCode    atomic.Int32
	serverCode    atomic.Int32
}

func (m *openingGraceMetrics) metrics() Metrics {
	return Metrics{
		StreamStarted: func(info StreamMetrics) {
			if info.Server {
				m.serverStarted.Add(1)
				return
			}
			m.clientStarted.Add(1)
		},
		StreamReady: func(info StreamMetrics, _ time.Duration) {
			if info.Server {
				m.serverReady.Add(1)
				return
			}
			m.clientReady.Add(1)
		},
		StreamEnded: func(info StreamMetrics, err *connect.Error) {
			code := int32(connect.CodeOf(err))
			if info.Server {
				m.serverCode.Store(code)
				m.serverEnded.Add(1)
				return
			}
			m.clientCode.Store(code)
			m.clientEnded.Add(1)
		},
	}
}

// openingGraceHarness connects the client through a proxy whose one-way
// latency keeps the server's ready frame in flight while the call is canceled.
type openingGraceHarness struct {
	t            *testing.T
	proxy        *natstest.Proxy
	service      *Service
	transport    *Transport
	client       *connect.Client
	metrics      *openingGraceMetrics
	handlerStart chan struct{}
}

func startOpeningGraceHarness(t *testing.T) *openingGraceHarness {
	t.Helper()
	serverConn, srv := natstest.RunServer(t)
	proxy := natstest.NewProxy(t, srv.ClientURL())
	clientConn, err := nats.Connect(proxy.URL(), nats.NoReconnect())
	if err != nil {
		t.Fatalf("client connect through proxy: %v", err)
	}
	t.Cleanup(clientConn.Close)

	handlerStart := make(chan struct{})
	rpc := connect.NewServer()
	rpc.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			close(handlerStart)
			var req wrapperspb.UInt64Value
			if err := stream.Receive(&req); err != nil {
				return err
			}
			for i := uint64(1); i <= req.Value; i++ {
				if err := stream.Send(&wrapperspb.UInt64Value{Value: i}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	metrics := &openingGraceMetrics{}
	service, err := Mount(serverConn, rpc, WithMetrics(metrics.metrics()))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			t.Errorf("Service.Shutdown: %v", err)
		}
	})
	transport, err := NewTransport(clientConn, WithMetrics(metrics.metrics()))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	return &openingGraceHarness{
		t:            t,
		proxy:        proxy,
		service:      service,
		transport:    transport,
		client:       connect.NewClient(transport),
		metrics:      metrics,
		handlerStart: handlerStart,
	}
}

// TestOpeningCancelWithBlockedReceiveKeepsGracePeriod pins protocol.md §10.5
// when a caller blocks in Receive during the opening handshake. Receive wakes
// on the local terminal state, but it must not release the response route:
// stopInOpening owns that route so an in-flight ready can still trigger a
// cancel and stop the server handler promptly.
func TestOpeningCancelWithBlockedReceiveKeepsGracePeriod(t *testing.T) {
	triggers := []struct {
		name string
		run  func(t *testing.T, cancel context.CancelFunc, stream connect.ClientStream)
	}{
		{
			name: "context_cancel",
			run: func(_ *testing.T, cancel context.CancelFunc, _ connect.ClientStream) {
				cancel()
			},
		},
		{
			name: "close",
			run: func(t *testing.T, _ context.CancelFunc, stream connect.ClientStream) {
				t.Helper()
				if err := stream.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			},
		},
	}
	for _, trigger := range triggers {
		t.Run(trigger.name, func(t *testing.T) {
			h := startOpeningGraceHarness(t)
			// The connection is already established. Delay only the frames of
			// this call so open reaches the server, ready is published, and the
			// cancel lands while ready is still crossing the proxy.
			h.proxy.SetLatency(300 * time.Millisecond)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stream, err := h.client.CallServerStream(ctx, serverStreamSpec(), &wrapperspb.UInt64Value{Value: 100})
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

			trigger.run(t, cancel, stream)

			select {
			case err := <-receiveErr:
				natstest.RequireCode(t, err, connect.CodeCanceled)
			case <-time.After(2 * time.Second):
				t.Fatal("Receive did not return after opening cancel")
			}

			eventually(t, 5*time.Second, "the delayed ready to cancel the server stream", func() bool {
				return h.metrics.clientReady.Load() == 1 &&
					h.metrics.clientEnded.Load() == 1 &&
					h.metrics.serverEnded.Load() == 1 &&
					h.transport.routeCount() == 0 &&
					transportLiveStreams(h.transport) == 0
			})
			if got := h.metrics.clientReady.Load(); got != 1 {
				t.Fatalf("client StreamReady count = %d, want 1", got)
			}
			if got := h.metrics.clientCode.Load(); got != int32(connect.CodeCanceled) {
				t.Fatalf("client StreamEnded code = %v, want canceled", connect.Code(got))
			}
			if got := h.metrics.serverCode.Load(); got != int32(connect.CodeCanceled) {
				t.Fatalf("server StreamEnded code = %v, want canceled", connect.Code(got))
			}
			h.service.mu.Lock()
			live := len(h.service.streams)
			h.service.mu.Unlock()
			if live != 0 {
				t.Fatalf("server live streams = %d, want 0", live)
			}
		})
	}
}

// swallowProcedureOpen subscribes to the open subject so a test can hold a
// call in the opening handshake without ever answering ready.
func swallowProcedureOpen(t *testing.T, conn *nats.Conn, spec connect.Spec) {
	t.Helper()
	subject, err := subjectForProcedure(testSubjectPrefix, spec.Procedure)
	if err != nil {
		t.Fatalf("subjectForProcedure: %v", err)
	}
	sub, err := conn.SubscribeSync(subject)
	if err != nil {
		t.Fatalf("SubscribeSync(%q): %v", subject, err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
}

// TestOpeningCloseWithBlockedReceiveKeepsRouteUntilGraceExpires is the
// deterministic unit-level half of the same rule: once Close has terminated an
// opening call, Receive observing that terminal state must leave the route and
// slot ownership to stopInOpening until the grace timer fires.
func TestOpeningCloseWithBlockedReceiveKeepsRouteUntilGraceExpires(t *testing.T) {
	conn, _ := natstest.RunServer(t)
	swallowProcedureOpen(t, conn, bidiSpec())

	var ended atomic.Int32
	transport, err := NewTransport(conn,
		WithMaxConcurrentCalls(1),
		WithKeepalive(time.Second, 2*time.Second),
		WithMetrics(Metrics{
			StreamEnded: func(StreamMetrics, *connect.Error) { ended.Add(1) },
		}),
	)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	first, err := transport.NewClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	t.Cleanup(func() { _ = first.Close() })
	if err := first.SendHeaders(); err != nil {
		t.Fatalf("SendHeaders: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	var msg wrapperspb.StringValue
	natstest.RequireCode(t, first.Receive(&msg), connect.CodeCanceled)

	if got := transport.routeCount(); got != 1 {
		t.Fatalf("routeCount after Receive in the opening grace period = %d, want 1", got)
	}
	if got := ended.Load(); got != 0 {
		t.Fatalf("StreamEnded count during the opening grace period = %d, want 0", got)
	}

	// The concurrency slot was released before the grace period started, so a
	// second call must be admitted while the first stream's route is still held.
	second, err := transport.NewClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("second NewClientStream during the opening grace period: %v", err)
	}
	if err := second.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	eventually(t, 5*time.Second, "the opening grace period to release the route", func() bool {
		transport.mu.Lock()
		live := len(transport.streams)
		transport.mu.Unlock()
		return transport.routeCount() == 0 && live == 0 && ended.Load() == 2
	})
}

// TestOpeningAbortReleasesRouteImmediately pins that abort is not the opening
// cancellation path of protocol.md §10.5: transport shutdown and other aborts
// release the route at once, even if a local cancel already started a grace
// period. Transport.Close must not wait out that grace.
func TestOpeningAbortReleasesRouteImmediately(t *testing.T) {
	cases := []struct {
		name          string
		closeBefore   bool
		wantReceive   bool
		wantRouteHeld bool
	}{
		{name: "transport_close_while_opening"},
		{
			name:          "transport_close_after_local_cancel",
			closeBefore:   true,
			wantReceive:   true,
			wantRouteHeld: true,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			conn, _ := natstest.RunServer(t)
			swallowProcedureOpen(t, conn, bidiSpec())
			transport, err := NewTransport(conn, WithMaxConcurrentCalls(1))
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
			if testCase.closeBefore {
				if err := stream.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}
				if testCase.wantReceive {
					var msg wrapperspb.StringValue
					natstest.RequireCode(t, stream.Receive(&msg), connect.CodeCanceled)
				}
				if testCase.wantRouteHeld {
					if got := transport.routeCount(); got != 1 {
						t.Fatalf("routeCount before Transport.Close = %d, want the grace route", got)
					}
				}
			}

			closed := make(chan error, 1)
			go func() { closed <- transport.Close() }()
			select {
			case err := <-closed:
				if err != nil {
					t.Fatalf("Transport.Close: %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("Transport.Close waited for the opening grace period")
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
		})
	}
}
