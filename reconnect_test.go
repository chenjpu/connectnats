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
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// runNATSOnPort starts an in-process NATS server on port, or on a free port when
// port is -1, and returns the server and the port it listens on. The caller owns
// the server's lifetime: tests restart one on the same port.
func runNATSOnPort(t *testing.T, port int) (*server.Server, int) {
	t.Helper()
	opts := &server.Options{
		Host:   "127.0.0.1",
		Port:   port,
		NoLog:  true,
		NoSigs: true,
	}
	srv, err := server.NewServer(opts)
	if err != nil {
		t.Fatalf("new NATS server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		srv.Shutdown()
		t.Fatalf("NATS server on port %d did not become ready", port)
	}
	addr, ok := srv.Addr().(*net.TCPAddr)
	if !ok {
		srv.Shutdown()
		t.Fatalf("NATS server address type = %T, want *net.TCPAddr", srv.Addr())
	}
	return srv, addr.Port
}

// TestStreamFailsAfterNATSRestart is M6-T9: core NATS is at-most-once and the
// server keeps all per-call state, so a reconnect cannot resume a stream. The
// client must report Unavailable after the keepalive timeout instead of hanging
// or pretending the call still exists.
func TestStreamFailsAfterNATSRestart(t *testing.T) {
	t.Parallel()
	srv, port := runNATSOnPort(t, -1)

	// The service does not reconnect: its per-stream subscriptions died with
	// the server, which is exactly what makes the stream unrecoverable.
	serviceConn, err := nats.Connect(
		srv.ClientURL(),
		nats.NoReconnect(),
		nats.Timeout(2*time.Second),
	)
	if err != nil {
		t.Fatalf("connect service connection: %v", err)
	}
	t.Cleanup(serviceConn.Close)

	reconnected := make(chan struct{}, 1)
	clientConn, err := nats.Connect(
		srv.ClientURL(),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(20*time.Millisecond),
		nats.Timeout(2*time.Second),
		nats.ReconnectHandler(func(*nats.Conn) {
			select {
			case reconnected <- struct{}{}:
			default:
			}
		}),
	)
	if err != nil {
		t.Fatalf("connect client connection: %v", err)
	}
	t.Cleanup(clientConn.Close)

	server := connect.NewServer()
	server.Register(cumSumMethod())
	service, err := Mount(serviceConn, server, WithKeepalive(50*time.Millisecond, time.Second))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(clientConn, WithKeepalive(50*time.Millisecond, time.Second))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	client := connect.NewClient(transport)
	stream, err := client.CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	if err := stream.SendHeaders(); err != nil {
		t.Fatalf("SendHeaders: %v", err)
	}
	state, ok := stream.(*clientStream)
	if !ok {
		t.Fatalf("client stream type = %T, want *clientStream", stream)
	}
	eventually(t, 5*time.Second, "the call to be ready", func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.ready
	})

	srv.Shutdown()
	srv.WaitForShutdown()
	restarted, _ := runNATSOnPort(t, port)
	t.Cleanup(func() {
		restarted.Shutdown()
		restarted.WaitForShutdown()
	})

	select {
	case <-reconnected:
	case <-time.After(10 * time.Second):
		t.Fatal("client did not reconnect to the restarted server")
	}

	// No server-side stream survives the restart, so only the keepalive
	// timeout can end the call.
	start := time.Now()
	var msg wrapperspb.Int32Value
	err = stream.Receive(&msg)
	natstest.RequireCode(t, err, connect.CodeUnavailable)
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("Receive failed %v after reconnecting, want the keepalive timeout", elapsed)
	}
	sendErr := stream.Send(&wrapperspb.Int32Value{Value: 1})
	natstest.RequireCode(t, sendErr, connect.CodeUnavailable)
}

// TestCallsResumeAfterNATSRestart is the recovery half of M6-T9. A service that
// allows reconnects must restore its pooled subscription after the NATS server
// restarts, so fresh unary and server-stream calls succeed. A stream already in
// flight is unrecoverable only when a peer's state or subscriptions disappear
// (TestStreamFailsAfterNATSRestart); when both processes survive and reconnect,
// TestInflightStreamSurvivesBothSidesReconnect shows it continues.
func TestCallsResumeAfterNATSRestart(t *testing.T) {
	t.Parallel()
	srv, port := runNATSOnPort(t, -1)

	serviceReconnected := make(chan struct{}, 1)
	clientReconnected := make(chan struct{}, 1)
	signal := func(ch chan struct{}) func(*nats.Conn) {
		return func(*nats.Conn) {
			select {
			case ch <- struct{}{}:
			default:
			}
		}
	}

	serviceConn, err := nats.Connect(
		srv.ClientURL(),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(20*time.Millisecond),
		nats.Timeout(2*time.Second),
		nats.ReconnectHandler(signal(serviceReconnected)),
	)
	if err != nil {
		t.Fatalf("connect service connection: %v", err)
	}
	t.Cleanup(serviceConn.Close)

	clientConn, err := nats.Connect(
		srv.ClientURL(),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(20*time.Millisecond),
		nats.Timeout(2*time.Second),
		nats.ReconnectHandler(signal(clientReconnected)),
	)
	if err != nil {
		t.Fatalf("connect client connection: %v", err)
	}
	t.Cleanup(clientConn.Close)

	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			for i := 0; i < 2; i++ {
				if err := stream.Send(&wrapperspb.StringValue{Value: req.Value}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	service, err := Mount(serviceConn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(clientConn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	client := connect.NewClient(transport)
	ctx := context.Background()
	callUnary := func() error {
		var res wrapperspb.StringValue
		return client.CallUnary(ctx, testSpec(), wrapperspb.String("hi"), &res)
	}
	if err := callUnary(); err != nil {
		t.Fatalf("unary call before the restart: %v", err)
	}

	srv.Shutdown()
	srv.WaitForShutdown()
	restarted, _ := runNATSOnPort(t, port)
	t.Cleanup(func() {
		restarted.Shutdown()
		restarted.WaitForShutdown()
	})
	// Cleanups run last-in-first-out, so stopping the restarted server first
	// would leave Shutdown flushing into a reconnecting connection and burning
	// its full 10s timeout. Shut the service down while the server is still up.
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	for name, ch := range map[string]chan struct{}{
		"service": serviceReconnected,
		"client":  clientReconnected,
	} {
		select {
		case <-ch:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s did not reconnect to the restarted server", name)
		}
	}

	// Re-subscription is asynchronous relative to the reconnect callback, so the
	// first fresh call can race the restored interest; retrying a new call is
	// the documented recovery path, not a protocol retry.
	eventually(t, 10*time.Second, "a unary call to succeed after the restart", func() bool {
		return callUnary() == nil
	})
	eventually(t, 10*time.Second, "a server-stream call to succeed after the restart", func() bool {
		stream, err := client.CallServerStream(ctx, serverStreamSpec(), wrapperspb.String("hi"))
		if err != nil {
			return false
		}
		defer func() { _ = stream.Close() }()
		messages := 0
		for {
			var msg wrapperspb.StringValue
			err := stream.Receive(&msg)
			if errors.Is(err, io.EOF) {
				return messages == 2
			}
			if err != nil {
				return false
			}
			messages++
		}
	})
}

// TestInflightStreamSurvivesBothSidesReconnect is the case R adds: an
// established stream, with both peers reconnecting to the restarted broker.
// TestStreamFailsAfterNATSRestart leaves the service offline; this test keeps
// both processes alive, so their in-memory stream state and pooled subscriptions
// survive the broker restart. The stream must continue, and it must report a
// single StreamEnded per side when it finally closes.
func TestInflightStreamSurvivesBothSidesReconnect(t *testing.T) {
	t.Parallel()
	srv, port := runNATSOnPort(t, -1)

	signal := func(ch chan struct{}) func(*nats.Conn) {
		return func(*nats.Conn) {
			select {
			case ch <- struct{}{}:
			default:
			}
		}
	}
	serviceReconnected := make(chan struct{}, 1)
	clientReconnected := make(chan struct{}, 1)
	serviceConn, err := nats.Connect(
		srv.ClientURL(),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(20*time.Millisecond),
		nats.Timeout(2*time.Second),
		nats.ReconnectHandler(signal(serviceReconnected)),
	)
	if err != nil {
		t.Fatalf("connect service connection: %v", err)
	}
	t.Cleanup(serviceConn.Close)
	clientConn, err := nats.Connect(
		srv.ClientURL(),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(20*time.Millisecond),
		nats.Timeout(2*time.Second),
		nats.ReconnectHandler(signal(clientReconnected)),
	)
	if err != nil {
		t.Fatalf("connect client connection: %v", err)
	}
	t.Cleanup(clientConn.Close)

	var (
		mu    sync.Mutex
		ended = map[string]int{}
	)
	recordEnded := func(info StreamMetrics) {
		key := info.Procedure
		if info.Server {
			key += "|server"
		} else {
			key += "|client"
		}
		mu.Lock()
		ended[key]++
		mu.Unlock()
	}
	countEnded := func(procedure string, server bool) int {
		key := procedure
		if server {
			key += "|server"
		} else {
			key += "|client"
		}
		mu.Lock()
		defer mu.Unlock()
		return ended[key]
	}
	options := []Option{
		WithKeepalive(100*time.Millisecond, 3*time.Second),
		WithMetrics(Metrics{StreamEnded: func(info StreamMetrics, _ *connect.Error) {
			recordEnded(info)
		}}),
	}

	rpc := connect.NewServer()
	rpc.Register(echoMethod(testPingProcedure, "pong:"))
	rpc.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			for {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				if err := stream.Send(&wrapperspb.StringValue{Value: "echo:" + req.Value}); err != nil {
					return err
				}
			}
		},
	})
	service, err := Mount(serviceConn, rpc, options...)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	transport, err := NewTransport(clientConn, options...)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	// One cleanup drains the transport and the service while whichever broker
	// is current is still up, then stops that broker. Registering it here also
	// covers failures before the restart. Transport.Close re-flushes on every
	// call, so it must run exactly once: a duplicate call against a reconnecting
	// connection waits out the full flush timeout.
	var restarted *server.Server
	t.Cleanup(func() {
		_ = transport.Close()
		_ = service.Shutdown(context.Background())
		broker := restarted
		if broker == nil {
			broker = srv
		}
		broker.Shutdown()
		broker.WaitForShutdown()
	})
	client := connect.NewClient(transport)

	stream, err := client.CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	if err := stream.SendHeaders(); err != nil {
		t.Fatalf("SendHeaders: %v", err)
	}
	state, ok := stream.(*clientStream)
	if !ok {
		t.Fatalf("client stream type = %T, want *clientStream", stream)
	}
	eventually(t, 5*time.Second, "the call to be ready", func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.ready
	})
	if err := stream.Send(&wrapperspb.StringValue{Value: "before"}); err != nil {
		t.Fatalf("Send before the restart: %v", err)
	}
	var before wrapperspb.StringValue
	if err := stream.Receive(&before); err != nil {
		t.Fatalf("Receive before the restart: %v", err)
	}
	if before.Value != "echo:before" {
		t.Fatalf("echo before the restart = %q, want %q", before.Value, "echo:before")
	}

	srv.Shutdown()
	srv.WaitForShutdown()
	restarted, _ = runNATSOnPort(t, port)
	for name, ch := range map[string]chan struct{}{
		"service": serviceReconnected,
		"client":  clientReconnected,
	} {
		select {
		case <-ch:
		case <-time.After(10 * time.Second):
			t.Fatalf("%s did not reconnect to the restarted server", name)
		}
	}

	// Both pools are restored asynchronously after the reconnect callback. A
	// fresh unary call, retried until it succeeds, proves the interest is back;
	// only then is the old stream touched. Retrying a new call is the documented
	// recovery path, not a protocol retry.
	eventually(t, 10*time.Second, "a unary call after both reconnects", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		var res wrapperspb.StringValue
		return client.CallUnary(ctx, testSpec(), wrapperspb.String("hi"), &res) == nil
	})

	// The broker restarted, but neither process did: the handler, the stream
	// state, and the pooled subscriptions are still in memory. The stream must
	// continue rather than be silently declared dead.
	if err := stream.Send(&wrapperspb.StringValue{Value: "after"}); err != nil {
		t.Fatalf("Send on the in-flight stream after reconnect: %v", err)
	}
	var after wrapperspb.StringValue
	if err := stream.Receive(&after); err != nil {
		t.Fatalf("Receive on the in-flight stream after reconnect: %v", err)
	}
	if after.Value != "echo:after" {
		t.Fatalf("echo after the reconnect = %q, want %q", after.Value, "echo:after")
	}

	if got := transport.SubscriptionCount(); got != 1 {
		t.Errorf("Transport subscriptions after reconnect = %d, want 1", got)
	}
	if got := service.SubscriptionCount(); got != 3 {
		t.Errorf("Service subscriptions after reconnect = %d, want the endpoint, cancellation, and pool", got)
	}

	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	eventually(t, 5*time.Second, "one StreamEnded on each side", func() bool {
		return countEnded(testBidiProcedure, true) == 1 && countEnded(testBidiProcedure, false) == 1
	})
	// Closing releases both registries even though the broker restarted under
	// the stream; the reconnect path must not leave a stale entry behind.
	eventually(t, 5*time.Second, "both stream registries to drain", func() bool {
		return transportLiveStreams(transport) == 0 && syncMapLen(&service.poolRoutes) == 0
	})
}
