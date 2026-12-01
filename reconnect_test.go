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
	"net"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connectnats/internal/natstest"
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
	service, err := legacyMount(serviceConn, server, WithKeepalive(50*time.Millisecond, time.Second))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := legacyNewTransport(clientConn, WithKeepalive(50*time.Millisecond, time.Second))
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
