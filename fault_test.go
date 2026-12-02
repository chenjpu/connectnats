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
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestServerExitsBeforeReady covers the gap left by the optimistic handshake:
// the client publishes open and registers keepalive before ready, so a service
// that accepts the open frame and then disappears must still release the call.
// There is no end frame to observe, so the keepalive timeout is the only
// signal; the client must report Unavailable instead of blocking until the
// caller's deadline (design.md §8.3, protocol.md §9).
func TestServerExitsBeforeReady(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)

	// Stand in for a service instance: take the open frame, then vanish without
	// a ready or an end frame.
	subject, err := subjectForProcedure(testSubjectPrefix, testBidiProcedure)
	if err != nil {
		t.Fatalf("subjectForProcedure: %v", err)
	}
	opens, err := conn.SubscribeSync(subject)
	if err != nil {
		t.Fatalf("subscribe open subject: %v", err)
	}
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush subscription: %v", err)
	}

	transport, err := NewTransport(conn, WithKeepalive(50*time.Millisecond, 500*time.Millisecond))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	done := make(chan error, 1)
	go func() {
		stream, callErr := transport.NewClientStream(context.Background(), bidiSpec())
		if callErr != nil {
			done <- callErr
			return
		}
		defer func() { _ = stream.Close() }()
		if callErr := stream.SendHeaders(); callErr != nil {
			done <- callErr
			return
		}
		var res wrapperspb.StringValue
		done <- stream.Receive(&res)
	}()

	open, err := opens.NextMsg(5 * time.Second)
	if err != nil {
		t.Fatalf("service never saw the open frame: %v", err)
	}
	if got := open.Header.Get(headerFrame); got != string(frameOpen) {
		t.Fatalf("first frame on %s = %q, want open", subject, got)
	}
	if err := opens.Unsubscribe(); err != nil {
		t.Fatalf("unsubscribe open subject: %v", err)
	}

	select {
	case callErr := <-done:
		natstest.RequireCode(t, callErr, connect.CodeUnavailable)
	case <-time.After(5 * time.Second):
		t.Fatal("call did not end after the service disappeared before ready")
	}
}

// TestCommittedButServerCrash is the crash twin of TestCommittedButCanceled:
// the handler applies its side effect, then the instance loses its NATS
// connection before any response frame is published. The caller sees
// Unavailable, which does not tell it whether the business operation ran
// (README "结果不确定性", design.md §12.4). A caller that treats Unavailable as
// "not executed" would double-apply the operation on retry.
func TestCommittedButServerCrash(t *testing.T) {
	t.Parallel()
	conn, srv := natstest.RunServer(t)

	// A separate connection stands in for the service instance so the test can
	// kill it without touching the caller's connection.
	serviceConn, err := nats.Connect(srv.ClientURL(), nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect service: %v", err)
	}

	committed := make(chan struct{})
	handlerErr := make(chan error, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.Int32Value
			if err := stream.Receive(&req); err != nil {
				handlerErr <- err
				return err
			}
			// The business side is committed. Anything after this point is
			// transport bookkeeping the caller may never observe.
			close(committed)
			<-ctx.Done()
			handlerErr <- ctx.Err()
			return ctx.Err()
		},
	})
	service, err := Mount(serviceConn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn, WithKeepalive(50*time.Millisecond, 500*time.Millisecond))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	stream, err := connect.NewClient(transport).CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	if err := stream.Send(&wrapperspb.Int32Value{Value: 5}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	select {
	case <-committed:
	case <-time.After(5 * time.Second):
		t.Fatal("handler never committed the request")
	}

	// The instance dies after the commit and before it can publish a response.
	serviceConn.Close()

	var res wrapperspb.Int32Value
	natstest.RequireCode(t, stream.Receive(&res), connect.CodeUnavailable)
	if res.Value != 0 {
		t.Fatalf("response value = %d, want the zero value (nothing was delivered)", res.Value)
	}

	select {
	case err := <-handlerErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handler error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler was not released after its connection was closed")
	}
}
