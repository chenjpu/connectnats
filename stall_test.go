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
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestSendStallTimeoutClient is the client half of WithSendStallTimeout: a peer
// that advertises a window of one and then never consumes makes the second Send
// return ResourceExhausted after the timeout instead of blocking forever.
func TestSendStallTimeoutClient(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			// Never call Receive, so the client's window stays full and no
			// credit is ever published.
			<-ctx.Done()
			return ctx.Err()
		},
	})
	service, err := legacyMount(conn, server, WithWindow(1))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := legacyNewTransport(conn, WithSendStallTimeout(100*time.Millisecond))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	stream := openClientStream(t, transport, bidiSpec())
	// SendHeaders already published open, so this message is sequence 1 and
	// fills the server's one-message window.
	if err := stream.Send(&wrapperspb.StringValue{Value: "one"}); err != nil {
		t.Fatalf("first Send: %v", err)
	}

	start := time.Now()
	err = stream.Send(&wrapperspb.StringValue{Value: "two"})
	elapsed := time.Since(start)
	natstest.RequireCode(t, err, connect.CodeResourceExhausted)
	if elapsed < 50*time.Millisecond {
		t.Fatalf("Send failed after %v, want it to wait for the timeout", elapsed)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("Send failed after %v, want about 100ms", elapsed)
	}
}

// TestSendStallTimeoutCreditArrives is the other side: as long as the peer
// consumes within the timeout, Send succeeds and the timer is not left running
// against a later message.
func TestSendStallTimeoutCreditArrives(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			// Slow consumption still beats the stall timeout, so neither
			// request may fail.
			for i := 0; i < 2; i++ {
				time.Sleep(50 * time.Millisecond)
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
			}
			return nil
		},
	})
	service, err := legacyMount(conn, server, WithWindow(1))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := legacyNewTransport(conn, WithSendStallTimeout(time.Second))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	stream := openClientStream(t, transport, bidiSpec())
	if err := stream.Send(&wrapperspb.StringValue{Value: "one"}); err != nil {
		t.Fatalf("first Send: %v", err)
	}
	if err := stream.Send(&wrapperspb.StringValue{Value: "two"}); err != nil {
		t.Fatalf("second Send: %v", err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	var msg wrapperspb.StringValue
	if err := stream.Receive(&msg); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive after end = %v, want io.EOF", err)
	}
}

// TestSendStallTimeoutServer is the server half: a client that advertises a
// window of one and never credits it makes the handler's second Send return
// ResourceExhausted, which the handler returns and the end frame carries.
func TestSendStallTimeoutServer(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	handlerErr := make(chan error, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			err := stream.Send(&wrapperspb.StringValue{Value: "one"})
			if err == nil {
				err = stream.Send(&wrapperspb.StringValue{Value: "two"})
			}
			handlerErr <- err
			return err
		},
	})
	service, err := legacyMount(conn, server, WithSendStallTimeout(100*time.Millisecond))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testBidiProcedure, "bidi")
	// The raw client advertises a one-message window and never consumes, so the
	// second response message has nowhere to go.
	call.window = 1
	call.open(nil, nil)
	call.expect(frameReady)
	if got := unmarshalString(t, call.expect(frameMsg).payload); got != "one" {
		t.Fatalf("first response = %q, want one", got)
	}

	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeResourceExhausted)
	select {
	case err := <-handlerErr:
		natstest.RequireCode(t, err, connect.CodeResourceExhausted)
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not return after the stall timeout")
	}
}
