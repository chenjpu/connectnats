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
	"github.com/chenjpu/connectnats/internal/natstest"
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
	service, err := Mount(conn, server, WithWindow(1))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn, WithSendStallTimeout(100*time.Millisecond))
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
	service, err := Mount(conn, server, WithWindow(1))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn, WithSendStallTimeout(time.Second))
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
	service, err := Mount(conn, server, WithSendStallTimeout(100*time.Millisecond))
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

// TestSlowStreamDoesNotBlockAnotherStream is the second R case: one stream's
// slow consumer must not consume the other stream's window or block its
// delivery path. The existing stall tests only run one stream, so a shared
// queue or a shared credit loop would pass them and fail here.
func TestSlowStreamDoesNotBlockAnotherStream(t *testing.T) {
	t.Parallel()
	rpc := connect.NewServer()
	rpc.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			// Never call Receive: one request fills the server's one-message
			// window and stays there for the whole test.
			<-ctx.Done()
			return ctx.Err()
		},
	})
	rpc.Register(connect.Method{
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
	service, transport, _, _ := startServicePoolPair(t, rpc, WithWindow(1))
	client := connect.NewClient(transport)

	ctxSlow, cancelSlow := context.WithCancel(context.Background())
	defer cancelSlow()
	slow, err := client.CallClientStream(ctxSlow, bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = slow.Close() })
	if err := slow.SendHeaders(); err != nil {
		t.Fatalf("SendHeaders: %v", err)
	}
	state, ok := slow.(*clientStream)
	if !ok {
		t.Fatalf("client stream type = %T, want *clientStream", slow)
	}
	eventually(t, 5*time.Second, "the slow stream to be ready", func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.ready
	})
	if err := slow.Send(&wrapperspb.StringValue{Value: "one"}); err != nil {
		t.Fatalf("first slow Send: %v", err)
	}

	// The second message has no room in the server's window. It must stay
	// blocked while the other stream runs.
	sendDone := make(chan error, 1)
	go func() {
		sendDone <- slow.Send(&wrapperspb.StringValue{Value: "two"})
	}()
	select {
	case err := <-sendDone:
		t.Fatalf("second slow Send returned before the peer consumed: %v", err)
	case <-time.After(100 * time.Millisecond):
	}

	ctxFast, cancelFast := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelFast()
	fast, err := client.CallServerStream(ctxFast, serverStreamSpec(), wrapperspb.String("fast"))
	if err != nil {
		t.Fatalf("CallServerStream while the slow stream is blocked: %v", err)
	}
	defer func() { _ = fast.Close() }()
	var got []string
	for {
		var msg wrapperspb.StringValue
		err := fast.Receive(&msg)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("fast Receive: %v", err)
		}
		got = append(got, msg.Value)
	}
	if len(got) != 2 || got[0] != "fast" || got[1] != "fast" {
		t.Fatalf("fast stream messages = %v, want [fast fast]", got)
	}
	// The fast call's registrations are released on its own end frame while
	// the slow call is still open.
	eventually(t, 5*time.Second, "only the slow stream left in the registries", func() bool {
		return transportLiveStreams(transport) == 1 && syncMapLen(&service.poolRoutes) == 1
	})

	// The fast call completing did not credit the slow stream: its window is
	// still full because its own handler never received.
	select {
	case err := <-sendDone:
		t.Fatalf("slow Send unblocked without its handler consuming: %v", err)
	default:
	}
	if got := transport.SubscriptionCount(); got != 1 {
		t.Errorf("Transport subscriptions = %d, want 1", got)
	}
	if got := service.SubscriptionCount(); got != 3 {
		t.Errorf("Service subscriptions = %d, want the endpoint, cancellation, and pool", got)
	}

	// Cancelling the slow call must release its blocked Send rather than leave
	// a goroutine waiting on a window no peer will ever credit.
	cancelSlow()
	select {
	case err := <-sendDone:
		if err == nil {
			t.Fatal("blocked Send returned nil after the call was cancelled")
		}
		natstest.RequireCode(t, err, connect.CodeCanceled)
	case <-time.After(5 * time.Second):
		t.Fatal("blocked Send did not return after the call was cancelled")
	}
}
