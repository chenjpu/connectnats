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
	"io"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestLifetimeOptionsValidate(t *testing.T) {
	t.Parallel()
	if _, err := newOptions([]Option{WithMaxCallDuration(-time.Second)}); err == nil {
		t.Fatal("a negative max call duration should be rejected")
	}
	if _, err := newOptions([]Option{WithStreamIdleTimeout(-time.Second)}); err == nil {
		t.Fatal("a negative stream idle timeout should be rejected")
	}
	if _, err := newOptions([]Option{
		WithMaxCallDuration(time.Second),
		WithStreamIdleTimeout(time.Second),
	}); err != nil {
		t.Fatalf("positive bounds should be valid: %v", err)
	}
}

// TestMaxCallDurationTruncatesStream pins WithMaxCallDuration: the server gives
// the handler the tighter of the client's deadline and the configured cap, and
// the caller sees DeadlineExceeded well before its own budget runs out.
func TestMaxCallDurationTruncatesStream(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	handlerErr := make(chan error, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			<-ctx.Done()
			handlerErr <- ctx.Err()
			return ctx.Err()
		},
	})
	const limit = 150 * time.Millisecond
	service, err := Mount(conn, server, WithMaxCallDuration(limit))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	// The caller's own deadline is far beyond the cap, so only the server-side
	// bound can end this call.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := connect.NewClient(transport).CallClientStream(ctx, bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })

	start := time.Now()
	var msg wrapperspb.StringValue
	err = stream.Receive(&msg)
	elapsed := time.Since(start)
	natstest.RequireCode(t, err, connect.CodeDeadlineExceeded)
	if elapsed >= 5*time.Second {
		t.Fatalf("the call ended after %v, want roughly the %v limit", elapsed, limit)
	}
	select {
	case handlerErr := <-handlerErr:
		if !errors.Is(handlerErr, context.DeadlineExceeded) {
			t.Fatalf("handler context ended with %v, want context.DeadlineExceeded", handlerErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("handler was not released by the cap")
	}
}

// TestUnaryMaxCallDurationAppliesWithoutClientTimeout pins N3: a single-message
// request that omits Connect-Timeout-Ms still gets the service's cap, so a hung
// handler cannot hold a concurrency slot forever.
func TestUnaryMaxCallDurationAppliesWithoutClientTimeout(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	handlerErr := make(chan error, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			<-ctx.Done()
			handlerErr <- ctx.Err()
			return ctx.Err()
		},
	})
	const limit = 150 * time.Millisecond
	service, err := Mount(conn, server, WithMaxCallDuration(limit))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	// headers() deliberately omits Connect-Timeout-Ms: only the service cap can
	// end this call.
	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.sendString("hi", nil)

	start := time.Now()
	natstest.RequireCode(t, call.expectError(), connect.CodeDeadlineExceeded)
	if elapsed := time.Since(start); elapsed >= 5*time.Second {
		t.Fatalf("the call ended after %v, want roughly the %v cap", elapsed, limit)
	}
	select {
	case handlerErr := <-handlerErr:
		if !errors.Is(handlerErr, context.DeadlineExceeded) {
			t.Fatalf("handler context ended with %v, want context.DeadlineExceeded", handlerErr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("handler was not released by the cap")
	}
}

// TestStreamIdleTimeoutReapsPingOnlyStream pins WithStreamIdleTimeout: a peer
// that keeps the frame clock fresh with pings but sends no data or credit is
// ended with DeadlineExceeded, and the handler context is released.
func TestStreamIdleTimeoutReapsPingOnlyStream(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	handlerErr := make(chan error, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				handlerErr <- err
				return err
			}
			<-ctx.Done()
			handlerErr <- ctx.Err()
			return ctx.Err()
		},
	})
	service, err := Mount(conn, server,
		WithKeepalive(40*time.Millisecond, 500*time.Millisecond),
		WithStreamIdleTimeout(150*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testServerStreamProcedure, "server")
	call.open(&wrapperspb.StringValue{Value: "hi"}, nil)
	call.expect(frameReady)

	// Keep pinging so the keepalive timeout can never be the reason the call
	// ends: only the absence of data or credit may do that.
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		ticker := time.NewTicker(60 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				_ = call.conn.PublishMsg(&nats.Msg{
					Subject: call.reqInbox,
					Header:  nats.Header{headerFrame: {framePing.String()}},
				})
			}
		}
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		frame := nextFrameWithin(t, call, 100*time.Millisecond)
		if frame == nil || frame.kind != frameEnd {
			continue
		}
		endErr, _, err := decodeEndStream(frame.payload)
		if err != nil {
			t.Fatalf("decode end stream: %v", err)
		}
		natstest.RequireCode(t, endErr, connect.CodeDeadlineExceeded)
		select {
		case handlerErr := <-handlerErr:
			// The call is canceled locally; the wire error is DeadlineExceeded,
			// which is what a peer needs to know.
			if !errors.Is(handlerErr, context.Canceled) {
				t.Fatalf("handler context ended with %v, want context.Canceled", handlerErr)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("handler was not released by the idle timeout")
		}
		return
	}
	t.Fatal("a ping-only stream was not reaped by the idle timeout")
}

// TestStreamIdleTimeoutCountsCreditAsProgress is a false-positive boundary: a
// server-streaming call that stays silent for longer than the idle bound is kept
// alive by the credit its client returns while consuming the queued responses.
func TestStreamIdleTimeoutCountsCreditAsProgress(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	const idle = time.Second
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			// Two messages fill the client's window, then the handler goes
			// quiet for longer than the idle bound. The only traffic in that
			// window is the credit the client returns as it drains the queue.
			for i := 0; i < 2; i++ {
				if err := stream.Send(&wrapperspb.StringValue{Value: "burst"}); err != nil {
					return err
				}
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(1200 * time.Millisecond):
			}
			for i := 0; i < 2; i++ {
				if err := stream.Send(&wrapperspb.StringValue{Value: "after"}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	service, err := Mount(conn, server,
		WithWindow(2),
		WithStreamIdleTimeout(idle),
	)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn, WithWindow(2))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := connect.NewClient(transport).CallServerStream(
		ctx,
		serverStreamSpec(),
		&wrapperspb.StringValue{Value: "go"},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })

	// Read the first message late and the second later: two credit frames land
	// well inside the silence, and the newest one pushes the expiry past the
	// handler's wake-up.
	const messages = 4
	for i := 0; i < messages; i++ {
		if i < 2 {
			time.Sleep(200 * time.Millisecond)
		}
		var msg wrapperspb.StringValue
		if err := stream.Receive(&msg); err != nil {
			t.Fatalf("Receive %d: %v", i, err)
		}
	}
	if err := stream.Receive(new(wrapperspb.StringValue)); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive after %d messages: %v, want io.EOF", messages, err)
	}
}

// TestStreamIdleTimeoutIgnoresRepeatedCredit is the other side of the same
// boundary (N2): restating the same cumulative consumed value is not progress,
// so a peer cannot keep an idle stream alive by repeating a credit frame.
func TestStreamIdleTimeoutIgnoresRepeatedCredit(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	const idle = 150 * time.Millisecond
	handlerErr := make(chan error, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				handlerErr <- err
				return err
			}
			// Publish one response so the repeated Connect-Consumed: 1 below is
			// a legal acknowledgement (it cannot exceed the one message sent in
			// this direction); the test is about the value not advancing, not
			// about an out-of-range credit.
			if err := stream.Send(&wrapperspb.StringValue{Value: "tick"}); err != nil {
				handlerErr <- err
				return err
			}
			<-ctx.Done()
			handlerErr <- ctx.Err()
			return ctx.Err()
		},
	})
	service, err := Mount(conn, server,
		WithKeepalive(40*time.Millisecond, 500*time.Millisecond),
		WithStreamIdleTimeout(idle),
	)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testServerStreamProcedure, "server")
	call.open(&wrapperspb.StringValue{Value: "hi"}, nil)
	call.expect(frameReady)

	// The frame clock stays fresh, so only the absence of real progress can end
	// the call. The server sent one message, so consumed: 1 is legal; repeating
	// that same cumulative value must not count as progress.
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		ticker := time.NewTicker(40 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				headers := map[string][]string{}
				setHeader(headers, headerFrame, frameCredit.String())
				setHeaderInt(headers, headerConsumed, 1)
				_ = call.conn.PublishMsg(&nats.Msg{
					Subject: call.reqInbox,
					Header:  nats.Header(headers),
				})
			}
		}
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		frame := nextFrameWithin(t, call, 100*time.Millisecond)
		if frame == nil || frame.kind != frameEnd {
			continue
		}
		endErr, _, err := decodeEndStream(frame.payload)
		if err != nil {
			t.Fatalf("decode end stream: %v", err)
		}
		natstest.RequireCode(t, endErr, connect.CodeDeadlineExceeded)
		select {
		case handlerErr := <-handlerErr:
			if !errors.Is(handlerErr, context.Canceled) {
				t.Fatalf("handler context ended with %v, want context.Canceled", handlerErr)
			}
		case <-time.After(3 * time.Second):
			t.Fatal("handler was not released by the idle timeout")
		}
		return
	}
	t.Fatal("repeated credit frames kept a stream alive past the idle timeout")
}

// TestStreamIdleTimeoutCountsServerSends is the other false-positive boundary:
// with an unlimited window the client never returns credit, so a busy
// server-streaming call keeps itself alive only through its own data frames.
func TestStreamIdleTimeoutCountsServerSends(t *testing.T) {
	t.Parallel()
	assertServerStreamSendsSurviveIdle(t)
}

// assertServerStreamSendsSurviveIdle runs a server-streaming call over an
// unlimited window that lasts well past the idle bound and checks that every
// message arrives.
func assertServerStreamSendsSurviveIdle(t *testing.T) {
	t.Helper()
	conn, _ := natstest.RunServer(t)
	const messages = 6
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			for i := 0; i < messages; i++ {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(80 * time.Millisecond):
				}
				if err := stream.Send(&wrapperspb.StringValue{Value: "tick"}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	// The whole call lasts about 480ms, well over the 150ms idle bound. Only the
	// server's own data frames keep it alive, since an unlimited window means
	// the client never returns credit.
	service, err := Mount(conn, server,
		WithWindow(0),
		// An unlimited window must come with an explicit receive budget.
		WithStreamMaxBytes(1<<20),
		WithStreamIdleTimeout(150*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn,
		WithWindow(0),
		WithStreamMaxBytes(1<<20),
	)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := connect.NewClient(transport).CallServerStream(
		ctx,
		serverStreamSpec(),
		&wrapperspb.StringValue{Value: "go"},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })

	received := 0
	for {
		var msg wrapperspb.StringValue
		err := stream.Receive(&msg)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Receive after %d messages: %v", received, err)
		}
		received++
	}
	if received != messages {
		t.Fatalf("received %d messages, want %d", received, messages)
	}
}
