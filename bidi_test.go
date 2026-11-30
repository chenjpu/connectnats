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
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"connectrpc.com/connectnats/internal/natstest"
)

const testBidiProcedure = "/acme.ping.v1.PingService/CumSum"

// bidiSpec is the bidi twin of testSpec. Every bidi test registers its handler
// under this procedure so the shared helpers keep working.
func bidiSpec() connect.Spec {
	return connect.Spec{Procedure: testBidiProcedure, StreamType: connect.StreamTypeBidi}
}

// cumSumMethod implements the semantics of connect-go's PingService.CumSum
// fixture: it adds every request value to a running total and echoes it. The
// fixture lives in connect-go's internal gen package, which another module may
// not import, so the transport tests drive the same shape by hand.
func cumSumMethod() connect.Method {
	return connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var sum int32
			for {
				var req wrapperspb.Int32Value
				err := stream.Receive(&req)
				if errors.Is(err, io.EOF) {
					return nil
				}
				if err != nil {
					return err
				}
				sum += req.Value
				if err := stream.Send(&wrapperspb.Int32Value{Value: sum}); err != nil {
					return err
				}
			}
		},
	}
}

// TestBidiCumSum is the ping-pong case: one goroutine calls Send while the test
// goroutine calls Receive, for as long as the stream lasts. It covers M5-T1
// (concurrent Send and Receive), M5-T7 (10k interleaved echoes), and M5-T5 for
// the graceful path (the client drains what is queued before the end).
func TestBidiCumSum(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		name    string
		count   int
		options []Option
	}{
		{name: "interleaved", count: 10_000},
		{name: "windowed", count: 200, options: []Option{WithWindow(2)}},
	} {
		testCase := testCase
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			serverStats := make(chan connect.MessageStats, 1)
			server := connect.NewServer()
			server.Register(connect.Method{
				Spec: bidiSpec(),
				Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
					var sum int32
					for {
						var req wrapperspb.Int32Value
						err := stream.Receive(&req)
						if errors.Is(err, io.EOF) {
							break
						}
						if err != nil {
							return err
						}
						sum += req.Value
						if err := stream.Send(&wrapperspb.Int32Value{Value: sum}); err != nil {
							return err
						}
					}
					info, _ := connect.CallInfoForServerContext(ctx)
					serverStats <- info.ReceiveStats
					return nil
				},
			})
			transport := startService(t, server, testCase.options...)
			client := connect.NewClient(transport)

			ctx, info := connect.NewClientContext(context.Background())
			stream, err := client.CallClientStream(ctx, bidiSpec())
			if err != nil {
				t.Fatalf("CallClientStream: %v", err)
			}
			defer func() { _ = stream.Close() }()

			var sendErr error
			var sender sync.WaitGroup
			sender.Add(1)
			go func() {
				defer sender.Done()
				for i := 0; i < testCase.count; i++ {
					if err := stream.Send(&wrapperspb.Int32Value{Value: 1}); err != nil {
						sendErr = err
						return
					}
				}
				sendErr = stream.CloseSend()
			}()

			for i := 1; i <= testCase.count; i++ {
				var res wrapperspb.Int32Value
				if err := stream.Receive(&res); err != nil {
					t.Fatalf("Receive %d: %v", i, err)
				}
				if want := int32(i); res.Value != want {
					t.Fatalf("response %d = %d, want %d", i, res.Value, want)
				}
			}
			var res wrapperspb.Int32Value
			if err := stream.Receive(&res); !errors.Is(err, io.EOF) {
				t.Fatalf("Receive after the stream ended = %v, want io.EOF", err)
			}
			sender.Wait()
			if sendErr != nil {
				t.Fatalf("sender: %v", sendErr)
			}
			if info.SendStats.Size == 0 || info.ReceiveStats.Size == 0 {
				t.Errorf("client stats = %+v/%+v, want non-zero sizes", info.SendStats, info.ReceiveStats)
			}
			select {
			case got := <-serverStats:
				if got.Size == 0 {
					t.Errorf("server ReceiveStats = %+v, want a non-zero size", got)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("handler did not report ReceiveStats")
			}
		})
	}
}

// TestBidiCloseSendThenReceive checks M5-T2: after CloseSend the request
// direction is closed, but the response direction keeps delivering messages and
// the end frame. It also checks the client's Send reports io.EOF and CloseSend
// is idempotent.
func TestBidiCloseSendThenReceive(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			for {
				var req wrapperspb.StringValue
				err := stream.Receive(&req)
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					return err
				}
				if err := stream.Send(&wrapperspb.StringValue{Value: "echo:" + req.Value}); err != nil {
					return err
				}
			}
			for i := 0; i < 3; i++ {
				if err := stream.Send(&wrapperspb.StringValue{Value: fmt.Sprintf("after:%d", i)}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	client := connect.NewClient(startService(t, server))

	stream, err := client.CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	defer func() { _ = stream.Close() }()

	if err := stream.Send(&wrapperspb.StringValue{Value: "one"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	var msg wrapperspb.StringValue
	if err := stream.Receive(&msg); err != nil {
		t.Fatalf("Receive echo: %v", err)
	}
	if msg.Value != "echo:one" {
		t.Fatalf("echo = %q, want echo:one", msg.Value)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("second CloseSend: %v", err)
	}
	if err := stream.Send(&wrapperspb.StringValue{Value: "late"}); !errors.Is(err, io.EOF) {
		t.Fatalf("Send after CloseSend = %v, want io.EOF", err)
	}
	for i := 0; i < 3; i++ {
		if err := stream.Receive(&msg); err != nil {
			t.Fatalf("Receive after CloseSend %d: %v", i, err)
		}
		if want := fmt.Sprintf("after:%d", i); msg.Value != want {
			t.Fatalf("message %d = %q, want %q", i, msg.Value, want)
		}
	}
	if err := stream.Receive(&msg); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive after end = %v, want io.EOF", err)
	}
}

// TestBidiServerFirst checks M5-T8's server-first order: the handler flushes
// headers and sends a message before it receives anything.
func TestBidiServerFirst(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			info, _ := connect.CallInfoForServerContext(ctx)
			info.ResponseHeader().Set("x-server-first", "yes")
			if err := stream.SendHeaders(); err != nil {
				return err
			}
			if err := stream.Send(&wrapperspb.StringValue{Value: "first"}); err != nil {
				return err
			}
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			if req.Value != "second" {
				return connect.NewError(connect.CodeInvalidArgument, "unexpected request")
			}
			return nil
		},
	})
	client := connect.NewClient(startService(t, server))

	ctx, info := connect.NewClientContext(context.Background())
	stream, err := client.CallClientStream(ctx, bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	defer func() { _ = stream.Close() }()

	var msg wrapperspb.StringValue
	if err := stream.Receive(&msg); err != nil {
		t.Fatalf("Receive: %v", err)
	}
	if msg.Value != "first" {
		t.Fatalf("first message = %q, want first", msg.Value)
	}
	if got := info.ResponseHeader().Get("x-server-first"); got != "yes" {
		t.Errorf("header = %q, want yes", got)
	}
	if err := stream.Send(&wrapperspb.StringValue{Value: "second"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	if err := stream.Receive(&msg); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive after end = %v, want io.EOF", err)
	}
}

// TestBidiClientFirst checks M5-T8's client-first order: the first Send rides
// on open and the handler answers it.
func TestBidiClientFirst(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(cumSumMethod())
	client := connect.NewClient(startService(t, server))

	stream, err := client.CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	defer func() { _ = stream.Close() }()

	if err := stream.Send(&wrapperspb.Int32Value{Value: 7}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	var res wrapperspb.Int32Value
	if err := stream.Receive(&res); err != nil {
		t.Fatalf("Receive: %v", err)
	}
	if res.Value != 7 {
		t.Fatalf("response = %d, want 7", res.Value)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	if err := stream.Receive(&res); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive after end = %v, want io.EOF", err)
	}
}

// TestBidiEmptyStream checks M5-T9: CloseSend without a message ends the
// request direction, the handler sees io.EOF, and the client sees io.EOF.
func TestBidiEmptyStream(t *testing.T) {
	t.Parallel()
	receiveErrs := make(chan error, 2)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			for i := 0; i < 2; i++ {
				err := stream.Receive(&req)
				receiveErrs <- err
				if !errors.Is(err, io.EOF) {
					return err
				}
			}
			return nil
		},
	})
	client := connect.NewClient(startService(t, server))

	stream, err := client.CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	defer func() { _ = stream.Close() }()
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	var msg wrapperspb.StringValue
	if err := stream.Receive(&msg); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive = %v, want io.EOF", err)
	}
	for i := 0; i < 2; i++ {
		select {
		case err := <-receiveErrs:
			if !errors.Is(err, io.EOF) {
				t.Fatalf("server Receive %d = %v, want io.EOF", i, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("server Receive %d did not return", i)
		}
	}
}

// TestBidiServerSendAfterReceiveEOF checks M5-T3: the handler keeps sending
// after the request direction ends, with a small window so the client's credit
// frames have to keep flowing after CloseSend (M5-T2).
func TestBidiServerSendAfterReceiveEOF(t *testing.T) {
	t.Parallel()
	const count = 100
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			for {
				var req wrapperspb.StringValue
				err := stream.Receive(&req)
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					return err
				}
			}
			for i := 0; i < count; i++ {
				if err := stream.Send(&wrapperspb.StringValue{Value: fmt.Sprint(i)}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	client := connect.NewClient(startService(t, server, WithWindow(2)))

	stream, err := client.CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	defer func() { _ = stream.Close() }()
	for i := 0; i < 3; i++ {
		if err := stream.Send(&wrapperspb.StringValue{Value: "req"}); err != nil {
			t.Fatalf("Send %d: %v", i, err)
		}
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	for i := 0; i < count; i++ {
		var msg wrapperspb.StringValue
		if err := stream.Receive(&msg); err != nil {
			t.Fatalf("Receive %d: %v", i, err)
		}
		if want := fmt.Sprint(i); msg.Value != want {
			t.Fatalf("message %d = %q, want %q", i, msg.Value, want)
		}
	}
	var msg wrapperspb.StringValue
	if err := stream.Receive(&msg); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive after end = %v, want io.EOF", err)
	}
}

// TestBidiMessageAfterCloseSend checks M5-T4 with hand-built frames: a msg that
// follows close-send is a protocol error, the handler never sees it, and the
// call ends with Internal (protocol.md §5.4).
func TestBidiMessageAfterCloseSend(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	handlerErr := make(chan error, 1)
	delivered := make(chan string, 4)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var first wrapperspb.StringValue
			if err := stream.Receive(&first); err != nil {
				handlerErr <- err
				return err
			}
			delivered <- first.Value
			// Give the reader time to process close-send and the frame after
			// it, so the next Receive observes the violation instead of EOF.
			time.Sleep(50 * time.Millisecond)
			var second wrapperspb.StringValue
			err := stream.Receive(&second)
			if err == nil {
				delivered <- second.Value
			}
			handlerErr <- err
			return err
		},
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testBidiProcedure, "bidi")
	call.open(&wrapperspb.StringValue{Value: "one"}, nil)
	call.expect(frameReady)
	call.closeSend()
	call.send(&wrapperspb.StringValue{Value: "two"})

	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeInternal)
	if !strings.Contains(endErr.Message(), "after the request direction ended") {
		t.Errorf("error = %q, want it to mention the ended request direction", endErr)
	}
	select {
	case err := <-handlerErr:
		natstest.RequireCode(t, err, connect.CodeInternal)
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not observe the protocol error")
	}
	for {
		select {
		case value := <-delivered:
			if value == "two" {
				t.Fatal("message sent after close-send reached the handler")
			}
		default:
			return
		}
	}
}

// TestBidiFinalizeOnce checks M5-T6: the reader and the handler race for the
// end of the stream, but exactly one end frame is published.
func TestBidiFinalizeOnce(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, _ connect.ServerStream) error {
			// Returning without a Receive lets the handler finish while the
			// reader is still draining the burst below.
			time.Sleep(5 * time.Millisecond)
			return nil
		},
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testBidiProcedure, "bidi")
	call.open(nil, nil)
	// The burst races the handler's return: some frames arrive before the end,
	// some after, and neither may produce a second end frame.
	for i := 0; i < 50; i++ {
		call.send(&wrapperspb.StringValue{Value: fmt.Sprint(i)})
	}

	seenReady, ends := false, 0
	for {
		frame := nextFrameWithin(t, call, 200*time.Millisecond)
		if frame == nil {
			break
		}
		switch frame.kind {
		case frameReady:
			seenReady = true
		case frameEnd:
			ends++
		}
	}
	if !seenReady {
		t.Error("no ready frame before the end")
	}
	if ends != 1 {
		t.Errorf("observed %d end frames, want 1", ends)
	}
}

// TestBidiSendStallDeadline checks M5-T10's context path: a Send that waits for
// credit must stop when the call deadline passes, even though
// WithSendStallTimeout is not implemented yet. The frames are hand-built so the
// client cannot send a cancel first and turn the deadline into Canceled.
//
// M6-T7 changed the endpoint slightly: the server now reports its own deadline
// with an end frame, because the peer is alive and a client that does not
// enforce the deadline locally would otherwise hang.
func TestBidiSendStallDeadline(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	sendErr := make(chan error, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			for i := 0; i < 3; i++ {
				// The peer advertised a window of one message and never reads,
				// so the second Send has to wait for credit.
				if err := stream.Send(&wrapperspb.StringValue{Value: fmt.Sprint(i)}); err != nil {
					sendErr <- err
					return err
				}
			}
			sendErr <- nil
			return nil
		},
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testBidiProcedure, "bidi")
	call.window = 1
	call.open(nil, func(h map[string][]string) {
		setHeaderInt(h, headerTimeoutMs, 200)
	})
	call.expect(frameReady)
	call.expect(frameMsg) // the only message the window admits

	select {
	case err := <-sendErr:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("handler Send = %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler Send did not stop after the deadline")
	}
	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeDeadlineExceeded)
	// end is the last frame on the response inbox (protocol.md §4.1 rule 3).
	call.expectSilence()
}

// nextFrameWithin waits up to timeout for one frame and returns nil on timeout.
func nextFrameWithin(t *testing.T, call *rawCall, timeout time.Duration) *rawFrame {
	t.Helper()
	msg, err := call.sub.NextMsg(timeout)
	if err != nil {
		return nil
	}
	header, err := canonicalizeHeaders(msg.Header)
	if err != nil {
		t.Fatalf("canonicalize headers: %v", err)
	}
	frame, err := parseFrame(msg.Header, msg.Data)
	if err != nil {
		t.Fatalf("parseFrame: %v", err)
	}
	return &rawFrame{kind: frame.kind, header: header, payload: frame.payload}
}
