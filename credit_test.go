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
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestCreditDueStaysOutstandingUntilMarked pins the accounting rule behind
// C19: computing a credit value does not consume it. Only a successful publish
// records it as advertised, so a failed publish can re-send the same cumulative
// value on the next frame without the sender ever seeing a gap.
func TestCreditDueStaysOutstandingUntilMarked(t *testing.T) {
	t.Parallel()
	window := recvWindow{limit: 4}
	for i := 0; i < 4; i++ {
		if err := window.accept(); err != nil {
			t.Fatalf("accept %d: %v", i, err)
		}
	}
	window.dequeue()
	window.dequeue() // Two of four: exactly the half-window threshold.

	credit, due := window.creditDue()
	if !due || credit != 2 {
		t.Fatalf("creditDue = %d, %v; want 2, true", credit, due)
	}
	if !window.outstandingCredit() {
		t.Fatal("outstandingCredit = false before the value was advertised")
	}
	// Reading the value must not consume it: a caller that fails to publish
	// asks again and gets the same cumulative number.
	if again, due := window.creditDue(); !due || again != credit {
		t.Fatalf("second creditDue = %d, %v; want %d, true", again, due, credit)
	}
	window.markCredited(credit)
	if _, due := window.creditDue(); due {
		t.Fatal("creditDue = true after markCredited recorded the value")
	}
	if window.outstandingCredit() {
		t.Fatal("outstandingCredit = true after markCredited recorded the value")
	}
}

// TestFailedPublishKeepsCreditOutstanding is the regression test for R-P0-05:
// a data frame that fails to publish must not record its piggybacked credit as
// advertised. Before the fix the value was marked inside publishLocked before
// PublishMsg ran, so the failure silently dropped it.
func TestFailedPublishKeepsCreditOutstanding(t *testing.T) {
	t.Parallel()
	const maxPayload = 4096
	conn, _ := natstest.RunServerWithOptions(t, func(options *server.Options) {
		options.MaxPayload = maxPayload
	})
	if got := conn.MaxPayload(); got != maxPayload {
		t.Fatalf("client max payload = %d, want %d", got, maxPayload)
	}
	serverSide := connect.NewServer()
	serverSide.Register(cumSumMethod())
	service, err := Mount(conn, serverSide)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	// A window of four makes the credit threshold two, so one consumed
	// response stays below it and the credit rides on the next client frame.
	transport, err := NewTransport(conn, WithWindow(4))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := connect.NewClient(transport).CallClientStream(ctx, bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	if err := stream.Send(&wrapperspb.Int32Value{Value: 1}); err != nil {
		t.Fatalf("Send opening message: %v", err)
	}
	var first wrapperspb.Int32Value
	if err := stream.Receive(&first); err != nil {
		t.Fatalf("Receive: %v", err)
	}

	call := soleClientStream(t, transport)
	call.mu.Lock()
	credit := call.recv.dequeued
	call.mu.Unlock()
	if credit != 1 {
		t.Fatalf("dequeued = %d, want 1", credit)
	}

	// Larger than max_payload, so PublishMsg rejects the frame that would have
	// carried the credit.
	oversized := &wrapperspb.BytesValue{Value: make([]byte, 2*maxPayload)}
	if err := stream.Send(oversized); connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Fatalf("oversized Send = %v, want ResourceExhausted", err)
	}
	call.mu.Lock()
	lastCredited, outstanding := call.recv.lastCredited, call.recv.outstandingCredit()
	call.mu.Unlock()
	if lastCredited != 0 {
		t.Fatalf("lastCredited = %d after a failed publish, want 0", lastCredited)
	}
	if !outstanding {
		t.Fatal("outstandingCredit = false after a failed publish; the credit was lost")
	}

	// The next frame that does publish carries the value and only then records
	// it as advertised.
	if err := stream.Send(&wrapperspb.Int32Value{Value: 2}); err != nil {
		t.Fatalf("Send after the failed frame: %v", err)
	}
	call.mu.Lock()
	lastCredited, outstanding = call.recv.lastCredited, call.recv.outstandingCredit()
	call.mu.Unlock()
	if lastCredited != credit {
		t.Fatalf("lastCredited = %d after a successful frame, want %d", lastCredited, credit)
	}
	if outstanding {
		t.Fatal("outstandingCredit = true after a successful frame carried the value")
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestPingCarriesConsumedWhenWindowLimited covers the second half of R-P0-05:
// with a finite window every keepalive ping restates the cumulative consumed
// count, so a credit frame lost after it left the sender still reaches the
// peer. A window of two makes the credit threshold one, so the count has
// already been advertised by the time the ping is sent — the ping must add it
// again on its own, not merely piggyback an outstanding value. An unlimited
// window has no credit semantics, so the header is omitted.
func TestPingCarriesConsumedWhenWindowLimited(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		options []Option
		want    string
	}{
		{name: "limited window", options: []Option{WithWindow(2)}, want: "1"},
		{
			name:    "unlimited window",
			options: []Option{WithWindow(0), WithReadBuffer(64), WithStreamMaxBytes(1 << 20)},
			want:    "",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			conn, _ := natstest.RunServer(t)
			serverSide := connect.NewServer()
			serverSide.Register(cumSumMethod())
			service, err := Mount(conn, serverSide)
			if err != nil {
				t.Fatalf("Mount: %v", err)
			}
			t.Cleanup(func() { _ = service.Shutdown(context.Background()) })
			transport, err := NewTransport(conn, testCase.options...)
			if err != nil {
				t.Fatalf("NewTransport: %v", err)
			}
			t.Cleanup(func() { _ = transport.Close() })
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			stream, err := connect.NewClient(transport).CallClientStream(ctx, bidiSpec())
			if err != nil {
				t.Fatalf("CallClientStream: %v", err)
			}
			if err := stream.Send(&wrapperspb.Int32Value{Value: 1}); err != nil {
				t.Fatalf("Send: %v", err)
			}
			var response wrapperspb.Int32Value
			if err := stream.Receive(&response); err != nil {
				t.Fatalf("Receive: %v", err)
			}
			call := soleClientStream(t, transport)
			call.mu.Lock()
			inbox := call.reqInbox
			outstanding := call.recv.outstandingCredit()
			call.mu.Unlock()
			if testCase.want != "" && outstanding {
				t.Fatal("credit is still outstanding; the ping would only piggyback it")
			}
			frames := subscribeFrames(t, conn, inbox)

			deadline := time.Now().Add(5 * time.Second)
			for {
				// TryLock can skip a ping that races ordinary stream work, so a
				// skipped attempt simply retries.
				if err := call.sendKeepalivePing(); err != nil {
					t.Fatalf("sendKeepalivePing: %v", err)
				}
				ping := waitForPing(frames, 200*time.Millisecond)
				if ping != nil {
					if got := ping.Header.Get(headerConsumed); got != testCase.want {
						t.Fatalf("%s on ping = %q, want %q", headerConsumed, got, testCase.want)
					}
					return
				}
				if time.Now().After(deadline) {
					t.Fatal("no keepalive ping observed")
				}
			}
		})
	}
}

// TestServerPingCarriesConsumedWhenWindowLimited is the server-side twin: a
// handler that has consumed a request restates that count on its next ping, and
// an unlimited window sends no credit header at all.
func TestServerPingCarriesConsumedWhenWindowLimited(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		options []Option
		want    string
	}{
		{name: "limited window", options: []Option{WithWindow(2)}, want: "1"},
		{
			name:    "unlimited window",
			options: []Option{WithWindow(0), WithReadBuffer(64), WithStreamMaxBytes(1 << 20)},
			want:    "",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			conn, _ := natstest.RunServer(t)
			received := make(chan struct{})
			serverSide := connect.NewServer()
			serverSide.Register(connect.Method{
				Spec: bidiSpec(),
				Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
					var request wrapperspb.StringValue
					if err := stream.Receive(&request); err != nil {
						return err
					}
					close(received)
					<-ctx.Done()
					return ctx.Err()
				},
			})
			service, err := Mount(conn, serverSide, testCase.options...)
			if err != nil {
				t.Fatalf("Mount: %v", err)
			}
			t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

			call := newRawCall(t, conn, testBidiProcedure, "bidi")
			call.open(nil, nil)
			call.expect(frameReady)
			call.send(&wrapperspb.StringValue{Value: "req"})
			select {
			case <-received:
			case <-time.After(5 * time.Second):
				t.Fatal("handler did not receive the request")
			}

			stream := soleServerStream(t, service)
			stream.mu.Lock()
			outstanding := stream.recv.outstandingCredit()
			stream.mu.Unlock()
			if testCase.want != "" && outstanding {
				t.Fatal("credit is still outstanding; the ping would only piggyback it")
			}
			if err := stream.sendKeepalivePing(); err != nil {
				t.Fatalf("sendKeepalivePing: %v", err)
			}
			frame := expectPingFrame(t, call)
			if got := headerValue(frame, headerConsumed); got != testCase.want {
				t.Fatalf("%s on ping = %q, want %q", headerConsumed, got, testCase.want)
			}
		})
	}
}

// soleClientStream returns the only stream registered on the transport.
func soleClientStream(t *testing.T, transport *Transport) *clientStream {
	t.Helper()
	transport.mu.Lock()
	defer transport.mu.Unlock()
	if len(transport.streams) != 1 {
		t.Fatalf("transport has %d streams, want 1", len(transport.streams))
	}
	for _, call := range transport.streams {
		stream, ok := call.(*clientStream)
		if !ok {
			t.Fatalf("registered call is %T, want *clientStream", call)
		}
		return stream
	}
	return nil
}

// soleServerStream returns the only stream registered on the service.
func soleServerStream(t *testing.T, service *Service) *serverStream {
	t.Helper()
	service.mu.Lock()
	defer service.mu.Unlock()
	if len(service.streams) != 1 {
		t.Fatalf("service has %d streams, want 1", len(service.streams))
	}
	for stream := range service.streams {
		return stream
	}
	return nil
}

// subscribeFrames subscribes to subject and flushes the connection so the
// subscription exists on the server before the caller publishes anything.
func subscribeFrames(t *testing.T, conn *nats.Conn, subject string) <-chan *nats.Msg {
	t.Helper()
	frames := make(chan *nats.Msg, 16)
	sub, err := conn.ChanSubscribe(subject, frames)
	if err != nil {
		t.Fatalf("subscribe %q: %v", subject, err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	return frames
}

// waitForPing drains frames for at most quiet, returning the first ping and
// ignoring credit or message frames that ordinary flow control published first.
func waitForPing(frames <-chan *nats.Msg, quiet time.Duration) *nats.Msg {
	timer := time.NewTimer(quiet)
	defer timer.Stop()
	for {
		select {
		case msg := <-frames:
			if msg.Header.Get(headerFrame) == "ping" {
				return msg
			}
		case <-timer.C:
			return nil
		}
	}
}

// expectPingFrame reads frames until a ping arrives, skipping the stand-alone
// credit frame that a small window publishes as soon as the handler consumes.
func expectPingFrame(t *testing.T, call *rawCall) *rawFrame {
	t.Helper()
	for i := 0; i < 8; i++ {
		frame := call.next()
		if frame.kind == framePing {
			return frame
		}
	}
	t.Fatal("no ping frame observed")
	return nil
}
