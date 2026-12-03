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

// These cases pin the rule that the first terminal decision wins. Shutdown
// calls abortWith on every call still registered, and a call is unregistered
// only after its handler returns, so abortWith can run after a peer cancel, a
// protocol error, an expired deadline, keepalive expiry, or a handler status
// was already decided. In that window abortWith must add nothing: no second
// end frame, no second unary status, and no change to the code reported by
// Metrics.
//
// The interleaving is forced rather than raced: the handler is held on release,
// the test invokes the same internal methods the transport uses, and only then
// lets the handler finish. TestShutdownKeepsPeerCanceledOutcome covers the
// peer-cancel cells of the same matrix in shutdown_test.go.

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

// shutdownAbort is the error Service.Shutdown passes to abortWith.
func shutdownAbort() *connect.Error {
	return errorf(connect.CodeUnavailable, "server is shutting down")
}

// singleLiveStream returns the only registered frame stream.
func singleLiveStream(t *testing.T, service *Service) *serverStream {
	t.Helper()
	service.mu.Lock()
	defer service.mu.Unlock()
	if got := len(service.streams); got != 1 {
		t.Fatalf("live streams = %d, want 1", got)
	}
	for stream := range service.streams {
		return stream
	}
	return nil
}

// singleLiveUnary returns the only registered single-message unary call.
func singleLiveUnary(t *testing.T, service *Service) *serverUnaryCall {
	t.Helper()
	calls := service.snapshotUnaryCalls()
	if len(calls) != 1 {
		t.Fatalf("live unary calls = %d, want 1", len(calls))
	}
	return calls[0]
}

// subscribeRaw adds a second subscription to a response inbox. The Transport's
// own subscription consumes the call, but a plain subscriber still receives a
// copy, which lets the test count terminal messages independently of what the
// client happened to observe.
func subscribeRaw(t *testing.T, conn *nats.Conn, subject string) *nats.Subscription {
	t.Helper()
	sub, err := conn.SubscribeSync(subject)
	if err != nil {
		t.Fatalf("SubscribeSync(%q): %v", subject, err)
	}
	// Flush, so the broker has the subscription before a server response can be
	// published to it.
	if err := conn.Flush(); err != nil {
		t.Fatalf("Flush after subscribing to %q: %v", subject, err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	return sub
}

// codeOK is the zero status code. connect v2 deliberately omits a named
// constant for success, but a clean end frame carries it.
const codeOK connect.Code = 0

// collectTerminalCodes reads terminal messages until want have arrived, then
// drains briefly. decode reports whether a message is terminal and which code
// it carries. Any message beyond want is part of the returned slice, so a
// caller comparing the length catches a duplicate terminal frame.
func collectTerminalCodes(
	t *testing.T,
	sub *nats.Subscription,
	want int,
	decode func(*testing.T, *nats.Msg) (connect.Code, bool),
) []connect.Code {
	t.Helper()
	timeout := 2 * time.Second
	if want == 0 {
		// A negative check: nothing is expected, but give an in-process broker
		// the same room it would get under a slow race build.
		timeout = time.Second
	}
	codes := make([]connect.Code, 0, want)
	for len(codes) < want {
		msg, err := sub.NextMsg(timeout)
		if err != nil {
			t.Fatalf("waiting for terminal message %d: %v", len(codes)+1, err)
		}
		if code, ok := decode(t, msg); ok {
			codes = append(codes, code)
		}
	}
	for {
		msg, err := sub.NextMsg(500 * time.Millisecond)
		if err != nil {
			return codes
		}
		if code, ok := decode(t, msg); ok {
			codes = append(codes, code)
		}
	}
}

// endFrameCode decodes a frame from the response inbox and reports whether it
// is the end frame.
func endFrameCode(t *testing.T, msg *nats.Msg) (connect.Code, bool) {
	t.Helper()
	frame, err := parseFrame(msg.Header, msg.Data)
	if err != nil {
		t.Fatalf("parse response frame: %v", err)
	}
	if frame.kind != frameEnd {
		return codeOK, false
	}
	end, _, err := decodeEndStream(frame.payload)
	if err != nil {
		t.Fatalf("decode end frame: %v", err)
	}
	if end == nil {
		return codeOK, true
	}
	return end.Code(), true
}

// unaryStatusCode reports the code carried by one single-message status. A
// message without an error header is a success body, which these cases should
// never publish; CodeOK makes that visible in the assertion.
func unaryStatusCode(t *testing.T, msg *nats.Msg) (connect.Code, bool) {
	t.Helper()
	code := msg.Header.Get(headerErrorCode)
	if code == "" {
		return codeOK, true
	}
	return parseConnectCode(code), true
}

// TestShutdownKeepsEstablishedStreamReason covers the frame path. Each case
// decides a terminal reason, then runs the abort Shutdown would run, and checks
// that the reason and the end-frame count are unchanged.
func TestShutdownKeepsEstablishedStreamReason(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name          string
		establish     func(*serverStream)
		wantServer    connect.Code
		wantEndFrames int
	}{
		{
			name: "protocol_error",
			establish: func(stream *serverStream) {
				stream.terminate(errorf(connect.CodeInternal, "unexpected request frame"))
			},
			wantServer:    connect.CodeInternal,
			wantEndFrames: 1,
		},
		{
			name: "deadline_end",
			establish: func(stream *serverStream) {
				// timeout publishes the end frame; cancel mirrors the context
				// ending that watchContext observes in production.
				stream.timeout()
				stream.cancel()
			},
			wantServer:    connect.CodeDeadlineExceeded,
			wantEndFrames: 1,
		},
		{
			name: "keepalive_expired",
			establish: func(stream *serverStream) {
				stream.keepaliveExpired()
			},
			wantServer:    connect.CodeCanceled,
			wantEndFrames: 0,
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			release := make(chan struct{})
			started := make(chan struct{})
			var serverEnded atomic.Int32
			var serverCode atomic.Int32
			rpc := connect.NewServer()
			rpc.Register(connect.Method{
				Spec: bidiSpec(),
				Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
					var req wrapperspb.Int32Value
					if err := stream.Receive(&req); err != nil {
						return err
					}
					if err := stream.Send(&wrapperspb.Int32Value{Value: req.Value}); err != nil {
						return err
					}
					close(started)
					<-ctx.Done()
					<-release
					return ctx.Err()
				},
			})
			service, transport, serverConn, clientConn := startServicePoolPair(t, rpc, WithMetrics(Metrics{
				StreamEnded: func(info StreamMetrics, err *connect.Error) {
					if info.Server {
						serverCode.Store(int32(connect.CodeOf(err)))
						serverEnded.Add(1)
					}
				},
			}))
			stream, err := transport.NewClientStream(context.Background(), bidiSpec())
			if err != nil {
				t.Fatalf("NewClientStream: %v", err)
			}
			if err := stream.Send(&wrapperspb.Int32Value{Value: 1}); err != nil {
				t.Fatalf("Send: %v", err)
			}
			var echo wrapperspb.Int32Value
			if err := stream.Receive(&echo); err != nil {
				t.Fatalf("Receive: %v", err)
			}
			awaitClosed(t, started, "the handler to receive its request")

			live := singleLiveStream(t, service)
			sub := subscribeRaw(t, clientConn, live.respInbox)

			testCase.establish(live)
			live.abortWith(shutdownAbort())
			if err := serverConn.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			close(release)

			if testCase.wantEndFrames > 0 {
				var second wrapperspb.Int32Value
				err := stream.Receive(&second)
				natstest.RequireCode(t, err, testCase.wantServer)
			}

			eventually(t, 5*time.Second, "the server StreamEnded callback", func() bool {
				return serverEnded.Load() == 1
			})
			if got := connect.Code(serverCode.Load()); got != testCase.wantServer {
				t.Fatalf("server StreamEnded code = %v, want %v", got, testCase.wantServer)
			}

			live.mu.Lock()
			endSent, endErr := live.endSent, live.endErr
			live.mu.Unlock()
			if want := testCase.wantEndFrames > 0; endSent != want {
				t.Fatalf("end frame published = %t, want %t", endSent, want)
			}
			if endSent && connect.CodeOf(endErr) != testCase.wantServer {
				t.Fatalf("published end code = %v, want %v", connect.CodeOf(endErr), testCase.wantServer)
			}

			codes := collectTerminalCodes(t, sub, testCase.wantEndFrames, endFrameCode)
			if len(codes) != testCase.wantEndFrames {
				t.Fatalf("end frames = %d (%v), want %d", len(codes), codes, testCase.wantEndFrames)
			}
			for _, code := range codes {
				if code != testCase.wantServer {
					t.Fatalf("end frame code = %v, want %v", code, testCase.wantServer)
				}
			}
		})
	}
}

// TestShutdownKeepsFirstUnaryStatus covers the single-message path. The first
// case lets the abort win; the second lets the handler's status win and then
// runs the abort after the client already has the response, which is the stale
// snapshot Shutdown can act on. Either way exactly one status may be published.
func TestShutdownKeepsFirstUnaryStatus(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name        string
		finishFirst bool
		want        connect.Code
	}{
		{name: "abort_before_finish", want: connect.CodeUnavailable},
		{name: "finish_before_abort", finishFirst: true, want: connect.CodeInternal},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			release := make(chan struct{})
			started := make(chan struct{})
			var serverEnded atomic.Int32
			var serverCode atomic.Int32
			handlerErr := errorf(connect.CodeInternal, "handler failed")
			rpc := connect.NewServer()
			rpc.Register(shutdownMethod(testPingProcedure, started, func(context.Context) error {
				<-release
				return handlerErr
			}))
			service, transport, serverConn, clientConn := startServicePoolPair(t, rpc, WithMetrics(Metrics{
				StreamEnded: func(info StreamMetrics, err *connect.Error) {
					if info.Server {
						serverCode.Store(int32(connect.CodeOf(err)))
						serverEnded.Add(1)
					}
				},
			}))
			client := connect.NewClient(transport)
			results := make(chan error, 1)
			go func() {
				var out wrapperspb.StringValue
				results <- client.CallUnary(
					context.Background(),
					testSpec(),
					&wrapperspb.StringValue{Value: "hi"},
					&out,
				)
			}()
			awaitClosed(t, started, "the handler to receive its request")

			call := singleLiveUnary(t, service)
			sub := subscribeRaw(t, clientConn, call.respInbox)

			if testCase.finishFirst {
				close(release)
				select {
				case err := <-results:
					natstest.RequireCode(t, err, testCase.want)
				case <-time.After(5 * time.Second):
					t.Fatal("the call did not finish before the shutdown abort")
				}
				call.abortWith(shutdownAbort())
			} else {
				call.abortWith(shutdownAbort())
				close(release)
				select {
				case err := <-results:
					natstest.RequireCode(t, err, testCase.want)
				case <-time.After(5 * time.Second):
					t.Fatal("the call did not finish after the shutdown abort")
				}
			}

			eventually(t, 5*time.Second, "the server StreamEnded callback", func() bool {
				return serverEnded.Load() == 1
			})
			if got := connect.Code(serverCode.Load()); got != testCase.want {
				t.Fatalf("server StreamEnded code = %v, want %v", got, testCase.want)
			}
			if err := serverConn.Flush(); err != nil {
				t.Fatalf("Flush: %v", err)
			}
			codes := collectTerminalCodes(t, sub, 1, unaryStatusCode)
			if len(codes) != 1 {
				t.Fatalf("status messages = %d (%v), want 1", len(codes), codes)
			}
			if codes[0] != testCase.want {
				t.Fatalf("status code = %v, want %v", codes[0], testCase.want)
			}
		})
	}
}
