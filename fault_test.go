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
	"fmt"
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
	if got := open.Header.Get(headerFrame); got != frameOpen.String() {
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

// scriptFrame is one frame a scriptedServer publishes to the client's response
// inbox.
type scriptFrame struct {
	kind    frameKind
	headers map[string][]string
	payload []byte
}

// scriptedServer answers frame-form opens with an exact frame sequence. Fault
// tests use it so a dropped, duplicated, or reordered frame is stated by the
// test; an overflow test can only say that some frame was lost.
type scriptedServer struct {
	conn  *nats.Conn
	opens *nats.Subscription
}

func newScriptedServer(t *testing.T, conn *nats.Conn, procedure string) *scriptedServer {
	t.Helper()
	subject, err := subjectForProcedure(testSubjectPrefix, procedure)
	if err != nil {
		t.Fatalf("subjectForProcedure: %v", err)
	}
	opens, err := conn.SubscribeSync(subject)
	if err != nil {
		t.Fatalf("subscribe %s: %v", subject, err)
	}
	t.Cleanup(func() { _ = opens.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush scripted server subscription: %v", err)
	}
	return &scriptedServer{conn: conn, opens: opens}
}

// serve waits for the next open and publishes build's frames to its reply
// inbox. The frames are built after open arrives because the client's inbox is
// only known then. The returned channel receives exactly one error, after the
// script has finished.
func (s *scriptedServer) serve(build func(reply string) []scriptFrame) <-chan error {
	served := make(chan error, 1)
	go func() {
		open, err := s.opens.NextMsg(5 * time.Second)
		if err != nil {
			served <- fmt.Errorf("scripted server: wait for open: %w", err)
			return
		}
		for _, frame := range build(open.Reply) {
			if err := s.conn.PublishMsg(&nats.Msg{
				Subject: open.Reply,
				Header:  nats.Header(frame.headers),
				Data:    frame.payload,
			}); err != nil {
				served <- fmt.Errorf("scripted server: publish %s frame: %w", frame.kind, err)
				return
			}
		}
		served <- s.conn.Flush()
	}()
	return served
}

// frameReadyAt builds a ready frame advertising window.
func frameReadyAt(window int) scriptFrame {
	return scriptFrame{kind: frameReady, headers: readyFrameHeaders(window)}
}

// frameMessage builds a msg frame carrying seq and payload.
func frameMessage(seq int64, payload []byte) scriptFrame {
	headers := map[string][]string{}
	setHeader(headers, headerFrame, frameMsg.String())
	setHeaderInt(headers, headerSeq, seq)
	return scriptFrame{kind: frameMsg, headers: headers, payload: payload}
}

// frameEndOfStream builds a successful end frame.
func frameEndOfStream() scriptFrame {
	return scriptFrame{kind: frameEnd, headers: map[string][]string{headerFrame: {frameEnd.String()}}}
}

// TestClientRejectsSequenceFaults pins protocol.md §8.1 on the client: a msg
// frame whose Connect-Seq is not exactly the next number ends the call with
// DataLoss, whether the frame was lost, duplicated, or reordered. The scripted
// server produces the exact sequence, so each fault is proven instead of being
// an unspecified frame inside a flood.
func TestClientRejectsSequenceFaults(t *testing.T) {
	t.Parallel()
	payload := marshalString(t, &wrapperspb.StringValue{Value: "x"})
	tests := []struct {
		name   string
		frames []scriptFrame
	}{
		{
			name:   "dropped frame leaves a gap",
			frames: []scriptFrame{frameMessage(1, payload), frameMessage(3, payload)},
		},
		{
			name:   "duplicated frame repeats a sequence",
			frames: []scriptFrame{frameMessage(1, payload), frameMessage(1, payload)},
		},
		{
			name:   "reordered frames arrive late",
			frames: []scriptFrame{frameMessage(2, payload), frameMessage(1, payload)},
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			conn, _ := natstest.RunServer(t)
			peer := newScriptedServer(t, conn, testBidiProcedure)
			served := peer.serve(func(string) []scriptFrame {
				frames := append([]scriptFrame{frameReadyAt(16)}, testCase.frames...)
				return append(frames, frameEndOfStream())
			})

			transport, err := NewTransport(conn)
			if err != nil {
				t.Fatalf("NewTransport: %v", err)
			}
			t.Cleanup(func() { _ = transport.Close() })
			stream := openClientStream(t, transport, bidiSpec())
			state, ok := stream.(*clientStream)
			if !ok {
				t.Fatalf("stream is %T, want *clientStream", stream)
			}

			eventually(t, 5*time.Second, "the sequence fault to end the stream", func() bool {
				state.mu.Lock()
				defer state.mu.Unlock()
				return state.terminal
			})
			if err := <-served; err != nil {
				t.Fatal(err)
			}
			state.mu.Lock()
			terminalErr := state.terminalErr
			pending := state.recv.queuedLocked()
			state.mu.Unlock()
			natstest.RequireCode(t, terminalErr, connect.CodeDataLoss)
			if pending != 0 {
				t.Errorf("pending = %d after a local abort, want the queue dropped", pending)
			}
			// The caller must see the loss on the same path it would read the
			// response from, not io.EOF and not a silent partial result.
			var res wrapperspb.StringValue
			natstest.RequireCode(t, stream.Receive(&res), connect.CodeDataLoss)
		})
	}
}

// TestServerRejectsSequenceGap pins protocol.md §8.1 on the server. The handler
// consumes the first request successfully, so the failure cannot be blamed on
// decoding: the second frame skips a sequence number and the call ends with
// DataLoss, which also reaches the peer in the end frame.
func TestServerRejectsSequenceGap(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	handlerErr := make(chan error, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				handlerErr <- err
				return err
			}
			err := stream.Receive(&req)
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
	call.open(nil, nil)
	call.expect(frameReady)
	payload := marshalString(t, &wrapperspb.StringValue{Value: "x"})
	publishSeq := func(seq int64) {
		headers := map[string][]string{}
		setHeader(headers, headerFrame, frameMsg.String())
		setHeaderInt(headers, headerSeq, seq)
		call.publish(call.reqInbox, "", headers, payload)
	}
	publishSeq(1)
	publishSeq(3)

	select {
	case err := <-handlerErr:
		natstest.RequireCode(t, err, connect.CodeDataLoss)
	case <-time.After(5 * time.Second):
		t.Fatal("handler was not released after the sequence gap")
	}

	// Credits may be interleaved; only the end frame carries the outcome.
	for {
		frame := call.next()
		if frame.kind != frameEnd {
			continue
		}
		endErr, _, decodeErr := decodeEndStream(frame.payload)
		if decodeErr != nil {
			t.Fatalf("decode end stream: %v", decodeErr)
		}
		natstest.RequireCode(t, endErr, connect.CodeDataLoss)
		return
	}
}
