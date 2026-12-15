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
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// The tables in protocol.md §12 are the normative description of which frames
// each state accepts. These tests pin the implementation to those tables so a
// behavioral change cannot silently diverge from the document.

// publishMatrixFrame publishes one hand-built frame to a test subject.
func publishMatrixFrame(t *testing.T, conn *nats.Conn, subject string, kind frameKind, mutate func(map[string][]string), payload []byte) {
	t.Helper()
	headers := map[string][]string{}
	setHeader(headers, headerFrame, kind.String())
	if mutate != nil {
		mutate(headers)
	}
	if err := conn.PublishMsg(&nats.Msg{
		Subject: subject,
		Header:  nats.Header(headers),
		Data:    payload,
	}); err != nil {
		t.Fatalf("publish %s frame: %v", kind, err)
	}
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush %s frame: %v", kind, err)
	}
}

// publishMatrixReady publishes a valid ready frame with the given window.
func publishMatrixReady(t *testing.T, conn *nats.Conn, subject string) {
	t.Helper()
	publishMatrixFrame(t, conn, subject, frameReady, func(headers map[string][]string) {
		setHeaderInt(headers, headerProtocolVersion, protocolVersion)
		setHeader(headers, headerCodec, connect.CodecNameProto)
		setHeader(headers, headerContentEncoding, encodingIdentity)
		setHeaderInt(headers, headerWindow, 16)
		// Frame form: ready carries the server-owned request inbox.
		setHeader(headers, headerRequestSubject, nats.NewInbox()+".srv.req")
	}, nil)
}

// newMatrixClientStream builds an unopened client stream over a fresh NATS
// server. Nothing subscribes to the procedure subject, so the client never
// publishes open and the test controls every inbound frame.
func newMatrixClientStream(t *testing.T) (*clientStream, *nats.Conn) {
	t.Helper()
	return newMatrixClientStreamWith(t)
}

// newMatrixClientStreamWith is newMatrixClientStream with transport options, so
// a test can lower the frame or metadata budgets.
func newMatrixClientStreamWith(t *testing.T, opts ...Option) (*clientStream, *nats.Conn) {
	t.Helper()
	conn, _ := natstest.RunServer(t)
	transport, err := NewTransport(conn, opts...)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	raw, err := transport.NewClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	stream, ok := raw.(*clientStream)
	if !ok {
		t.Fatalf("stream type = %T, want *clientStream", raw)
	}
	t.Cleanup(func() { _ = stream.Close() })
	return stream, conn
}

// TestClientRejectsFramesBeforeReady covers the client half of the frame ×
// state matrix: frames that may not arrive before the handshake completes end
// the stream with Internal, and duplicate handshakes do too.
func TestClientRejectsFramesBeforeReady(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		inject  func(conn *nats.Conn, inbox string)
		message string
	}{
		{
			name: "msg before ready",
			inject: func(conn *nats.Conn, inbox string) {
				publishMatrixFrame(t, conn, inbox, frameMsg, func(headers map[string][]string) {
					setHeaderInt(headers, headerSeq, 1)
				}, marshalString(t, &wrapperspb.StringValue{Value: "early"}))
			},
			message: "msg before ready",
		},
		{
			name: "headers before ready",
			inject: func(conn *nats.Conn, inbox string) {
				publishMatrixFrame(t, conn, inbox, frameHeaders, nil, nil)
			},
			message: "headers before ready",
		},
		{
			name: "duplicate ready",
			inject: func(conn *nats.Conn, inbox string) {
				publishMatrixReady(t, conn, inbox)
				publishMatrixReady(t, conn, inbox)
			},
			message: "duplicate ready",
		},
		{
			name: "credit without consumed",
			inject: func(conn *nats.Conn, inbox string) {
				publishMatrixReady(t, conn, inbox)
				publishMatrixFrame(t, conn, inbox, frameCredit, nil, nil)
			},
			message: headerConsumed,
		},
		{
			name: "malformed end payload",
			inject: func(conn *nats.Conn, inbox string) {
				publishMatrixReady(t, conn, inbox)
				publishMatrixFrame(t, conn, inbox, frameEnd, nil, []byte("{"))
			},
			message: "malformed end stream",
		},
		{
			// The frame form moved the request inbox into ready: without it the
			// client has nowhere to publish credit, cancel, or close-send.
			name: "ready without request subject",
			inject: func(conn *nats.Conn, inbox string) {
				publishMatrixFrame(t, conn, inbox, frameReady, func(headers map[string][]string) {
					setHeaderInt(headers, headerProtocolVersion, protocolVersion)
					setHeader(headers, headerCodec, connect.CodecNameProto)
					setHeader(headers, headerContentEncoding, encodingIdentity)
					setHeaderInt(headers, headerWindow, 16)
				}, nil)
			},
			message: headerRequestSubject,
		},
		{
			name: "ready with wildcard request subject",
			inject: func(conn *nats.Conn, inbox string) {
				publishMatrixFrame(t, conn, inbox, frameReady, func(headers map[string][]string) {
					setHeaderInt(headers, headerProtocolVersion, protocolVersion)
					setHeader(headers, headerCodec, connect.CodecNameProto)
					setHeader(headers, headerContentEncoding, encodingIdentity)
					setHeaderInt(headers, headerWindow, 16)
					setHeader(headers, headerRequestSubject, testInboxPrefix+".*.req")
				}, nil)
			},
			message: "wildcards",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			stream, conn := newMatrixClientStream(t)
			testCase.inject(conn, stream.respInbox)

			var msg wrapperspb.StringValue
			err := stream.Receive(&msg)
			natstest.RequireCode(t, err, connect.CodeInternal)
			if !strings.Contains(err.Error(), testCase.message) {
				t.Errorf("error = %v, want message containing %q", err, testCase.message)
			}
		})
	}
}

// TestClientAcceptsEarlyEnd pins the documented exception: end may arrive
// before ready and terminates the RPC without waiting for the handshake.
func TestClientAcceptsEarlyEnd(t *testing.T) {
	t.Parallel()
	stream, conn := newMatrixClientStream(t)
	publishMatrixFrame(t, conn, stream.respInbox, frameEnd, nil, nil)

	var msg wrapperspb.StringValue
	if err := stream.Receive(&msg); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive = %v, want io.EOF", err)
	}
}

// TestClientToleratesControlFramesBeforeReady records the current leniency:
// credit and ping before ready are merged and ignored instead of failing the
// stream. Senders still MUST NOT publish them before ready (protocol.md §4.1).
func TestClientToleratesControlFramesBeforeReady(t *testing.T) {
	t.Parallel()
	stream, conn := newMatrixClientStream(t)
	publishMatrixFrame(t, conn, stream.respInbox, frameCredit, func(headers map[string][]string) {
		setHeaderInt(headers, headerConsumed, 0)
	}, nil)
	publishMatrixFrame(t, conn, stream.respInbox, framePing, nil, nil)
	publishMatrixReady(t, conn, stream.respInbox)
	publishMatrixFrame(t, conn, stream.respInbox, frameEnd, nil, nil)

	var msg wrapperspb.StringValue
	if err := stream.Receive(&msg); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive = %v, want io.EOF", err)
	}
}

// TestClientLateFrameAfterEndInvisible pins D4: once end arrives the reader
// unsubscribes, so a later msg is dropped by NATS instead of being queued or
// counted. Receive still reports the clean end.
func TestClientLateFrameAfterEndInvisible(t *testing.T) {
	t.Parallel()
	stream, conn := newMatrixClientStream(t)
	publishMatrixReady(t, conn, stream.respInbox)
	publishMatrixFrame(t, conn, stream.respInbox, frameEnd, nil, nil)
	publishMatrixFrame(t, conn, stream.respInbox, frameMsg, func(headers map[string][]string) {
		setHeaderInt(headers, headerSeq, 1)
	}, marshalString(t, &wrapperspb.StringValue{Value: "late"}))

	var msg wrapperspb.StringValue
	if err := stream.Receive(&msg); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive = %v, want io.EOF", err)
	}
	if err := stream.Receive(&msg); !errors.Is(err, io.EOF) {
		t.Fatalf("second Receive = %v, want sticky io.EOF", err)
	}
}

// newMatrixServer mounts a server with a single bidi method and returns a raw
// call for it. The raw call bypasses the client transport so a test can send
// frames the transport would never produce.
func newMatrixServer(t *testing.T, handler func(context.Context, connect.Spec, connect.ServerStream) error) *rawCall {
	t.Helper()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec:    bidiSpec(),
		Handler: handler,
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })
	return newRawCall(t, conn, testBidiProcedure, "bidi")
}

// drainServerStream reads until the stream fails, then reports that error.
func drainServerStream(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
	for {
		var msg wrapperspb.StringValue
		if err := stream.Receive(&msg); err != nil {
			return err
		}
	}
}

// blockOnContext keeps the handler alive until the stream is terminated, so a
// frame the reader rejects cannot race the handler's own end frame.
func blockOnContext(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
	<-ctx.Done()
	return ctx.Err()
}

// TestServerRejectsUnexpectedRequestFrames covers the server half of the frame
// × state matrix: frames that only belong on the response inbox are protocol
// errors.
func TestServerRejectsUnexpectedRequestFrames(t *testing.T) {
	t.Parallel()
	cases := []frameKind{frameReady, frameHeaders, frameEnd}
	for _, kind := range cases {
		t.Run(kind.String(), func(t *testing.T) {
			t.Parallel()
			call := newMatrixServer(t, drainServerStream)
			call.open(nil, nil)
			call.expect(frameReady)
			call.publish(call.reqInbox, "", map[string][]string{headerFrame: {kind.String()}}, nil)

			endErr, _ := call.expectEnd()
			natstest.RequireCode(t, endErr, connect.CodeInternal)
			if !strings.Contains(endErr.Message(), "unexpected") {
				t.Errorf("message = %q, want unexpected frame", endErr.Message())
			}
		})
	}
}

// TestServerCreditWithoutConsumed covers the server half of the credit rule:
// credit without Connect-Consumed is a protocol error, exactly as on the
// client.
func TestServerCreditWithoutConsumed(t *testing.T) {
	t.Parallel()
	call := newMatrixServer(t, drainServerStream)
	call.open(nil, nil)
	call.expect(frameReady)
	call.publish(call.reqInbox, "", map[string][]string{headerFrame: {frameCredit.String()}}, nil)

	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeInternal)
	if !strings.Contains(endErr.Message(), headerConsumed) {
		t.Errorf("message = %q, want %s", endErr.Message(), headerConsumed)
	}
}

// TestServerRejectsCreditBeyondSent covers the other half of the credit bound:
// the server has published no msg frame yet (ready is not a message), so a
// client that acknowledges one is violating flow control.
func TestServerRejectsCreditBeyondSent(t *testing.T) {
	t.Parallel()
	call := newMatrixServer(t, drainServerStream)
	call.open(nil, nil)
	call.expect(frameReady)

	headers := map[string][]string{headerFrame: {frameCredit.String()}}
	setHeaderInt(headers, headerConsumed, 1)
	call.publish(call.reqInbox, "", headers, nil)

	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeDataLoss)
}

// TestServerMessageAfterCloseSend covers the multi-request direction rule: a
// msg after close-send is Internal (a single-request RPC reports Unimplemented
// instead, which TestServerUnaryMultipleMessages covers).
func TestServerMessageAfterCloseSend(t *testing.T) {
	t.Parallel()
	call := newMatrixServer(t, func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
		var msg wrapperspb.StringValue
		if err := stream.Receive(&msg); err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		<-ctx.Done()
		return ctx.Err()
	})
	call.open(nil, nil)
	call.expect(frameReady)
	call.closeSend()
	call.send(&wrapperspb.StringValue{Value: "too late"})

	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeInternal)
	if !strings.Contains(endErr.Message(), "after the request direction ended") {
		t.Errorf("message = %q, want a late-message error", endErr.Message())
	}
}

// TestServerDuplicateCloseSendIsIdempotent checks that the second close-send
// changes nothing: the handler still sees one EOF and the RPC ends normally.
func TestServerDuplicateCloseSendIsIdempotent(t *testing.T) {
	t.Parallel()
	eofSeen := make(chan struct{})
	release := make(chan struct{})
	call := newMatrixServer(t, func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
		for {
			var msg wrapperspb.StringValue
			err := stream.Receive(&msg)
			if errors.Is(err, io.EOF) {
				close(eofSeen)
				<-release
				return nil
			}
			if err != nil {
				return err
			}
		}
	})
	call.open(nil, nil)
	call.expect(frameReady)
	call.closeSend()
	select {
	case <-eofSeen:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not observe the end of the request direction")
	}
	// The reader is still running while the handler waits on release, so the
	// duplicate is processed with rxEOF already set.
	call.closeSend()
	time.Sleep(50 * time.Millisecond)
	close(release)

	if endErr, _ := call.expectEnd(); endErr != nil {
		t.Fatalf("end error = %v, want a clean end", endErr)
	}
	call.expectSilence()
}

// TestServerFramesAfterCancelInvisible pins D4 on the server side: cancel
// stops the reader and no end frame follows, so a later msg is invisible.
func TestServerFramesAfterCancelInvisible(t *testing.T) {
	t.Parallel()
	call := newMatrixServer(t, blockOnContext)
	call.open(nil, nil)
	call.expect(frameReady)
	call.cancel()
	call.send(&wrapperspb.StringValue{Value: "after cancel"})
	call.expectSilence()
}
