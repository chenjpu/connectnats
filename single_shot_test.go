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

// Tests for the single-shot invariants of the termination path: a StreamEnded
// callback may close its own stream, a unary call publishes exactly one
// response even when Shutdown aborts it mid-Send, and a failed encode or
// publish does not consume the next sequence number.

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestStreamEndedCallbackMayClose checks the documented contract that a
// StreamEnded callback may call Close on the reporting stream. The callback
// runs after the release completed, so Close must not re-enter the single-shot
// release path.
func TestStreamEndedCallbackMayClose(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	closed := make(chan error, 1)
	var ended atomic.Int32
	var stream *clientStream
	serverSide := connect.NewServer()
	serverSide.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	})
	transport := startService(t, serverSide, WithMetrics(Metrics{
		StreamEnded: func(info StreamMetrics, _ *connect.Error) {
			if info.Server {
				return
			}
			ended.Add(1)
			select {
			case closed <- stream.Close():
			default:
			}
		},
	}))
	raw, err := connect.NewClient(transport).CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	cs, ok := raw.(*clientStream)
	if !ok {
		t.Fatalf("client stream type = %T, want *clientStream", raw)
	}
	stream = cs
	if err := cs.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	close(release)
	// Receive runs in its own goroutine because the deadlock this test guards
	// against blocks the reader goroutine, not the caller.
	drained := make(chan error, 1)
	go func() {
		for {
			var msg wrapperspb.Int32Value
			err := cs.Receive(&msg)
			if err == nil {
				continue
			}
			if !errors.Is(err, io.EOF) {
				drained <- err
				return
			}
			drained <- nil
			return
		}
	}()
	select {
	case err := <-drained:
		if err != nil {
			t.Fatalf("Receive: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Receive deadlocked while the StreamEnded callback closed the stream")
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close from the StreamEnded callback: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close from the StreamEnded callback deadlocked")
	}
	if got := ended.Load(); got != 1 {
		t.Fatalf("StreamEnded calls = %d, want 1", got)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

// TestUnaryStreamEndedCallbackMayClose is the single-message twin: the callback
// runs on the goroutine that finishes Receive, so the whole call must run with a
// timeout instead of deadlocking the test itself.
func TestUnaryStreamEndedCallbackMayClose(t *testing.T) {
	t.Parallel()
	closed := make(chan error, 1)
	receiveDone := make(chan error, 1)
	var ended atomic.Int32
	var call *unaryCall
	serverSide := connect.NewServer()
	serverSide.Register(echoMethod(testPingProcedure, "pong:"))
	transport := startService(t, serverSide, WithMetrics(Metrics{
		StreamEnded: func(info StreamMetrics, _ *connect.Error) {
			if info.Server {
				return
			}
			ended.Add(1)
			select {
			case closed <- call.Close():
			default:
			}
		},
	}))
	created, err := newUnaryCall(context.Background(), transport, testSpec())
	if err != nil {
		t.Fatalf("newUnaryCall: %v", err)
	}
	call = created
	if err := call.Send(&wrapperspb.StringValue{Value: "hi"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	var res wrapperspb.StringValue
	go func() {
		receiveDone <- call.Receive(&res)
	}()
	select {
	case err := <-receiveDone:
		if err != nil {
			t.Fatalf("Receive: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Receive deadlocked while the StreamEnded callback closed the call")
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close from the StreamEnded callback: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close from the StreamEnded callback deadlocked")
	}
	if got := ended.Load(); got != 1 {
		t.Fatalf("StreamEnded calls = %d, want 1", got)
	}
}

// TestUnaryAbortWhileSendingSkipsPublish pins the guard that keeps Shutdown from
// publishing a second status while Send's single publish is in flight. A zero
// call with a nil connection would panic if abortWith tried to publish.
func TestUnaryAbortWhileSendingSkipsPublish(t *testing.T) {
	t.Parallel()
	call := &serverUnaryCall{cancel: func() {}}
	call.mu.Lock()
	call.sending = true
	call.mu.Unlock()

	status := connect.NewError(connect.CodeUnavailable, "shutting down")
	call.abortWith(status)

	call.mu.Lock()
	pending, aborted, sent := call.abortPending, call.aborted, call.sent
	call.mu.Unlock()
	if aborted || sent {
		t.Fatalf("aborted/sent = %v/%v, want false/false while Send is in flight", aborted, sent)
	}
	if pending == nil || pending.Code() != connect.CodeUnavailable {
		t.Fatalf("abortPending = %v, want the deferred Unavailable status", pending)
	}
}

// TestUnarySendAbortRaceExactlyOneResponse starts Shutdown while the handler's
// Send is publishing and asserts the response inbox sees exactly one message per
// round, whether Send or the abort wins.
func TestUnarySendAbortRaceExactlyOneResponse(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	payload := bytes.Repeat([]byte("x"), 256<<10)
	for round := 0; round < 40; round++ {
		aboutToSend := make(chan struct{})
		serverSide := connect.NewServer()
		serverSide.Register(connect.Method{
			Spec: testSpec(),
			Handler: func(_ context.Context, _ connect.Spec, ss connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := ss.Receive(&req); err != nil {
					return err
				}
				close(aboutToSend)
				return ss.Send(&wrapperspb.BytesValue{Value: payload})
			},
		})
		service, err := Mount(conn, serverSide)
		if err != nil {
			t.Fatalf("round %d: Mount: %v", round, err)
		}
		raw := newRawUnaryCall(t, conn, testPingProcedure)
		raw.sendString("hi", nil)
		select {
		case <-aboutToSend:
		case <-time.After(5 * time.Second):
			t.Fatalf("round %d: handler never reached Send", round)
		}
		if err := service.Shutdown(context.Background()); err != nil {
			t.Fatalf("round %d: Shutdown: %v", round, err)
		}
		responses := 0
		for {
			if _, err := raw.sub.NextMsg(100 * time.Millisecond); err != nil {
				if errors.Is(err, nats.ErrTimeout) {
					break
				}
				t.Fatalf("round %d: next response: %v", round, err)
			}
			responses++
		}
		if responses != 1 {
			t.Fatalf("round %d: %d responses, want exactly 1", round, responses)
		}
	}
}

// TestServerSendSeqNotConsumedOnHeaderEncodeFailure makes the first Send fail in
// encodeMetadata and checks that the retry still carries the sequence number the
// client expects, instead of leaving a gap the peer reports as DataLoss.
func TestServerSendSeqNotConsumedOnHeaderEncodeFailure(t *testing.T) {
	t.Parallel()
	serverSide := connect.NewServer()
	serverSide.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, ss connect.ServerStream) error {
			info, ok := connect.CallInfoForServerContext(ctx)
			if !ok {
				return errors.New("no call info")
			}
			info.ResponseHeader().Set("x-test", "bad\rvalue")
			if err := ss.Send(&wrapperspb.Int32Value{Value: 1}); err == nil {
				return errors.New("Send with an invalid header value succeeded")
			}
			info.ResponseHeader().Set("x-test", "")
			return ss.Send(&wrapperspb.Int32Value{Value: 2})
		},
	})
	transport := startService(t, serverSide)
	stream, err := connect.NewClient(transport).CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	var msg wrapperspb.Int32Value
	if err := stream.Receive(&msg); err != nil {
		t.Fatalf("Receive after the failed Send: %v", err)
	}
	if msg.Value != 2 {
		t.Fatalf("value = %d, want 2", msg.Value)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
}

// TestUnarySendRetriesWithoutTrailersOnMaxPayload shrinks the maximum payload so
// the trailer-bearing response is rejected, then checks that the body still
// arrives and the oversized trailer is dropped.
func TestUnarySendRetriesWithoutTrailersOnMaxPayload(t *testing.T) {
	t.Parallel()
	const maxPayload = 1024
	conn, _ := natstest.RunServerWithOptions(t, func(options *server.Options) {
		options.MaxPayload = maxPayload
	})
	rpc := connect.NewServer()
	rpc.Register(connect.Method{
		Spec: connect.Spec{Procedure: testPingProcedure, StreamType: connect.StreamTypeUnary},
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			info, ok := connect.CallInfoForServerContext(ctx)
			if !ok {
				return connect.NewError(connect.CodeInternal, "missing CallInfo")
			}
			info.ResponseTrailer().Set("X-Fat", strings.Repeat("t", maxPayload))
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
		},
	})
	service, err := Mount(conn, rpc)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.sendString("hello", nil)
	message := call.expectSuccess()
	if got := unmarshalString(t, message.data); got != "pong:hello" {
		t.Fatalf("response = %q, want pong:hello", got)
	}
	if got := message.header[headerTrailerPrefix+"X-Fat"]; len(got) != 0 {
		t.Fatalf("oversized trailer survived: %v", got)
	}
}

// TestUnaryRejectRetriesOnMaxPayload shrinks the maximum payload so a validation
// rejection carrying both its code and message is refused by NATS, then checks
// that the code still arrives and only the message is dropped.
func TestUnaryRejectRetriesOnMaxPayload(t *testing.T) {
	t.Parallel()
	const maxPayload = 520
	conn, _ := natstest.RunServerWithOptions(t, func(options *server.Options) {
		options.MaxPayload = maxPayload
	})
	// A rejection echoes the procedure and the subject, so a long service name
	// puts the message-bearing status over the budget while the code-only retry
	// still fits.
	serviceName := strings.Repeat("s", 300) + ".Svc"
	procedure := "/" + serviceName + "/Ping"
	rpc := connect.NewServer()
	rpc.Register(connect.Method{
		Spec: connect.Spec{Procedure: procedure, StreamType: connect.StreamTypeUnary},
		Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			return nil
		},
	})
	service, err := Mount(conn, rpc)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawUnaryCall(t, conn, procedure)
	header := call.headers()
	// Same service, different method: the subject decides ownership, so this is a
	// validation rejection and not a bystander staying silent.
	setHeader(header, headerProcedure, "/"+serviceName+"/Pong")
	call.publish(call.subject, call.respInbox, header, marshalString(t, &wrapperspb.StringValue{Value: "x"}))

	remote := call.expectError()
	if remote.Code() != connect.CodeInvalidArgument {
		t.Fatalf("code = %v, want invalid_argument", remote.Code())
	}
	if message := remote.Message(); message != "" {
		t.Fatalf("oversized rejection kept its message: %q", message)
	}
}

// TestClientSendSeqNotConsumedOnPublishFailure shrinks the server's max payload
// so the client's first message fails inside PublishMsg, then checks that a
// smaller retry is accepted rather than reported as a sequence gap.
func TestClientSendSeqNotConsumedOnPublishFailure(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServerWithOptions(t, func(options *server.Options) {
		options.MaxPayload = 1024
	})
	if got := conn.MaxPayload(); got != 1024 {
		t.Fatalf("client max payload = %d, want 1024", got)
	}
	serverSide := connect.NewServer()
	serverSide.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, ss connect.ServerStream) error {
			for {
				var req wrapperspb.BytesValue
				err := ss.Receive(&req)
				if errors.Is(err, io.EOF) {
					return nil
				}
				if err != nil {
					return err
				}
				if err := ss.Send(&req); err != nil {
					return err
				}
			}
		},
	})
	if _, err := Mount(conn, serverSide); err != nil {
		t.Fatalf("Mount: %v", err)
	}
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	stream, err := connect.NewClient(transport).CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	// Publish the open frame first: the first message of a bidi call is normally
	// embedded in it, and only messages after that carry a stand-alone sequence
	// number. Opening without a message is what makes the failed Send below the
	// first sequenced frame.
	cs, ok := stream.(*clientStream)
	if !ok {
		t.Fatalf("client stream type = %T, want *clientStream", stream)
	}
	if err := cs.ensureOpen(); err != nil {
		t.Fatalf("ensureOpen: %v", err)
	}
	big := &wrapperspb.BytesValue{Value: bytes.Repeat([]byte("x"), 2048)}
	if err := stream.Send(big); err == nil {
		t.Fatal("Send over the server max payload succeeded")
	} else {
		t.Logf("oversized Send failed as intended: %v", err)
	}
	want := []byte("ok")
	if err := stream.Send(&wrapperspb.BytesValue{Value: want}); err != nil {
		t.Fatalf("Send after the failed publish: %v", err)
	}
	var msg wrapperspb.BytesValue
	if err := stream.Receive(&msg); err != nil {
		t.Fatalf("Receive after the failed publish: %v", err)
	}
	if !bytes.Equal(msg.Value, want) {
		t.Fatalf("value = %q, want %q", msg.Value, want)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
}
