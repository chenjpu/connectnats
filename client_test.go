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
	"connectrpc.com/connect/v2/connectproto"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// startService mounts server on a fresh NATS server and returns a Transport
// connected to the same server.
func startService(t *testing.T, server *connect.Server, options ...Option) *Transport {
	t.Helper()
	return startServiceWith(t, server, options...)
}

func startServiceWith(t *testing.T, server *connect.Server, options ...Option) *Transport {
	t.Helper()
	conn, _ := natstest.RunServer(t)
	service, err := Mount(conn, server, options...)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	transport, err := NewTransport(conn, options...)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	return transport
}

// testSpec returns the unary Spec the echo fixtures are registered under.
func testSpec() connect.Spec {
	return connect.Spec{Procedure: testPingProcedure, StreamType: connect.StreamTypeUnary}
}

func TestNewTransportValidatesArguments(t *testing.T) {
	t.Parallel()
	if _, err := NewTransport(nil); err == nil {
		t.Error("NewTransport(nil) succeeded, want an error")
	}
	conn, _ := natstest.RunServer(t)
	if _, err := NewTransport(conn, WithWindow(-1)); err == nil {
		t.Error("NewTransport with a negative window succeeded, want an error")
	}
}

func TestClientUnaryRoundTrip(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			info, _ := connect.CallInfoForServerContext(ctx)
			info.ResponseHeader().Set("x-response", "header")
			info.ResponseHeader().Set("x-echo", info.RequestHeader().Get("x-request"))
			info.ResponseTrailer().Set("x-trailer", "done")
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
		},
	})
	transport := startService(t, server, WithCompressors())
	client := connect.NewClient(transport)

	ctx, info := connect.NewClientContext(context.Background())
	info.RequestHeader().Set("x-request", "hello")
	var res wrapperspb.StringValue
	if err := client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "hello"}, &res); err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	if res.Value != "pong:hello" {
		t.Errorf("response = %q, want pong:hello", res.Value)
	}
	if got := info.ResponseHeader().Get("x-response"); got != "header" {
		t.Errorf("response header = %q, want header", got)
	}
	if got := info.ResponseHeader().Get("x-echo"); got != "hello" {
		t.Errorf("echoed request header = %q, want hello", got)
	}
	if got := info.ResponseTrailer().Get("x-trailer"); got != "done" {
		t.Errorf("response trailer = %q, want done", got)
	}
	if info.Protocol != ProtocolName {
		t.Errorf("protocol = %q, want %q", info.Protocol, ProtocolName)
	}
	if info.Codec != connect.CodecNameProto {
		t.Errorf("codec = %q, want %q", info.Codec, connect.CodecNameProto)
	}
	if info.RequestEncoding != encodingIdentity || info.ResponseEncoding != encodingIdentity {
		t.Errorf("encodings = %q/%q, want identity/identity", info.RequestEncoding, info.ResponseEncoding)
	}
	if info.SendStats.Size == 0 || info.ReceiveStats.Size == 0 {
		t.Errorf("stats = %+v/%+v, want non-zero sizes", info.SendStats, info.ReceiveStats)
	}
	clientInfo, ok := ClientInfoForContext(ctx)
	if !ok {
		t.Fatal("ClientInfoForContext: not found")
	}
	if clientInfo.StreamID == "" || clientInfo.RequestSubject == "" || clientInfo.ResponseSubject == "" {
		t.Errorf("client info = %+v, want subjects and stream id", clientInfo)
	}
	if clientInfo.RequestSubject == clientInfo.ResponseSubject {
		t.Error("request and response subjects are identical")
	}
}

func TestClientUnaryErrorWithDetails(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			detail, detailErr := connectproto.NewErrorDetail(&wrapperspb.StringValue{Value: "widget-42"})
			if detailErr != nil {
				return detailErr
			}
			return connect.NewError(connect.CodeNotFound, "missing widget").WithDetail(detail)
		},
	})
	client := connect.NewClient(startService(t, server))

	var res wrapperspb.StringValue
	err := client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "x"}, &res)
	connectErr, ok := errors.AsType[*connect.Error](err)
	if !ok {
		t.Fatalf("error = %v, want *connect.Error", err)
	}
	if got := connectErr.Code(); got != connect.CodeNotFound {
		t.Errorf("code = %v, want not_found", got)
	}
	if got := connectErr.Message(); got != "missing widget" {
		t.Errorf("message = %q, want missing widget", got)
	}
	details := connectErr.Details()
	if len(details) != 1 {
		t.Fatalf("details = %d, want 1", len(details))
	}
	detail, valueErr := connectproto.UnmarshalErrorDetail(details[0])
	if valueErr != nil {
		t.Fatalf("detail value: %v", valueErr)
	}
	if message, ok := detail.(*wrapperspb.StringValue); !ok || message.Value != "widget-42" {
		t.Errorf("detail = %v, want widget-42", detail)
	}
}

func TestClientUnaryDeadline(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			<-ctx.Done()
			return ctx.Err()
		},
	})
	client := connect.NewClient(startService(t, server))

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	var res wrapperspb.StringValue
	err := client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "x"}, &res)
	natstest.RequireCode(t, err, connect.CodeDeadlineExceeded)
}

func TestClientUnaryCancel(t *testing.T) {
	t.Parallel()
	canceled := make(chan struct{}, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			<-ctx.Done()
			select {
			case canceled <- struct{}{}:
			default:
			}
			return ctx.Err()
		},
	})
	client := connect.NewClient(startService(t, server))

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	var res wrapperspb.StringValue
	err := client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "x"}, &res)
	natstest.RequireCode(t, err, connect.CodeCanceled)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("error = %v, want it to match context.Canceled", err)
	}
	// The cancel frame must reach the server: the handler's context has to end
	// without waiting for a keepalive timeout.
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("server handler did not observe cancellation")
	}
}

// TestClientConnectionClosedDuringCall covers the path that a ChanSubscribe
// channel cannot report on its own: a stream that outlives its connection.
func TestClientConnectionClosedDuringCall(t *testing.T) {
	t.Parallel()
	started := make(chan struct{}, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			select {
			case started <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return ctx.Err()
		},
	})
	conn, _ := natstest.RunServer(t)
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() {
		// Shutdown aborts the still-running handler, so the cleanup cannot
		// depend on the closed connection.
		if err := service.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	client := connect.NewClient(transport)

	done := make(chan error, 1)
	go func() {
		var res wrapperspb.StringValue
		done <- client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "x"}, &res)
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not start")
	}
	conn.Close()
	select {
	case err := <-done:
		natstest.RequireCode(t, err, connect.CodeUnavailable)
	case <-time.After(5 * time.Second):
		t.Fatal("call did not return after the connection closed")
	}
}

func TestClientUnaryNoResponders(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	client := connect.NewClient(transport)

	var res wrapperspb.StringValue
	err = client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "x"}, &res)
	natstest.RequireCode(t, err, connect.CodeUnavailable)
}

func TestClientUnaryCompressed(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	options := []Option{WithSendCompression("gzip"), WithCompressMinBytes(1)}
	client := connect.NewClient(startService(t, server, options...))

	ctx, info := connect.NewClientContext(context.Background())
	var res wrapperspb.StringValue
	if err := client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "hello"}, &res); err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	if res.Value != "pong:hello" {
		t.Errorf("response = %q, want pong:hello", res.Value)
	}
	if info.RequestEncoding != "gzip" || info.ResponseEncoding != "gzip" {
		t.Errorf("encodings = %q/%q, want gzip/gzip", info.RequestEncoding, info.ResponseEncoding)
	}
	if info.SendStats.CompressedSize == 0 || info.ReceiveStats.CompressedSize == 0 {
		t.Errorf("stats = %+v/%+v, want compressed sizes", info.SendStats, info.ReceiveStats)
	}
}

func TestClientEarlyTermination(t *testing.T) {
	t.Parallel()
	started := make(chan struct{}, 1)
	server := connect.NewServer()
	server.Register(
		echoMethod(testPingProcedure, "pong:"),
		connect.Method{
			Spec: connect.Spec{
				Procedure:  "/acme.ping.v1.PingService/Block",
				StreamType: connect.StreamTypeUnary,
			},
			Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				select {
				case started <- struct{}{}:
				default:
				}
				<-ctx.Done()
				return ctx.Err()
			},
		},
	)
	transport := startService(t, server, WithMaxConcurrentCalls(1))
	client := connect.NewClient(transport)

	blockCtx, blockCancel := context.WithCancel(context.Background())
	defer blockCancel()
	blockDone := make(chan error, 1)
	go func() {
		var res wrapperspb.StringValue
		blockDone <- client.CallUnary(
			blockCtx,
			connect.Spec{Procedure: "/acme.ping.v1.PingService/Block", StreamType: connect.StreamTypeUnary},
			&wrapperspb.StringValue{Value: "x"},
			&res,
		)
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("blocking handler did not start")
	}

	// The only concurrency slot is taken, so this call must be rejected before
	// ready: the end frame is the first and only response frame.
	var res wrapperspb.StringValue
	err := client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "hello"}, &res)
	natstest.RequireCode(t, err, connect.CodeResourceExhausted)

	blockCancel()
	select {
	case err := <-blockDone:
		if connect.CodeOf(err) != connect.CodeCanceled {
			t.Errorf("blocked call = %v, want canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("blocked call did not return")
	}
}

func TestClientStreamRequestMessages(t *testing.T) {
	t.Parallel()
	spec := connect.Spec{
		Procedure:  "/acme.ping.v1.PingService/Collect",
		StreamType: connect.StreamTypeClient,
	}
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: spec,
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var collected []string
			for {
				var req wrapperspb.StringValue
				err := stream.Receive(&req)
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					return err
				}
				collected = append(collected, req.Value)
			}
			return stream.Send(&wrapperspb.StringValue{Value: strings.Join(collected, ",")})
		},
	})
	transport := startService(t, server)

	stream, err := transport.NewClientStream(context.Background(), spec)
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	// Closing the send side before ready queues close-send; the server cannot
	// see the end of the request direction until the queued frame is flushed.
	if err := stream.Send(&wrapperspb.StringValue{Value: "a"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	var res wrapperspb.StringValue
	if err := stream.Receive(&res); err != nil {
		t.Fatalf("Receive: %v", err)
	}
	if res.Value != "a" {
		t.Errorf("response = %q, want a", res.Value)
	}
	if err := stream.Receive(&wrapperspb.StringValue{}); !errors.Is(err, io.EOF) {
		t.Errorf("second Receive = %v, want io.EOF", err)
	}
}

func TestClientReadMaxBytes(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: strings.Repeat("x", 64)})
		},
	})
	client := connect.NewClient(startService(t, server, WithReadMaxBytes(8)))

	var res wrapperspb.StringValue
	err := client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "a"}, &res)
	natstest.RequireCode(t, err, connect.CodeResourceExhausted)
}

func TestClientNewClientStreamConnectionClosed(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	conn.Close()
	if _, err := transport.NewClientStream(context.Background(), testSpec()); err == nil {
		t.Fatal("NewClientStream on a closed connection succeeded, want an error")
	} else {
		natstest.RequireCode(t, err, connect.CodeUnavailable)
	}
}

// TestClientCloseSendRetriesAfterPublishFailure pins that the send direction is
// only marked closed once the frame reached the wire. Reporting success for a
// close-send that never left would strand the server waiting for the end of a
// request stream that cannot follow; a failed publish must stay retryable.
func TestClientCloseSendRetriesAfterPublishFailure(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	conn.Close()
	// The stream is ready and opened, so CloseSend publishes directly instead
	// of queueing in the outbox. A closed connection makes every publish fail.
	stream := &clientStream{
		conn:     conn,
		ready:    true,
		opened:   true,
		reqInbox: defaultInboxPrefix + ".pool.stream.req",
	}
	for attempt := 1; attempt <= 2; attempt++ {
		err := stream.CloseSend()
		if err == nil {
			t.Fatalf("CloseSend attempt %d on a closed connection = nil, want an error", attempt)
		}
		natstest.RequireCode(t, err, connect.CodeUnavailable)
	}
	if stream.sendClosed {
		t.Fatal("sendClosed is set although no close-send frame was published")
	}
}

func TestClientStreamCancelDuringOpening(t *testing.T) {
	t.Parallel()
	started := make(chan struct{}, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			select {
			case started <- struct{}{}:
			default:
			}
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			<-ctx.Done()
			return ctx.Err()
		},
	})
	transport := startService(t, server)

	ctx, cancel := context.WithCancel(context.Background())
	stream, err := transport.NewClientStream(ctx, testSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	defer func() { _ = stream.Close() }()
	// Open the stream without a message, then cancel while ready is in flight.
	if err := stream.SendHeaders(); err != nil {
		t.Fatalf("SendHeaders: %v", err)
	}
	cancel()
	if err := stream.Receive(&wrapperspb.StringValue{}); connect.CodeOf(err) != connect.CodeCanceled {
		t.Errorf("Receive = %v, want canceled", err)
	}
}

// TestClientRejectsReadyOutsideInboxPrefix is E-1: a server that names a
// request inbox outside the client's own inbox namespace is aborting the call,
// not receiving a single frame. Before the check, a forged ready could redirect
// user messages into any subject that merely ended in .req.
func TestClientRejectsReadyOutsideInboxPrefix(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	subject, err := subjectForProcedure(testSubjectPrefix, testBidiProcedure)
	if err != nil {
		t.Fatalf("subjectForProcedure: %v", err)
	}
	opens := make(chan *nats.Msg, 1)
	openSub, err := conn.ChanSubscribe(subject, opens)
	if err != nil {
		t.Fatalf("subscribe open subject: %v", err)
	}
	t.Cleanup(func() { _ = openSub.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush open subscription: %v", err)
	}

	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		var open *nats.Msg
		select {
		case open = <-opens:
		case <-done:
			return
		}
		headers := readyFrameHeaders(16)
		setHeader(headers, headerRequestSubject, "$SYS.connectnats.forged.req")
		_ = conn.PublishMsg(&nats.Msg{Subject: open.Reply, Header: nats.Header(headers)})
	}()

	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	stream, err := connect.NewClient(transport).CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })

	var msg wrapperspb.StringValue
	err = stream.Receive(&msg)
	natstest.RequireCode(t, err, connect.CodeInternal)
	if sendErr := stream.Send(&wrapperspb.StringValue{Value: "late"}); connect.CodeOf(sendErr) != connect.CodeInternal {
		t.Fatalf("Send after a forged ready = %v, want Internal", sendErr)
	}
}
