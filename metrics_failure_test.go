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
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// findEnd waits for the end report of one side and procedure.
func (r *metricsRecorder) findEnd(t *testing.T, server bool, procedure string) metricsEnd {
	t.Helper()
	var found metricsEnd
	eventually(t, 5*time.Second, "the end report for one side", func() bool {
		_, ended, _ := r.snapshot()
		for _, end := range ended {
			if end.info.Server == server && end.info.Procedure == procedure {
				found = end
				return true
			}
		}
		return false
	})
	return found
}

// TestMetricsDroppedMessages checks that a queue overflow is attributed to the
// stream that overflowed, and that its DataLoss end is not also counted as a
// protocol error.
func TestMetricsDroppedMessages(t *testing.T) {
	t.Parallel()
	const floodProcedure = "/acme.ping.v1.PingService/Flood"
	const burst = 100
	release := make(chan struct{})
	recorder := newMetricsRecorder()
	server := connect.NewServer()
	server.Register(
		connect.Method{
			Spec: connect.Spec{Procedure: floodProcedure, StreamType: connect.StreamTypeBidi},
			Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				<-release
				for i := 0; i < burst; i++ {
					if err := stream.Send(&wrapperspb.Int32Value{Value: int32(i)}); err != nil {
						return err
					}
				}
				return nil
			},
		},
		connect.Method{
			Spec: bidiSpec(),
			Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				var req wrapperspb.Int32Value
				if err := stream.Receive(&req); err != nil {
					return err
				}
				return stream.Send(&wrapperspb.Int32Value{Value: req.Value})
			},
		},
	)
	transport, _ := startSplitService(t, server,
		WithWindow(0),
		WithStreamMaxBytes(64<<20),
		WithReadBuffer(1),
		WithMetrics(recorder.metrics()),
	)

	flood, err := transport.NewClientStream(context.Background(), connect.Spec{
		Procedure:  floodProcedure,
		StreamType: connect.StreamTypeBidi,
	})
	if err != nil {
		t.Fatalf("NewClientStream(flood): %v", err)
	}
	state, ok := flood.(*clientStream)
	if !ok {
		t.Fatalf("stream is %T, want *clientStream", flood)
	}
	if err := flood.Send(&wrapperspb.Int32Value{Value: 0}); err != nil {
		t.Fatalf("Send(open): %v", err)
	}
	// Hold the stream lock so the reader cannot drain the one-slot queue while
	// the handler floods it; the overflow is then deterministic.
	state.mu.Lock()
	var unlockOnce sync.Once
	unlock := func() { unlockOnce.Do(state.mu.Unlock) }
	t.Cleanup(unlock)
	close(release)
	eventually(t, 5*time.Second, "the flood to fill the queue", func() bool {
		select {
		case <-state.overflow:
			return true
		default:
			return false
		}
	})
	unlock()

	var res wrapperspb.Int32Value
	var recvErr error
	for i := 0; i <= burst; i++ {
		if recvErr = flood.Receive(&res); recvErr != nil {
			break
		}
	}
	if connect.CodeOf(recvErr) != connect.CodeDataLoss {
		t.Fatalf("Receive on the flooded stream = %v, want data_loss", recvErr)
	}

	overflowEnd := recorder.findEnd(t, false, floodProcedure)
	if overflowEnd.info.DroppedMessages == 0 {
		t.Errorf("flooded stream dropped no messages: %+v", overflowEnd.info)
	}
	if overflowEnd.info.ProtocolErrors != 0 {
		t.Errorf("flooded stream reported protocol errors: %+v", overflowEnd.info)
	}
	if connect.CodeOf(overflowEnd.err) != connect.CodeDataLoss {
		t.Errorf("flooded stream ended with %v, want data_loss", overflowEnd.err)
	}

	healthy, err := transport.NewClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("NewClientStream after overflow: %v", err)
	}
	if err := healthy.Send(&wrapperspb.Int32Value{Value: 7}); err != nil {
		t.Fatalf("healthy Send: %v", err)
	}
	if err := healthy.Receive(&res); err != nil {
		t.Fatalf("healthy Receive: %v", err)
	}
	if res.Value != 7 {
		t.Errorf("healthy response = %d, want 7", res.Value)
	}
	if err := healthy.Close(); err != nil {
		t.Fatalf("healthy Close: %v", err)
	}

	healthyEnd := recorder.findEnd(t, false, testBidiProcedure)
	if healthyEnd.info.DroppedMessages != 0 {
		t.Errorf("healthy stream reported drops: %+v", healthyEnd.info)
	}
}

// TestMetricsClientProtocolError checks that a rejected duplicate handshake is
// counted once, on the client that rejected it.
func TestMetricsClientProtocolError(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	recorder := newMetricsRecorder()
	transport, err := legacyNewTransport(conn, WithMetrics(recorder.metrics()))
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

	publishMatrixReady(t, conn, stream.respInbox)
	publishMatrixReady(t, conn, stream.respInbox)
	var msg wrapperspb.StringValue
	err = stream.Receive(&msg)
	natstest.RequireCode(t, err, connect.CodeInternal)

	end := recorder.findEnd(t, false, testBidiProcedure)
	if end.info.ProtocolErrors != 1 {
		t.Errorf("protocol errors = %d, want 1: %+v", end.info.ProtocolErrors, end.info)
	}
	if end.info.DroppedMessages != 0 {
		t.Errorf("protocol failure reported drops: %+v", end.info)
	}
}

// TestMetricsServerProtocolError checks the server side: a credit frame without
// the consumed header terminates the call and is counted as one protocol error.
func TestMetricsServerProtocolError(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	recorder := newMetricsRecorder()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			return stream.Receive(&req)
		},
	})
	service, err := legacyMount(conn, server, WithMetrics(recorder.metrics()))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testBidiProcedure, "bidi")
	call.open(nil, nil)
	call.expect(frameReady)
	headers := map[string][]string{}
	setHeader(headers, headerFrame, string(frameCredit))
	call.publish(call.reqInbox, "", headers, nil)

	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeInternal)
	end := recorder.findEnd(t, true, testBidiProcedure)
	if end.info.ProtocolErrors != 1 {
		t.Errorf("protocol errors = %d, want 1: %+v", end.info.ProtocolErrors, end.info)
	}
}

// TestMetricsBusinessErrorIsNotProtocol checks the classification boundary: a
// handler's own error is a call failure, not a protocol error or a drop.
func TestMetricsBusinessErrorIsNotProtocol(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			return connect.NewError(connect.CodeNotFound, "missing")
		},
	})
	transport := startService(t, server, WithMetrics(recorder.metrics()))

	var res wrapperspb.StringValue
	err := connect.NewClient(transport).CallUnary(
		context.Background(),
		testSpec(),
		&wrapperspb.StringValue{Value: "hi"},
		&res,
	)
	natstest.RequireCode(t, err, connect.CodeNotFound)
	for _, end := range recorder.waitForEnds(t, 2)[:2] {
		if end.info.ProtocolErrors != 0 {
			t.Errorf("%+v counted a handler error as a protocol error", end.info)
		}
		if end.info.DroppedMessages != 0 {
			t.Errorf("%+v reported drops for a handler error", end.info)
		}
	}
}

// TestMetricsReconnectFailure checks the classification of a call that ends
// while nats.go is still reconnecting. The NATS server stays down, so the
// keepalive timeout ends the call with Unavailable while the connection retries.
func TestMetricsReconnectFailure(t *testing.T) {
	t.Parallel()
	srv, _ := runNATSOnPort(t, -1)

	// The service does not reconnect: it owns the streams that died with the
	// server, and its own end must not be classified as a reconnect failure.
	serviceConn, err := nats.Connect(
		srv.ClientURL(),
		nats.NoReconnect(),
		nats.Timeout(2*time.Second),
	)
	if err != nil {
		t.Fatalf("connect service connection: %v", err)
	}
	t.Cleanup(serviceConn.Close)
	recorder := newMetricsRecorder()
	server := connect.NewServer()
	server.Register(cumSumMethod())
	service, err := legacyMount(serviceConn, server, WithKeepalive(50*time.Millisecond, time.Second))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	clientConn, err := nats.Connect(
		srv.ClientURL(),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(20*time.Millisecond),
		nats.Timeout(2*time.Second),
	)
	if err != nil {
		t.Fatalf("connect client connection: %v", err)
	}
	t.Cleanup(clientConn.Close)
	transport, err := legacyNewTransport(
		clientConn,
		WithKeepalive(50*time.Millisecond, time.Second),
		WithMetrics(recorder.metrics()),
	)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	stream, err := connect.NewClient(transport).CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	if err := stream.SendHeaders(); err != nil {
		t.Fatalf("SendHeaders: %v", err)
	}
	state, ok := stream.(*clientStream)
	if !ok {
		t.Fatalf("client stream type = %T, want *clientStream", stream)
	}
	eventually(t, 5*time.Second, "the call to be ready", func() bool {
		state.mu.Lock()
		defer state.mu.Unlock()
		return state.ready
	})

	srv.Shutdown()
	srv.WaitForShutdown()

	var msg wrapperspb.Int32Value
	err = stream.Receive(&msg)
	natstest.RequireCode(t, err, connect.CodeUnavailable)
	end := recorder.findEnd(t, false, testBidiProcedure)
	if connect.CodeOf(end.err) != connect.CodeUnavailable {
		t.Fatalf("client end error = %v, want unavailable", end.err)
	}
	if !end.info.ReconnectFailure {
		t.Errorf("reconnect failure = false, want true: %+v", end.info)
	}
}

// TestMetricsSubscriptionCount checks the subscription footprint reported by
// each side and by the count methods.
func TestMetricsSubscriptionCount(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	recorder := newMetricsRecorder()
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := legacyMount(conn, server, WithMetrics(recorder.metrics()))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })
	transport, err := legacyNewTransport(conn, WithMetrics(recorder.metrics()))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	// One service subscription, the request-inbox pool, and the cancellation
	// subscription on the server, and one response pool on the client.
	if got := service.SubscriptionCount(); got != 3 {
		t.Errorf("service subscription count = %d, want 3", got)
	}
	if got := transport.SubscriptionCount(); got != 1 {
		t.Errorf("transport subscription count = %d, want 1", got)
	}

	var res wrapperspb.StringValue
	if err := connect.NewClient(transport).CallUnary(
		context.Background(),
		testSpec(),
		&wrapperspb.StringValue{Value: "hi"},
		&res,
	); err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	started, _, _ := recorder.snapshot()
	for _, info := range started {
		want := 1
		if info.Server {
			want = 3
		}
		if info.Subscriptions != want {
			t.Errorf("%+v subscriptions = %d, want %d", info, info.Subscriptions, want)
		}
	}
	for _, end := range recorder.waitForEnds(t, 2)[:2] {
		want := 1
		if end.info.Server {
			want = 3
		}
		if end.info.Subscriptions != want {
			t.Errorf("%+v subscriptions = %d, want %d", end.info, end.info.Subscriptions, want)
		}
	}

	if err := transport.Close(); err != nil {
		t.Fatalf("transport Close: %v", err)
	}
	if got := transport.SubscriptionCount(); got != 0 {
		t.Errorf("transport subscription count after Close = %d, want 0", got)
	}
	if err := service.Shutdown(context.Background()); err != nil {
		t.Fatalf("service Shutdown: %v", err)
	}
	if got := service.SubscriptionCount(); got != 0 {
		t.Errorf("service subscription count after Shutdown = %d, want 0", got)
	}
}
