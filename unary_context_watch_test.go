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
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// holdUnaryCallServer receives one request and waits for its context to end
// without sending a response, so the client's cleanup must not depend on
// Receive.
func holdUnaryCallServer(started chan<- struct{}, finished chan<- error) *connect.Server {
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			if started != nil {
				select {
				case started <- struct{}{}:
				default:
				}
			}
			<-ctx.Done()
			if finished != nil {
				select {
				case finished <- ctx.Err():
				default:
				}
			}
			return ctx.Err()
		},
	})
	return server
}

func startUnaryWatchTest(t *testing.T, server *connect.Server, recorder *metricsRecorder, options ...Option) *Transport {
	t.Helper()
	options = append([]Option{WithMetrics(recorder.metrics())}, options...)
	transport := startService(t, server, options...)
	t.Cleanup(func() { _ = transport.Close() })
	return transport
}

// waitUnaryReleased requires the transport to have no route, no live call, no
// pending setup, and a free concurrency slot.
func waitUnaryReleased(t *testing.T, transport *Transport) {
	t.Helper()
	eventually(t, 5*time.Second, "unary call to release its route and slot", func() bool {
		transport.mu.Lock()
		streams, pending := len(transport.streams), transport.pending
		transport.mu.Unlock()
		if streams != 0 || pending != 0 || transport.routeCount() != 0 {
			return false
		}
		if err := transport.reserve(); err != nil {
			return false
		}
		transport.abandon()
		return true
	})
}

func waitClientEnds(t *testing.T, recorder *metricsRecorder, count int) []metricsEnd {
	t.Helper()
	var clientEnds []metricsEnd
	eventually(t, 5*time.Second, "client StreamEnded callbacks", func() bool {
		_, all, _ := recorder.snapshot()
		clientEnds = clientEnds[:0]
		for _, end := range all {
			if !end.info.Server {
				clientEnds = append(clientEnds, end)
			}
		}
		return len(clientEnds) >= count
	})
	return append([]metricsEnd(nil), clientEnds...)
}

func clientEndCount(recorder *metricsRecorder) int {
	_, all, _ := recorder.snapshot()
	count := 0
	for _, end := range all {
		if !end.info.Server {
			count++
		}
	}
	return count
}

func requireUnaryCall(t *testing.T, stream connect.ClientStream) *unaryCall {
	t.Helper()
	call, ok := stream.(*unaryCall)
	if !ok {
		t.Fatalf("stream is %T, want *unaryCall", stream)
	}
	return call
}

func TestUnaryContextWatchCleansUpWithoutReceive(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	started := make(chan struct{}, 1)
	finished := make(chan error, 1)
	transport := startUnaryWatchTest(
		t,
		holdUnaryCallServer(started, finished),
		recorder,
		WithMaxConcurrentCalls(1),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := transport.NewClientStream(ctx, testSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	if err := stream.Send(&wrapperspb.StringValue{Value: "hi"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("server handler did not start")
	}

	cancel()
	waitUnaryReleased(t, transport)
	ends := waitClientEnds(t, recorder, 1)
	if ends[0].err == nil || ends[0].err.Code() != connect.CodeCanceled {
		t.Fatalf("StreamEnded outcome = %v, want canceled", ends[0].err)
	}
	if ends[0].info.UnaryStage != UnaryStageSent {
		t.Errorf("UnaryStage = %v, want Sent", ends[0].info.UnaryStage)
	}
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("handler context error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler was not canceled after the client context ended")
	}

	var got wrapperspb.StringValue
	if err := stream.Receive(&got); connect.CodeOf(err) != connect.CodeCanceled {
		t.Fatalf("Receive after cleanup = %v, want canceled", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := clientEndCount(recorder); got != 1 {
		t.Errorf("client StreamEnded calls = %d, want 1", got)
	}
}

func TestUnaryContextWatchDeadlineCleansUpWithoutReceive(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	conn, _ := natstest.RunServer(t)
	transport, err := NewTransport(conn, WithMetrics(recorder.metrics()), WithMaxConcurrentCalls(1))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	// Swallow the request without answering: a mounted server would return its
	// own deadline status when Connect-Timeout-Ms expires, and a delivered
	// response wins over the client watcher by design.
	route, err := transport.routeFor(testSpec().Procedure)
	if err != nil {
		t.Fatalf("routeFor: %v", err)
	}
	requestSub, err := conn.SubscribeSync(route.subject)
	if err != nil {
		t.Fatalf("subscribe request: %v", err)
	}
	t.Cleanup(func() { _ = requestSub.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	stream, err := transport.NewClientStream(ctx, testSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	if err := stream.Send(&wrapperspb.StringValue{Value: "hi"}); err != nil {
		t.Fatalf("Send: %v", err)
	}

	ends := waitClientEnds(t, recorder, 1)
	waitUnaryReleased(t, transport)
	if ends[0].err == nil || ends[0].err.Code() != connect.CodeDeadlineExceeded {
		t.Fatalf("StreamEnded outcome = %v, want deadline exceeded", ends[0].err)
	}
	if ends[0].info.UnaryStage != UnaryStageSent {
		t.Errorf("UnaryStage = %v, want Sent", ends[0].info.UnaryStage)
	}
	var got wrapperspb.StringValue
	if err := stream.Receive(&got); connect.CodeOf(err) != connect.CodeDeadlineExceeded {
		t.Fatalf("Receive after deadline = %v, want deadline exceeded", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestUnaryContextWatchReceivedResponseWins(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
		},
	})
	transport := startUnaryWatchTest(t, server, recorder)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := transport.NewClientStream(ctx, testSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	call := requireUnaryCall(t, stream)
	if err := stream.Send(&wrapperspb.StringValue{Value: "hi"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	eventually(t, 5*time.Second, "the response to be delivered", func() bool {
		call.mu.Lock()
		defer call.mu.Unlock()
		return call.received
	})

	// Cancel after deliver recorded the response but before Receive consumes it.
	// The watcher must leave the response and its cleanup to Receive.
	cancel()
	time.Sleep(25 * time.Millisecond)
	call.mu.Lock()
	cleaned, terminal := call.cleaned, call.terminal
	call.mu.Unlock()
	if cleaned || terminal {
		t.Fatalf("watcher touched a call with a delivered response: cleaned=%v terminal=%v", cleaned, terminal)
	}
	if got := clientEndCount(recorder); got != 0 {
		t.Fatalf("client StreamEnded calls before Receive = %d, want 0", got)
	}

	var got wrapperspb.StringValue
	if err := stream.Receive(&got); err != nil {
		t.Fatalf("Receive after context cancel: %v", err)
	}
	if got.Value != "pong:hi" {
		t.Errorf("response = %q, want pong:hi", got.Value)
	}
	ends := waitClientEnds(t, recorder, 1)
	if ends[0].err != nil {
		t.Fatalf("StreamEnded outcome = %v, want success", ends[0].err)
	}
	if ends[0].info.UnaryStage != UnaryStageResponded {
		t.Errorf("UnaryStage = %v, want Responded", ends[0].info.UnaryStage)
	}
	waitUnaryReleased(t, transport)
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestUnaryContextWatchBeforeResponseDiscardsLateReply(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	started := make(chan struct{}, 1)
	respond := make(chan struct{})
	handlerDone := make(chan struct{}, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			started <- struct{}{}
			<-respond
			err := stream.Send(&wrapperspb.StringValue{Value: "late"})
			handlerDone <- struct{}{}
			return err
		},
	})
	transport := startUnaryWatchTest(t, server, recorder)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := transport.NewClientStream(ctx, testSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	if err := stream.Send(&wrapperspb.StringValue{Value: "hi"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("server handler did not start")
	}

	cancel()
	waitUnaryReleased(t, transport)
	ends := waitClientEnds(t, recorder, 1)
	if ends[0].err == nil || ends[0].err.Code() != connect.CodeCanceled {
		t.Fatalf("StreamEnded outcome = %v, want canceled", ends[0].err)
	}
	close(respond)
	select {
	case <-handlerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("server handler did not return")
	}

	var got wrapperspb.StringValue
	if err := stream.Receive(&got); connect.CodeOf(err) != connect.CodeCanceled {
		t.Fatalf("Receive after late reply = %v, want canceled", err)
	}
	if got := clientEndCount(recorder); got != 1 {
		t.Errorf("client StreamEnded calls = %d, want 1", got)
	}
	if got := requireUnaryCall(t, stream).duplicateResponses.Load(); got != 0 {
		t.Errorf("duplicate responses = %d, want 0", got)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestUnaryContextWatchAlreadyCanceledAtConstruction(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	transport := startUnaryWatchTest(
		t,
		holdUnaryCallServer(nil, nil),
		recorder,
		WithMaxConcurrentCalls(1),
	)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stream, err := transport.NewClientStream(ctx, testSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	waitUnaryReleased(t, transport)
	ends := waitClientEnds(t, recorder, 1)
	if ends[0].err == nil || ends[0].err.Code() != connect.CodeCanceled {
		t.Fatalf("StreamEnded outcome = %v, want canceled", ends[0].err)
	}
	if ends[0].info.UnaryStage != UnaryStageCreated {
		t.Errorf("UnaryStage = %v, want Created", ends[0].info.UnaryStage)
	}
	if err := stream.Send(&wrapperspb.StringValue{Value: "hi"}); connect.CodeOf(err) != connect.CodeCanceled {
		t.Fatalf("Send on canceled context = %v, want canceled", err)
	}
	var got wrapperspb.StringValue
	if err := stream.Receive(&got); connect.CodeOf(err) != connect.CodeCanceled {
		t.Fatalf("Receive on canceled context = %v, want canceled", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := clientEndCount(recorder); got != 1 {
		t.Errorf("client StreamEnded calls = %d, want 1", got)
	}
}

func TestUnaryContextWatchCancelSurvivesBlockedSend(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	codec := &blockingMarshalCodec{started: make(chan struct{}), release: make(chan struct{})}
	transport, err := NewTransport(conn, WithCodecs(codec), WithMaxConcurrentCalls(1))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := transport.NewClientStream(ctx, testSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	call := requireUnaryCall(t, stream)
	route, err := transport.routeFor(testSpec().Procedure)
	if err != nil {
		t.Fatalf("routeFor: %v", err)
	}
	requestSub, err := conn.SubscribeSync(route.subject)
	if err != nil {
		t.Fatalf("subscribe request: %v", err)
	}
	t.Cleanup(func() { _ = requestSub.Unsubscribe() })
	service, _, _ := splitProcedure(testSpec().Procedure)
	cancelSub, err := conn.SubscribeSync(cancelCallSubject(transport.opts.subjectPrefix, service, call.streamID))
	if err != nil {
		t.Fatalf("subscribe cancel: %v", err)
	}
	t.Cleanup(func() { _ = cancelSub.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	sendErr := make(chan error, 1)
	go func() { sendErr <- stream.Send(&wrapperspb.StringValue{Value: "hi"}) }()
	select {
	case <-codec.started:
	case <-time.After(5 * time.Second):
		t.Fatal("Send never reached the codec")
	}

	// The watcher ends the call while the request is still in the encoder. It
	// must not publish cancel before the request, and Send must publish it after
	// the request reaches the wire.
	cancel()
	eventually(t, 5*time.Second, "the context watcher to clean up", func() bool {
		call.mu.Lock()
		defer call.mu.Unlock()
		return call.cleaned
	})
	call.mu.Lock()
	consumed := call.cancelSent
	call.mu.Unlock()
	if consumed {
		t.Fatal("context watcher consumed the cancel token before the request was published")
	}
	if msg, err := cancelSub.NextMsg(testQuietTimeout); err == nil {
		t.Fatalf("cancel was published before the request: %v", msg.Header)
	}

	close(codec.release)
	select {
	case err := <-sendErr:
		if err != nil {
			t.Fatalf("Send: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Send did not return after the codec was released")
	}
	if _, err := requestSub.NextMsg(2 * time.Second); err != nil {
		t.Fatalf("request never reached the wire: %v", err)
	}
	msg, err := cancelSub.NextMsg(2 * time.Second)
	if err != nil {
		t.Fatalf("cancel was lost: %v", err)
	}
	if len(msg.Data) != 0 {
		t.Fatalf("cancel payload = %q, want empty", msg.Data)
	}
}

func TestUnaryContextWatchStopsAfterSuccess(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
		},
	})
	transport := startUnaryWatchTest(t, server, recorder)

	ctx, cancel := context.WithCancel(context.Background())
	stream, err := transport.NewClientStream(ctx, testSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	call := requireUnaryCall(t, stream)
	if err := stream.Send(&wrapperspb.StringValue{Value: "hi"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	var got wrapperspb.StringValue
	if err := stream.Receive(&got); err != nil {
		t.Fatalf("Receive: %v", err)
	}
	ends := waitClientEnds(t, recorder, 1)
	if ends[0].err != nil {
		t.Fatalf("StreamEnded outcome = %v, want success", ends[0].err)
	}
	call.mu.Lock()
	stopped := call.watchStop == nil && call.cleaned
	call.mu.Unlock()
	if !stopped {
		t.Fatal("cleanup did not clear the context watcher")
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	cancel()
	time.Sleep(25 * time.Millisecond)
	if got := clientEndCount(recorder); got != 1 {
		t.Errorf("client StreamEnded calls after canceling a finished call = %d, want 1", got)
	}
}

func TestUnaryBackgroundContextRegistersNoWatcher(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	transport := startUnaryWatchTest(
		t,
		holdUnaryCallServer(nil, nil),
		recorder,
		WithMaxConcurrentCalls(1),
	)
	stream, err := transport.NewClientStream(context.Background(), testSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	call := requireUnaryCall(t, stream)
	call.mu.Lock()
	hasWatcher := call.watchStop != nil
	call.mu.Unlock()
	if hasWatcher {
		t.Fatal("background context registered a watcher")
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
