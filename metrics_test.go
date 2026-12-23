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
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// metricsEnd pairs a terminal callback with its error, nil for success.
type metricsEnd struct {
	info StreamMetrics
	err  *connect.Error
}

// metricsReady pairs a StreamReady snapshot with its handshake latency.
type metricsReady struct {
	info    StreamMetrics
	latency time.Duration
}

// metricsRecorder collects callback invocations. blockedCh signals the first
// credit wait so tests can release a deliberately stalled sender.
type metricsRecorder struct {
	mu      sync.Mutex
	started []StreamMetrics
	ready   []metricsReady
	ended   []metricsEnd
	blocked []StreamMetrics

	blockedCh chan struct{}
}

func newMetricsRecorder() *metricsRecorder {
	return &metricsRecorder{blockedCh: make(chan struct{}, 16)}
}

func (r *metricsRecorder) metrics() Metrics {
	return Metrics{
		StreamStarted: func(info StreamMetrics) {
			r.mu.Lock()
			r.started = append(r.started, info)
			r.mu.Unlock()
		},
		StreamReady: func(info StreamMetrics, latency time.Duration) {
			r.mu.Lock()
			r.ready = append(r.ready, metricsReady{info: info, latency: latency})
			r.mu.Unlock()
		},
		StreamEnded: func(info StreamMetrics, err *connect.Error) {
			r.mu.Lock()
			r.ended = append(r.ended, metricsEnd{info: info, err: err})
			r.mu.Unlock()
		},
		CreditBlocked: func(info StreamMetrics) {
			r.mu.Lock()
			r.blocked = append(r.blocked, info)
			r.mu.Unlock()
			select {
			case r.blockedCh <- struct{}{}:
			default:
			}
		},
	}
}

func (r *metricsRecorder) snapshot() (started []StreamMetrics, ended []metricsEnd, blocked []StreamMetrics) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]StreamMetrics(nil), r.started...),
		append([]metricsEnd(nil), r.ended...),
		append([]StreamMetrics(nil), r.blocked...)
}

// readySnapshot copies the StreamReady callbacks seen so far.
func (r *metricsRecorder) readySnapshot() []metricsReady {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]metricsReady(nil), r.ready...)
}

// waitForReady waits for count StreamReady callbacks.
func (r *metricsRecorder) waitForReady(t *testing.T, count int) []metricsReady {
	t.Helper()
	var ready []metricsReady
	eventually(t, 5*time.Second, "both sides to report the ready handshake", func() bool {
		ready = r.readySnapshot()
		return len(ready) >= count
	})
	return ready
}

// waitForEnds waits for the client and server ends of one call.
func (r *metricsRecorder) waitForEnds(t *testing.T, count int) []metricsEnd {
	t.Helper()
	var ended []metricsEnd
	eventually(t, 5*time.Second, "both sides to report the end of the stream", func() bool {
		_, ended, _ = r.snapshot()
		return len(ended) >= count
	})
	return ended
}

// waitForBlocked waits for one credit-blocked callback.
func (r *metricsRecorder) waitForBlocked(t *testing.T) StreamMetrics {
	t.Helper()
	select {
	case <-r.blockedCh:
		_, _, blocked := r.snapshot()
		return blocked[len(blocked)-1]
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a credit-blocked callback")
		return StreamMetrics{}
	}
}

// TestMetricsLifecycle checks the start/end pairing on both sides of a clean
// unary call: two starts, two OK ends, and one shared stream ID.
func TestMetricsLifecycle(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	transport := startService(t, server, WithMetrics(recorder.metrics()))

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
	if len(started) != 2 {
		t.Fatalf("started callbacks = %d, want 2", len(started))
	}
	if started[0].Server == started[1].Server {
		t.Errorf("started callbacks have the same side: %+v", started)
	}
	if started[0].StreamID == "" || started[0].StreamID != started[1].StreamID {
		t.Errorf("stream IDs = %q and %q, want one non-empty ID", started[0].StreamID, started[1].StreamID)
	}
	for _, info := range started {
		if info.Procedure != testPingProcedure {
			t.Errorf("procedure = %q, want %q", info.Procedure, testPingProcedure)
		}
		if info.StreamType != connect.StreamTypeUnary {
			t.Errorf("stream type = %v, want unary", info.StreamType)
		}
	}

	ended := recorder.waitForEnds(t, 2)
	for _, end := range ended[:2] {
		if end.err != nil {
			t.Errorf("%+v ended with %v, want a clean end", end.info, end.err)
		}
		if end.info.StreamID != started[0].StreamID {
			t.Errorf("ended stream ID = %q, want %q", end.info.StreamID, started[0].StreamID)
		}
	}
}

// TestMetricsTerminalCode checks that the terminal code travels through the
// callbacks on both sides.
func TestMetricsTerminalCode(t *testing.T) {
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
	if connect.CodeOf(err) != connect.CodeNotFound {
		t.Fatalf("CallUnary error = %v, want not_found", err)
	}

	for _, end := range recorder.waitForEnds(t, 2)[:2] {
		if connect.CodeOf(end.err) != connect.CodeNotFound {
			t.Errorf("%+v ended with %v, want not_found", end.info, end.err)
		}
	}
}

// waitClientEnd waits for the client's StreamEnded and returns it. The server's
// callback may arrive later, so the wait is on the client end alone.
func (r *metricsRecorder) waitClientEnd(t *testing.T) metricsEnd {
	t.Helper()
	var end metricsEnd
	eventually(t, 5*time.Second, "the client StreamEnded", func() bool {
		_, ended, _ := r.snapshot()
		for _, candidate := range ended {
			if !candidate.info.Server {
				end = candidate
				return true
			}
		}
		return false
	})
	return end
}

// TestMetricsUnaryStage checks the client-side stage reported for a
// single-message unary call: a clean response, a request handed to the
// connection that never got an answer, and a call abandoned before Send.
func TestMetricsUnaryStage(t *testing.T) {
	t.Parallel()

	t.Run("responded", func(t *testing.T) {
		t.Parallel()
		recorder := newMetricsRecorder()
		rpc := connect.NewServer()
		rpc.Register(echoMethod(testPingProcedure, "pong:"))
		transport := startService(t, rpc, WithMetrics(recorder.metrics()))

		var res wrapperspb.StringValue
		if err := connect.NewClient(transport).CallUnary(
			context.Background(),
			testSpec(),
			wrapperspb.String("hi"),
			&res,
		); err != nil {
			t.Fatalf("CallUnary: %v", err)
		}
		end := recorder.waitClientEnd(t)
		if end.info.UnaryStage != UnaryStageResponded {
			t.Fatalf("client UnaryStage = %v, want responded", end.info.UnaryStage)
		}
		for _, other := range recorder.waitForEnds(t, 2) {
			if other.info.Server && other.info.UnaryStage != UnaryStageNone {
				t.Fatalf("server UnaryStage = %v, want none", other.info.UnaryStage)
			}
		}
	})

	t.Run("sent without a response", func(t *testing.T) {
		t.Parallel()
		recorder := newMetricsRecorder()
		conn, _ := natstest.RunServer(t)

		// Stand in for a server that accepts the request and never answers. A
		// silent subscriber keeps nats.go from failing the publish with
		// no-responders, while publishing no response at all.
		subject, err := subjectForProcedure(testSubjectPrefix, testPingProcedure)
		if err != nil {
			t.Fatalf("subjectForProcedure: %v", err)
		}
		requests, err := conn.SubscribeSync(subject)
		if err != nil {
			t.Fatalf("subscribe request subject: %v", err)
		}
		t.Cleanup(func() { _ = requests.Unsubscribe() })
		if err := conn.Flush(); err != nil {
			t.Fatalf("flush subscription: %v", err)
		}

		transport, err := NewTransport(conn, WithMetrics(recorder.metrics()))
		if err != nil {
			t.Fatalf("NewTransport: %v", err)
		}
		t.Cleanup(func() { _ = transport.Close() })

		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		var res wrapperspb.StringValue
		err = connect.NewClient(transport).CallUnary(
			ctx,
			testSpec(),
			wrapperspb.String("hi"),
			&res,
		)
		if connect.CodeOf(err) != connect.CodeDeadlineExceeded {
			t.Fatalf("CallUnary error = %v, want deadline_exceeded", err)
		}
		end := recorder.waitClientEnd(t)
		if end.info.UnaryStage != UnaryStageSent {
			t.Fatalf("client UnaryStage = %v, want sent", end.info.UnaryStage)
		}
	})

	t.Run("created but never sent", func(t *testing.T) {
		t.Parallel()
		recorder := newMetricsRecorder()
		rpc := connect.NewServer()
		rpc.Register(echoMethod(testPingProcedure, "pong:"))
		transport := startService(t, rpc, WithMetrics(recorder.metrics()))

		stream, err := transport.NewClientStream(context.Background(), testSpec())
		if err != nil {
			t.Fatalf("NewClientStream: %v", err)
		}
		if err := stream.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		end := recorder.waitClientEnd(t)
		if end.info.UnaryStage != UnaryStageCreated {
			t.Fatalf("client UnaryStage = %v, want created", end.info.UnaryStage)
		}
		if connect.CodeOf(end.err) != connect.CodeCanceled {
			t.Fatalf("client end code = %v, want canceled", connect.CodeOf(end.err))
		}
	})
}

// TestUnaryStageString pins the labels used in logs and metrics output.
func TestUnaryStageString(t *testing.T) {
	t.Parallel()
	for stage, want := range map[UnaryStage]string{
		UnaryStageNone:      "none",
		UnaryStageCreated:   "created",
		UnaryStageSent:      "sent",
		UnaryStageResponded: "responded",
		UnaryStage(255):     "unknown",
	} {
		if got := stage.String(); got != want {
			t.Errorf("UnaryStage(%d).String() = %q, want %q", stage, got, want)
		}
	}
}

// TestMetricsClientCreditBlocked checks the client callback: with a window of
// one and a handler that does not read yet, the second Send waits for credit.
func TestMetricsClientCreditBlocked(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	release := make(chan struct{})
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			<-release
			for i := 0; i < 2; i++ {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
			}
			return nil
		},
	})
	transport := startService(
		t,
		server,
		WithWindow(1),
		WithMetrics(recorder.metrics()),
	)
	stream, err := connect.NewClient(transport).CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })

	if err := stream.Send(&wrapperspb.StringValue{Value: "one"}); err != nil {
		t.Fatalf("first Send: %v", err)
	}
	sendErr := make(chan error, 1)
	go func() {
		sendErr <- stream.Send(&wrapperspb.StringValue{Value: "two"})
	}()
	info := recorder.waitForBlocked(t)
	if info.Server {
		t.Errorf("credit-blocked callback came from the server: %+v", info)
	}
	if info.Procedure != testBidiProcedure {
		t.Errorf("procedure = %q, want %q", info.Procedure, testBidiProcedure)
	}
	close(release)
	select {
	case err := <-sendErr:
		if err != nil {
			t.Fatalf("second Send: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second Send stayed blocked after the handler started receiving")
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	var end wrapperspb.StringValue
	if err := stream.Receive(&end); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive = %v, want io.EOF", err)
	}
}

// TestMetricsCallbackCanCloseStream checks the documented lock boundary: a
// CreditBlocked callback runs with mu released, so calling Close on the stream
// that reported the event returns instead of deadlocking. The Send that was
// waiting then observes the terminal state.
func TestMetricsCallbackCanCloseStream(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	blocked := make(chan error, 1)
	var stream *clientStream
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, ss connect.ServerStream) error {
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
			for i := 0; i < 2; i++ {
				var req wrapperspb.StringValue
				if err := ss.Receive(&req); err != nil {
					return err
				}
			}
			return nil
		},
	})
	transport := startService(t, server, WithWindow(1), WithMetrics(Metrics{
		CreditBlocked: func(info StreamMetrics) {
			if info.Server {
				return
			}
			blocked <- stream.Close()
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
	if err := stream.Send(&wrapperspb.StringValue{Value: "one"}); err != nil {
		t.Fatalf("first Send: %v", err)
	}
	sendErr := make(chan error, 1)
	go func() {
		sendErr <- stream.Send(&wrapperspb.StringValue{Value: "two"})
	}()
	select {
	case err := <-blocked:
		if err != nil {
			t.Fatalf("Close from the callback: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close from the CreditBlocked callback deadlocked")
	}
	select {
	case err := <-sendErr:
		if err == nil {
			t.Fatal("second Send succeeded after the callback closed the stream")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("second Send stayed blocked after the callback closed the stream")
	}
}

// TestMetricsCallbackRunsOutsideStreamLock checks the other side with
// TryLock: the callback must be able to take the server stream's lock, which
// proves Send is not holding it while reporting the wait.
func TestMetricsCallbackRunsOutsideStreamLock(t *testing.T) {
	t.Parallel()
	var (
		srvStream  atomic.Pointer[serverStream]
		lockFailed atomic.Bool
	)
	blocked := make(chan struct{}, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			ss, ok := stream.(*serverStream)
			if !ok {
				return errorf(connect.CodeInternal, "unexpected server stream type %T", stream)
			}
			srvStream.Store(ss)
			for _, value := range []string{"one", "two"} {
				if err := stream.Send(&wrapperspb.StringValue{Value: value}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	transport := startService(t, server, WithWindow(1), WithMetrics(Metrics{
		CreditBlocked: func(info StreamMetrics) {
			if !info.Server {
				return
			}
			stream := srvStream.Load()
			if stream == nil {
				return
			}
			if !stream.mu.TryLock() {
				lockFailed.Store(true)
				return
			}
			stream.mu.Unlock()
			select {
			case blocked <- struct{}{}:
			default:
			}
		},
	}))
	stream, err := connect.NewClient(transport).CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	if err := stream.SendHeaders(); err != nil {
		t.Fatalf("SendHeaders: %v", err)
	}
	select {
	case <-blocked:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the server credit-blocked callback")
	}
	if lockFailed.Load() {
		t.Fatal("CreditBlocked callback ran while the stream lock was held")
	}
	for _, value := range []string{"one", "two"} {
		var res wrapperspb.StringValue
		if err := stream.Receive(&res); err != nil {
			t.Fatalf("Receive: %v", err)
		}
		if res.Value != value {
			t.Fatalf("response = %q, want %q", res.Value, value)
		}
	}
	var end wrapperspb.StringValue
	if err := stream.Receive(&end); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive after the responses = %v, want io.EOF", err)
	}
}

// TestMetricsServerCreditBlocked checks the other side: the handler's second
// Send waits until the client consumes the first message.
func TestMetricsServerCreditBlocked(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			for _, value := range []string{"one", "two"} {
				if err := stream.Send(&wrapperspb.StringValue{Value: value}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	transport := startService(
		t,
		server,
		WithWindow(1),
		WithMetrics(recorder.metrics()),
	)
	stream, err := connect.NewClient(transport).CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	if err := stream.SendHeaders(); err != nil {
		t.Fatalf("SendHeaders: %v", err)
	}

	info := recorder.waitForBlocked(t)
	if !info.Server {
		t.Errorf("credit-blocked callback came from the client: %+v", info)
	}
	if info.Procedure != testBidiProcedure {
		t.Errorf("procedure = %q, want %q", info.Procedure, testBidiProcedure)
	}
	for _, value := range []string{"one", "two"} {
		var res wrapperspb.StringValue
		if err := stream.Receive(&res); err != nil {
			t.Fatalf("Receive: %v", err)
		}
		if res.Value != value {
			t.Fatalf("response = %q, want %q", res.Value, value)
		}
	}
	var end wrapperspb.StringValue
	if err := stream.Receive(&end); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive after the responses = %v, want io.EOF", err)
	}
}

// TestSaturateIntClamps pins the narrowing helper at the int64 extremes. On
// 64-bit platforms the int64 range equals int, so the clamp branches are
// unreachable there and this only exercises the passthrough; a 32-bit test
// binary takes the clamp branches.
func TestSaturateIntClamps(t *testing.T) {
	t.Parallel()
	if got := saturateInt(math.MaxInt64); got != math.MaxInt {
		t.Fatalf("saturateInt(MaxInt64) = %d, want %d", got, math.MaxInt)
	}
	if got := saturateInt(math.MinInt64); got != math.MinInt {
		t.Fatalf("saturateInt(MinInt64) = %d, want %d", got, math.MinInt)
	}
	if got := saturateInt(-7); got != -7 {
		t.Fatalf("saturateInt(-7) = %d, want -7", got)
	}
}
