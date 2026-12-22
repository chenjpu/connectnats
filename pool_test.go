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
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// startSplitService mounts server on one connection and returns a Transport on
// another, so subscription counts on the client connection are only the pool.
func startSplitService(t *testing.T, server *connect.Server, options ...Option) (*Transport, *nats.Conn) {
	t.Helper()
	return startSplitServiceOn(t, server, nil, options...)
}

// startSplitServiceOn is startSplitService with a hook for server options.
func startSplitServiceOn(
	t *testing.T,
	server *connect.Server,
	configure func(*server.Options),
	options ...Option,
) (*Transport, *nats.Conn) {
	t.Helper()
	serverConn, srv := natstest.RunServerWithOptions(t, configure)
	service, err := Mount(serverConn, server, options...)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	clientConn, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	t.Cleanup(clientConn.Close)
	transport, err := NewTransport(clientConn, options...)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	return transport, clientConn
}

// TestTransportPoolsResponseInbox is Q5a's core property: one response inbox
// subscription serves every call, so the client connection's subscription count
// is constant in the number of in-flight calls.
func TestTransportPoolsResponseInbox(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	transport, clientConn := startSplitService(t, server, WithCompressors())
	client := connect.NewClient(transport)

	if got := clientConn.NumSubscriptions(); got != 1 {
		t.Fatalf("subscriptions = %d after NewTransport, want the pool only", got)
	}

	const calls = 32
	var wg sync.WaitGroup
	errs := make(chan error, calls)
	for i := 0; i < calls; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var res wrapperspb.StringValue
			errs <- client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("CallUnary: %v", err)
		}
	}
	if got := clientConn.NumSubscriptions(); got != 1 {
		t.Fatalf("subscriptions = %d after %d calls, want the pool only", got, calls)
	}

	if err := transport.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	eventually(t, 5*time.Second, "the pool subscription to be released", func() bool {
		return clientConn.NumSubscriptions() == 0
	})
}

// TestTransportPoolFitsSubscriptionLimit checks the budget: with a per
// connection max_subscriptions of 8, six concurrent calls need one endpoint
// subscription, one server request-inbox pool, and one client response-inbox
// pool. Per-call inboxes on both sides would need twelve more and stall half
// the calls.
func TestTransportPoolFitsSubscriptionLimit(t *testing.T) {
	t.Parallel()
	const limit = 8
	const calls = 6
	started := make(chan struct{}, calls)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)

	rpc := connect.NewServer()
	rpc.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.Int32Value
			if err := stream.Receive(&req); err != nil {
				return err
			}
			started <- struct{}{}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	})
	// The service and the transport share one connection, so the limit covers
	// both roles and NumSubscriptions is the total footprint.
	conn, _ := natstest.RunServerWithOptions(t, func(opts *server.Options) {
		opts.MaxSubs = limit
	})
	service, err := Mount(conn, rpc)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	streams := make([]connect.ClientStream, 0, calls)
	for i := 0; i < calls; i++ {
		stream, err := transport.NewClientStream(context.Background(), bidiSpec())
		if err != nil {
			t.Fatalf("NewClientStream %d: %v", i, err)
		}
		if err := stream.Send(&wrapperspb.Int32Value{Value: int32(i)}); err != nil {
			t.Fatalf("Send %d: %v", i, err)
		}
		streams = append(streams, stream)
	}
	for i := 0; i < calls; i++ {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d of %d handlers started under max_subscriptions=%d", i, calls, limit)
		}
	}
	// One endpoint subscription, one cancellation subscription, one server
	// request-inbox pool, and one client response-inbox pool: the footprint is
	// constant in the number of calls.
	if got := conn.NumSubscriptions(); got != 4 {
		t.Fatalf("subscriptions = %d with %d calls in flight, want 4", got, calls)
	}

	// Close cancels the handlers; they return through ctx.Done and the streams
	// end as canceled rather than as a clean end.
	if err := transport.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for i, stream := range streams {
		var res wrapperspb.Int32Value
		if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeCanceled {
			t.Fatalf("stream %d Receive after Close = %v, want canceled", i, err)
		}
	}
}

// TestTransportRejectsWhenPoolIsDenied checks the startup cliff: when the
// server refuses the pool subscription, NewTransport fails fast with
// ResourceExhausted instead of leaving every later call to hang.
func TestTransportRejectsWhenPoolIsDenied(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServerWithOptions(t, func(opts *server.Options) {
		opts.MaxSubs = 1
	})
	warm, err := conn.SubscribeSync("warm.up")
	if err != nil {
		t.Fatalf("warm subscribe: %v", err)
	}
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if _, err := NewTransport(conn); connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Fatalf("NewTransport over the limit = %v, want resource_exhausted", err)
	}
	if got := conn.NumSubscriptions(); got != 1 {
		t.Fatalf("subscriptions = %d after the rejection, want the warm subscription only", got)
	}

	// The connection keeps working: an older asynchronous error must not turn
	// the next pool attempt into a false rejection.
	if err := warm.Unsubscribe(); err != nil {
		t.Fatalf("warm unsubscribe: %v", err)
	}
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport after freeing a slot: %v", err)
	}
	if err := transport.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestTransportReportsRepeatedPoolDenial pins the case the connection's
// LastError cannot express: nats.go keeps one sentinel per rejection class, so
// the second rejection compares equal to the first. Only a probe of the pool
// itself can tell a repeated rejection from a healthy subscription after an
// older error; without it the second NewTransport would silently succeed and
// every later call would wait for its deadline.
func TestTransportReportsRepeatedPoolDenial(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServerWithOptions(t, func(opts *server.Options) {
		opts.MaxSubs = 1
	})
	warm, err := conn.SubscribeSync("warm.up")
	if err != nil {
		t.Fatalf("warm subscribe: %v", err)
	}
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	logs := &syncBuffer{}
	for attempt := 1; attempt <= 2; attempt++ {
		_, err := NewTransport(conn, WithLogger(slog.New(slog.NewTextHandler(logs, nil))))
		if code := connect.CodeOf(err); code != connect.CodeResourceExhausted {
			t.Fatalf("NewTransport attempt %d over the limit = %v, want resource_exhausted", attempt, err)
		}
	}
	requireLogged(t, logs.String(),
		`msg="`+msgPoolRejectionAmbiguous+`"`,
		`pool="response inbox pool"`,
	)

	// The probe must not turn the recovery path into a false rejection: the
	// connection still has the old error, but the pool now exists.
	if err := warm.Unsubscribe(); err != nil {
		t.Fatalf("warm unsubscribe: %v", err)
	}
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport after freeing a slot: %v", err)
	}
	if err := transport.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestTransportPoolClosureEndsCalls checks that losing the connection fails
// every in-flight call with Unavailable instead of waiting for a deadline.
func TestTransportPoolClosureEndsCalls(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	server := connect.NewServer()
	server.Register(blockingBidiMethod(started, make(chan struct{})))
	transport, clientConn := startSplitService(t, server)

	stream, err := transport.NewClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	if err := stream.Send(&wrapperspb.Int32Value{Value: 1}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	awaitClosed(t, started, "the handler to receive its request")

	clientConn.Close()
	var res wrapperspb.Int32Value
	if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("Receive after the connection closed = %v, want unavailable", err)
	}
	if err := transport.Close(); err != nil {
		t.Fatalf("Close after the connection closed: %v", err)
	}
}

// TestTransportPoolFootprintAtHighConcurrency pins the property at the scale
// the review measured: hundreds of in-flight calls on one client connection
// still use a single response inbox subscription. The server half is covered
// separately by TestServicePoolFootprintAtHighConcurrency.
func TestTransportPoolFootprintAtHighConcurrency(t *testing.T) {
	t.Parallel()
	const calls = 512
	started := make(chan struct{}, calls)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)

	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.Int32Value
			if err := stream.Receive(&req); err != nil {
				return err
			}
			started <- struct{}{}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	})
	transport, clientConn := startSplitService(t, server)

	streams := make([]connect.ClientStream, 0, calls)
	for i := 0; i < calls; i++ {
		stream, err := transport.NewClientStream(context.Background(), bidiSpec())
		if err != nil {
			t.Fatalf("NewClientStream %d: %v", i, err)
		}
		if err := stream.Send(&wrapperspb.Int32Value{Value: int32(i)}); err != nil {
			t.Fatalf("Send %d: %v", i, err)
		}
		streams = append(streams, stream)
	}
	for i := 0; i < calls; i++ {
		select {
		case <-started:
		case <-time.After(10 * time.Second):
			t.Fatalf("only %d of %d handlers started", i, calls)
		}
	}
	if got := clientConn.NumSubscriptions(); got != 1 {
		t.Fatalf("client subscriptions = %d with %d calls in flight, want the pool only", got, calls)
	}

	if err := transport.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	for i, stream := range streams {
		var res wrapperspb.Int32Value
		if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeCanceled {
			t.Fatalf("stream %d Receive after Close = %v, want canceled", i, err)
		}
	}
}

// TestTransportPoolOverflowIsIsolated checks that a stream whose queue overflows
// fails alone: the transport keeps serving new calls on the same pool.
func TestTransportPoolOverflowIsIsolated(t *testing.T) {
	t.Parallel()
	const floodProcedure = "/acme.ping.v1.PingService/Flood"
	const burst = 100
	release := make(chan struct{})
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
	// The first Send publishes open, which dispatches the handler; it then
	// floods on release.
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
		case <-state.queue.overflow:
			return true
		default:
			return false
		}
	})
	unlock()

	var res wrapperspb.Int32Value
	// The reader may already hold one frame when the queue overflows, so drain
	// until the stream reports the loss instead of assuming the very next
	// Receive fails.
	var recvErr error
	for i := 0; i <= burst; i++ {
		if recvErr = flood.Receive(&res); recvErr != nil {
			break
		}
	}
	if connect.CodeOf(recvErr) != connect.CodeDataLoss {
		t.Fatalf("Receive on the flooded stream = %v, want data_loss", recvErr)
	}

	// A new call on the same transport and pool must still work.
	healthy, err := transport.NewClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("NewClientStream after overflow: %v", err)
	}
	defer healthy.Close()
	if err := healthy.Send(&wrapperspb.Int32Value{Value: 7}); err != nil {
		t.Fatalf("Send after overflow: %v", err)
	}
	if err := healthy.Receive(&res); err != nil {
		t.Fatalf("Receive after overflow: %v", err)
	}
	if res.Value != 7 {
		t.Fatalf("echo = %d, want 7", res.Value)
	}
}

// recordingCall is the minimum clientCall needed to observe drop aborts.
type recordingCall struct {
	streamID string
	aborts   atomic.Int32
}

func (c *recordingCall) deliver(*nats.Msg) {}
func (c *recordingCall) abort(error)       { c.aborts.Add(1) }
func (c *recordingCall) id() string        { return c.streamID }

// TestTransportRunPoolAbortsCallsOnNewDropOnce pins the client half of the pool
// drop rule: a rising nats.go drop counter aborts the calls that were in flight,
// and a repeated or stale reading must not abort them again. The pool itself
// stays open (see TestTransportPoolDropKeepsAcceptingCalls).
func TestTransportRunPoolAbortsCallsOnNewDropOnce(t *testing.T) {
	t.Parallel()
	transport := &Transport{
		poolPrefix: "inbox.pooltest.",
		poolFrames: make(chan *nats.Msg, 2),
		poolGone:   make(chan struct{}),
		poolDone:   make(chan struct{}),
		streams:    make(map[string]clientCall),
	}
	call := &recordingCall{streamID: "live"}
	transport.streams[call.streamID] = call

	var readings atomic.Int32
	dropped := func() (int, error) {
		readings.Add(1)
		return 1, nil // one lost message, forever
	}
	go transport.runPool(dropped)

	// The subject names no route, so the message only drives the drop check.
	transport.poolFrames <- &nats.Msg{Subject: transport.poolPrefix + "unknown." + inboxResponseSuffix}
	eventually(t, 5*time.Second, "the first drop to abort the live call", func() bool {
		return call.aborts.Load() == 1
	})

	transport.poolFrames <- &nats.Msg{Subject: transport.poolPrefix + "unknown." + inboxResponseSuffix}
	eventually(t, 5*time.Second, "the second message to be demultiplexed", func() bool {
		return readings.Load() >= 2
	})
	if got := call.aborts.Load(); got != 1 {
		t.Fatalf("aborts = %d after a repeated reading, want 1", got)
	}

	close(transport.poolGone)
	<-transport.poolDone
}

// TestTransportPoolDropKeepsAcceptingCalls checks that a transient drop inside
// nats.go ends the calls that were in flight but does not retire the
// subscription. New calls must still be served, unlike after Close.
func TestTransportPoolDropKeepsAcceptingCalls(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	done := make(chan struct{})
	rpc := connect.NewServer()
	rpc.Register(blockingBidiMethod(started, done))
	rpc.Register(echoMethod(testPingProcedure, "pong:"))
	_, transport, _, _ := startServicePoolPair(t, rpc)

	stream := openBlockingBidi(t, transport)
	awaitClosed(t, started, "the handler to receive its request")

	// This is the branch runPool takes when Dropped reports a new loss. Calling
	// it directly keeps the test deterministic: nats.go offers no way to force
	// its channel to overflow.
	transport.abortStreams(errorf(connect.CodeDataLoss, "response inbox pool dropped 1 messages"))
	var res wrapperspb.Int32Value
	if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatalf("Receive after pool drop = %v, want data loss", err)
	}
	awaitClosed(t, done, "the handler to observe cancellation")

	transport.mu.Lock()
	poolClosed := transport.poolClosed
	transport.mu.Unlock()
	if poolClosed {
		t.Fatal("a transient pool drop closed the transport to new calls")
	}

	client := connect.NewClient(transport)
	var out wrapperspb.StringValue
	if err := client.CallUnary(context.Background(), testSpec(),
		&wrapperspb.StringValue{Value: "hi"}, &out); err != nil {
		t.Fatalf("CallUnary after pool drop: %v", err)
	}
	if out.Value != "pong:hi" {
		t.Fatalf("response = %q, want %q", out.Value, "pong:hi")
	}
}

// TestFrameQueueCountsEveryDiscardedFrame pins the drop counter. The frame that
// finds the queue full triggers the overflow, and every frame that arrives
// before the reader unsubscribes is discarded too, so DroppedMessages reports
// the burst instead of just its first frame.
func TestFrameQueueCountsEveryDiscardedFrame(t *testing.T) {
	t.Parallel()
	queue := newFrameQueue(1)
	queue.deliver(&nats.Msg{Data: []byte("kept")})
	for i := 0; i < 3; i++ {
		queue.deliver(&nats.Msg{Data: []byte("late")})
	}
	if got := queue.dropped.Load(); got != 3 {
		t.Fatalf("dropped = %d, want 3", got)
	}
	select {
	case <-queue.overflow:
	default:
		t.Fatal("overflow was not signalled")
	}
	if got := len(queue.frames); got != 1 {
		t.Fatalf("queued frames = %d, want 1", got)
	}
}

const (
	poolDropHoldUnaryProcedure = "/acme.ping.v1.PingService/HoldUnary"
	poolDropIsolatedProcedure  = "/acme.pool.v1.PoolIsolation/Hold"
)

func poolDropHoldUnarySpec() connect.Spec {
	return connect.Spec{Procedure: poolDropHoldUnaryProcedure, StreamType: connect.StreamTypeUnary}
}

func poolDropIsolatedSpec() connect.Spec {
	return connect.Spec{Procedure: poolDropIsolatedProcedure, StreamType: connect.StreamTypeBidi}
}

// poolDropHoldBidiMethod echoes the opening request so the client knows ready
// arrived, then keeps the handler alive until the call context ends.
func poolDropHoldBidiMethod(started chan<- int32, done chan<- error) connect.Method {
	return connect.Method{
		Spec: bidiSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.Int32Value
			if err := stream.Receive(&req); err != nil {
				return err
			}
			if err := stream.Send(&wrapperspb.Int32Value{Value: req.Value}); err != nil {
				return err
			}
			started <- req.Value
			<-ctx.Done()
			done <- ctx.Err()
			return ctx.Err()
		},
	}
}

// TestTransportPoolDropEndsEveryInflightCall pins the client-wide blast
// radius of one response-pool drop: every frame stream and every single-message
// unary call sharing the transport ends with DataLoss, the handlers are told to
// stop, and the pool keeps serving later calls.
func TestTransportPoolDropEndsEveryInflightCall(t *testing.T) {
	t.Parallel()
	started := make(chan int32, 3)
	done := make(chan error, 3)
	unaryStarted := make(chan struct{}, 1)
	unaryCanceled := make(chan error, 1)
	rpc := connect.NewServer()
	rpc.Register(poolDropHoldBidiMethod(started, done))
	rpc.Register(blockingUnary(poolDropHoldUnaryProcedure, unaryStarted, unaryCanceled))
	rpc.Register(echoMethod(testPingProcedure, "pong:"))
	service, transport, _, _ := startServicePoolPair(t, rpc)

	const calls = 3
	streams := make([]connect.ClientStream, 0, calls)
	for i := int32(1); i <= calls; i++ {
		stream, err := transport.NewClientStream(context.Background(), bidiSpec())
		if err != nil {
			t.Fatalf("NewClientStream %d: %v", i, err)
		}
		t.Cleanup(func() { _ = stream.Close() })
		if err := stream.Send(&wrapperspb.Int32Value{Value: i}); err != nil {
			t.Fatalf("Send %d: %v", i, err)
		}
		var echo wrapperspb.Int32Value
		if err := stream.Receive(&echo); err != nil {
			t.Fatalf("Receive echo %d: %v", i, err)
		}
		if echo.Value != i {
			t.Fatalf("echo %d = %d, want %d", i, echo.Value, i)
		}
		streams = append(streams, stream)
	}
	seen := make(map[int32]bool, calls)
	for len(seen) < calls {
		select {
		case value := <-started:
			seen[value] = true
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d of %d stream handlers started", len(seen), calls)
		}
	}
	unaryDone := make(chan error, 1)
	go func() {
		var out wrapperspb.StringValue
		unaryDone <- connect.NewClient(transport).CallUnary(
			context.Background(), poolDropHoldUnarySpec(),
			&wrapperspb.StringValue{Value: "hold"}, &out,
		)
	}()
	select {
	case <-unaryStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("the unary handler did not start")
	}

	// This is the branch runPool takes when Dropped reports a new loss. Calling
	// it directly keeps the test deterministic: nats.go offers no way to force
	// its channel to overflow.
	transport.abortStreams(errorf(connect.CodeDataLoss, "response inbox pool dropped 3 messages"))

	for i, stream := range streams {
		var res wrapperspb.Int32Value
		if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Fatalf("stream %d Receive after pool drop = %v, want data loss", i, err)
		}
	}
	select {
	case err := <-unaryDone:
		if connect.CodeOf(err) != connect.CodeDataLoss {
			t.Fatalf("unary call after pool drop = %v, want data loss", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the unary call did not end after the pool drop")
	}
	for i := 0; i < calls; i++ {
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("stream handler %d ended with %v, want context.Canceled", i, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a stream handler did not observe the cancellation")
		}
	}
	select {
	case err := <-unaryCanceled:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("unary handler ended with %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the unary handler did not observe the cancellation")
	}
	eventually(t, 5*time.Second, "aborted calls to detach from the transport", func() bool {
		return transportLiveStreams(transport) == 0
	})
	eventually(t, 5*time.Second, "aborted calls to leave the service registries", func() bool {
		return len(service.snapshotStreams()) == 0 &&
			service.cancelRouteCount() == 0 &&
			syncMapLen(&service.poolRoutes) == 0
	})
	transport.mu.Lock()
	poolClosed := transport.poolClosed
	transport.mu.Unlock()
	if poolClosed {
		t.Fatal("a transient pool drop closed the transport to new calls")
	}
	var out wrapperspb.StringValue
	if err := connect.NewClient(transport).CallUnary(context.Background(), testSpec(),
		&wrapperspb.StringValue{Value: "after"}, &out); err != nil {
		t.Fatalf("CallUnary after pool drop: %v", err)
	}
	if out.Value != "pong:after" {
		t.Fatalf("response after pool drop = %q, want %q", out.Value, "pong:after")
	}
}

// TestTransportPoolDropIsIsolatedToTransport checks that a drop on one
// transport does not disturb a call that is already in flight on another
// transport and connection.
func TestTransportPoolDropIsIsolatedToTransport(t *testing.T) {
	t.Parallel()
	started := make(chan struct{}, 1)
	done := make(chan struct{}, 1)
	release := make(chan struct{})
	rpc := connect.NewServer()
	rpc.Register(blockingBidiMethod(started, done))
	rpc.Register(connect.Method{
		Spec: poolDropIsolatedSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.Int32Value
			if err := stream.Receive(&req); err != nil {
				return err
			}
			if err := stream.Send(&wrapperspb.Int32Value{Value: req.Value}); err != nil {
				return err
			}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	})
	_, transport, _, clientConn := startServicePoolPair(t, rpc)

	secondConn, err := nats.Connect(clientConn.ConnectedUrl(), nats.NoReconnect())
	if err != nil {
		t.Fatalf("second client connect: %v", err)
	}
	t.Cleanup(secondConn.Close)
	secondTransport, err := NewTransport(secondConn)
	if err != nil {
		t.Fatalf("NewTransport on second connection: %v", err)
	}
	t.Cleanup(func() { _ = secondTransport.Close() })

	first := openBlockingBidi(t, transport)
	awaitClosed(t, started, "the first transport handler to start")

	isolated, err := secondTransport.NewClientStream(context.Background(), poolDropIsolatedSpec())
	if err != nil {
		t.Fatalf("NewClientStream on second transport: %v", err)
	}
	t.Cleanup(func() { _ = isolated.Close() })
	if err := isolated.Send(&wrapperspb.Int32Value{Value: 9}); err != nil {
		t.Fatalf("Send on second transport: %v", err)
	}
	var echo wrapperspb.Int32Value
	if err := isolated.Receive(&echo); err != nil {
		t.Fatalf("Receive echo on second transport: %v", err)
	}
	if echo.Value != 9 {
		t.Fatalf("echo on second transport = %d, want 9", echo.Value)
	}

	transport.abortStreams(errorf(connect.CodeDataLoss, "response inbox pool dropped 1 messages"))
	var res wrapperspb.Int32Value
	if err := first.Receive(&res); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatalf("Receive on the dropped transport = %v, want data loss", err)
	}
	awaitClosed(t, done, "the first transport handler to observe cancellation")

	close(release)
	if err := isolated.Receive(&res); !errors.Is(err, io.EOF) {
		t.Fatalf("in-flight stream on the other transport = %v, want io.EOF", err)
	}
}
