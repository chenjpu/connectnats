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
	"strings"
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

// startServicePoolPair mounts rpc on one connection and puts a Transport on
// another, so subscription counts on each connection name only that side's
// footprint. The service and transport share the same options.
func startServicePoolPair(
	t *testing.T,
	rpc *connect.Server,
	options ...Option,
) (*Service, *Transport, *nats.Conn, *nats.Conn) {
	t.Helper()
	serverConn, srv := natstest.RunServer(t)
	service, err := Mount(serverConn, rpc, options...)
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
	return service, transport, serverConn, clientConn
}

// TestServicePoolsRequestInbox is Q5b's core property: the server subscribes
// once per instance, so its subscription count is constant in the number of
// in-flight calls.
func TestServicePoolsRequestInbox(t *testing.T) {
	t.Parallel()
	rpc := connect.NewServer()
	rpc.Register(echoMethod(testPingProcedure, "pong:"))
	_, transport, serverConn, _ := startServicePoolPair(t, rpc)

	baseline := serverConn.NumSubscriptions()
	// One endpoint subscription, one cancellation subscription, and one
	// request-inbox pool.
	if baseline != 3 {
		t.Fatalf("subscriptions after Mount = %d, want the endpoint, the cancellation subtree, and the pool", baseline)
	}

	client := connect.NewClient(transport)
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
	if got := serverConn.NumSubscriptions(); got != baseline {
		t.Fatalf("subscriptions = %d after %d calls, want %d", got, calls, baseline)
	}
}

// TestServicePoolFootprintAtHighConcurrency pins the review's scale: hundreds
// of in-flight bidi calls leave both connections at their pooled footprint,
// where an unpooled server would need one subscription per call.
func TestServicePoolFootprintAtHighConcurrency(t *testing.T) {
	t.Parallel()
	const calls = 512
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
	_, transport, serverConn, clientConn := startServicePoolPair(t, rpc)
	serverBaseline := serverConn.NumSubscriptions()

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
	if got := serverConn.NumSubscriptions(); got != serverBaseline {
		t.Fatalf("server subscriptions = %d with %d calls in flight, want %d", got, calls, serverBaseline)
	}
	if got := clientConn.NumSubscriptions(); got != 1 {
		t.Fatalf("client subscriptions = %d with %d calls in flight, want the pool only", got, calls)
	}

	// Close first: unblocking the handlers would let them return cleanly and
	// every stream would end with io.EOF instead of Canceled.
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

// TestMountReportsRepeatedPoolDenial is the server half of the probe decision:
// the connection already carries the identical max_subscriptions error from the
// previous Mount, so only the probe can show that this Mount's pool is missing
// too. Without it Mount would return success and every later open would wait for
// its deadline.
func TestMountReportsRepeatedPoolDenial(t *testing.T) {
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
	logger := WithLogger(slog.New(slog.NewTextHandler(logs, nil)))
	rpc := connect.NewServer()
	rpc.Register(echoMethod(testPingProcedure, "pong:"))
	for attempt := 1; attempt <= 2; attempt++ {
		service, err := Mount(conn, rpc, logger)
		if service != nil {
			_ = service.Shutdown(context.Background())
			t.Fatalf("Mount attempt %d over the limit returned a service", attempt)
		}
		if code := connect.CodeOf(err); code != connect.CodeResourceExhausted {
			t.Fatalf("Mount attempt %d over the limit = %v, want resource_exhausted", attempt, err)
		}
	}
	requireLogged(t, logs.String(),
		`msg="`+msgPoolRejectionAmbiguous+`"`,
		`pool="service subscriptions"`,
	)

	if err := warm.Unsubscribe(); err != nil {
		t.Fatalf("warm unsubscribe: %v", err)
	}
	service, err := Mount(conn, rpc, logger)
	if err != nil {
		t.Fatalf("Mount after freeing a slot: %v", err)
	}
	if err := service.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

// TestServicePoolSurvivesLowSubscriptionLimit is the acceptance case from the
// review: with max_subscriptions=64 on the shared connection, 200 concurrent
// calls must all succeed. Before Q5b the server needed one more subscription
// per call and the excess hung until the deadline.
func TestServicePoolSurvivesLowSubscriptionLimit(t *testing.T) {
	t.Parallel()
	const (
		limit = 64
		calls = 200
	)
	conn, _ := natstest.RunServerWithOptions(t, func(opts *server.Options) {
		opts.MaxSubs = limit
	})
	rpc := connect.NewServer()
	rpc.Register(echoMethod(testPingProcedure, "pong:"))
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

	client := connect.NewClient(transport)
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
	// Endpoint plus cancellation subtree plus server pool plus client pool,
	// independent of call count.
	if got := conn.NumSubscriptions(); got != 4 {
		t.Fatalf("subscriptions = %d after %d calls, want 4", got, calls)
	}
}

// TestServicePoolClosureEndsCalls checks that losing the server's pool fails
// in-flight calls with Unavailable instead of leaving them to their deadline,
// and that new opens are refused rather than left waiting for a route.
func TestServicePoolClosureEndsCalls(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	done := make(chan struct{})
	rpc := connect.NewServer()
	rpc.Register(blockingBidiMethod(started, done))
	service, transport, _, _ := startServicePoolPair(t, rpc)

	stream := openBlockingBidi(t, transport)
	awaitClosed(t, started, "the handler to receive its request")

	if err := service.poolSub.Unsubscribe(); err != nil {
		t.Fatalf("unsubscribe request inbox pool: %v", err)
	}
	var res wrapperspb.Int32Value
	if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("Receive after the pool closed = %v, want unavailable", err)
	}
	awaitClosed(t, done, "the handler to observe cancellation")

	// A new call cannot be routed, so it must fail instead of hanging.
	late, err := transport.NewClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("NewClientStream after the pool closed: %v", err)
	}
	if err := late.Send(&wrapperspb.Int32Value{Value: 1}); err != nil {
		t.Fatalf("Send after the pool closed: %v", err)
	}
	if err := late.Receive(&res); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("Receive on a new call = %v, want unavailable", err)
	}
}

// TestServerRejectsUnsupportedStreamVersion checks the frame path's version
// gate: a streaming open naming a version this server does not speak is
// rejected before any call state exists.
func TestServerRejectsUnsupportedStreamVersion(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	rpc := connect.NewServer()
	rpc.Register(echoMethod(testPingProcedure, "pong:"), connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "unreachable"})
		},
	})
	service, err := Mount(conn, rpc)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testBidiProcedure, "bidi")
	// Count after the test's own response subscription, so only the server's
	// subscriptions differ.
	baseline := conn.NumSubscriptions()
	headers := call.openHeaders(false)
	setHeaderInt(headers, headerProtocolVersion, 99)
	call.openOn(call.subject, call.respInbox, headers, nil)
	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeUnimplemented)
	if !strings.Contains(endErr.Message(), "version") {
		t.Errorf("end message = %q, want it to mention the version", endErr.Message())
	}
	if got := conn.NumSubscriptions(); got != baseline {
		t.Fatalf("subscriptions = %d after the rejection, want %d", got, baseline)
	}
}

// TestNextPoolDrop pins the cumulative-counter rule. Dropped never decreases,
// so a stale or repeated reading must not fail a second generation of calls;
// only a genuinely larger count is a new loss event.
func TestNextPoolDrop(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name        string
		last        int
		current     int
		err         error
		wantLast    int
		wantChanged bool
	}{
		{name: "counter unavailable", last: 3, current: 9, err: errors.New("unavailable"), wantLast: 3},
		{name: "initial zero", last: 0, current: 0, wantLast: 0},
		{name: "first drop", last: 0, current: 4, wantLast: 4, wantChanged: true},
		{name: "repeated reading", last: 4, current: 4, wantLast: 4},
		{name: "stale reading", last: 4, current: 2, wantLast: 4},
		{name: "second drop", last: 4, current: 7, wantLast: 7, wantChanged: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotLast, gotChanged := nextPoolDrop(tc.last, tc.current, tc.err)
			if gotLast != tc.wantLast || gotChanged != tc.wantChanged {
				t.Fatalf("nextPoolDrop(%d, %d, %v) = (%d, %t), want (%d, %t)",
					tc.last, tc.current, tc.err, gotLast, gotChanged, tc.wantLast, tc.wantChanged)
			}
		})
	}
}

// TestServicePoolDropKeepsAcceptingCalls checks ADR-029 §8: a transient drop
// inside nats.go ends the calls that were in flight, but it does not retire the
// subscription. New calls must still be served, unlike after Shutdown or after
// the subscription actually closes.
func TestServicePoolDropKeepsAcceptingCalls(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	done := make(chan struct{})
	rpc := connect.NewServer()
	rpc.Register(blockingBidiMethod(started, done))
	rpc.Register(echoMethod(testPingProcedure, "pong:"))
	service, transport, _, _ := startServicePoolPair(t, rpc)

	stream := openBlockingBidi(t, transport)
	awaitClosed(t, started, "the handler to receive its request")

	// This is the branch runPool takes when Dropped reports a new loss. Calling
	// it directly keeps the test deterministic: nats.go offers no way to force
	// its channel to overflow.
	service.abortStreams(errorf(connect.CodeDataLoss, "request inbox pool dropped 1 messages"))
	var res wrapperspb.Int32Value
	if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatalf("Receive after pool drop = %v, want data loss", err)
	}
	awaitClosed(t, done, "the handler to observe cancellation")

	service.mu.Lock()
	poolClosed := service.poolClosed
	service.mu.Unlock()
	if poolClosed {
		t.Fatal("a transient pool drop closed the service to new calls")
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

const (
	servicePoolHoldUnaryProcedure = "/acme.ping.v1.PingService/HoldUnary"
	servicePoolIsolatedProcedure  = "/acme.servicepool.v1.PoolIsolation/Hold"
)

func servicePoolHoldUnarySpec() connect.Spec {
	return connect.Spec{Procedure: servicePoolHoldUnaryProcedure, StreamType: connect.StreamTypeUnary}
}

func servicePoolIsolatedSpec() connect.Spec {
	return connect.Spec{Procedure: servicePoolIsolatedProcedure, StreamType: connect.StreamTypeBidi}
}

// servicePoolHoldFrameMethod consumes the opening request and then keeps the
// handler alive until the call context ends.
func servicePoolHoldFrameMethod(spec connect.Spec, started chan<- int32, done chan<- error) connect.Method {
	return connect.Method{
		Spec: spec,
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.Int32Value
			if err := stream.Receive(&req); err != nil {
				return err
			}
			started <- req.Value
			<-ctx.Done()
			done <- ctx.Err()
			return ctx.Err()
		},
	}
}

// servicePoolHoldUnaryMethod answers its single-message call only once the
// test releases it, so the test can check whether a request-pool drop touches
// a unary call that never used the request pool.
func servicePoolHoldUnaryMethod(started chan<- struct{}, release <-chan struct{}) connect.Method {
	return connect.Method{
		Spec: servicePoolHoldUnarySpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			started <- struct{}{}
			select {
			case <-release:
				return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}
}

// TestServicePoolDropEndsEveryInflightFrameStream pins the server-side blast
// radius of one request-pool drop: every frame stream registered on the
// service ends with DataLoss and its handler is canceled, the unary call that
// does not use the request pool stays intact, and the pool keeps serving new
// calls.
func TestServicePoolDropEndsEveryInflightFrameStream(t *testing.T) {
	t.Parallel()
	started := make(chan int32, 3)
	done := make(chan error, 3)
	unaryStarted := make(chan struct{}, 1)
	releaseUnary := make(chan struct{})
	rpc := connect.NewServer()
	rpc.Register(servicePoolHoldFrameMethod(bidiSpec(), started, done))
	rpc.Register(servicePoolHoldFrameMethod(serverStreamSpec(), started, done))
	rpc.Register(servicePoolHoldFrameMethod(clientStreamSpec(), started, done))
	rpc.Register(servicePoolHoldUnaryMethod(unaryStarted, releaseUnary))
	rpc.Register(echoMethod(testPingProcedure, "pong:"))
	service, transport, _, _ := startServicePoolPair(t, rpc)

	specs := []connect.Spec{bidiSpec(), serverStreamSpec(), clientStreamSpec()}
	streams := make([]connect.ClientStream, 0, len(specs))
	for i, spec := range specs {
		stream, err := transport.NewClientStream(context.Background(), spec)
		if err != nil {
			t.Fatalf("NewClientStream %d: %v", i, err)
		}
		t.Cleanup(func() { _ = stream.Close() })
		if err := stream.Send(&wrapperspb.Int32Value{Value: int32(i + 1)}); err != nil {
			t.Fatalf("Send %d: %v", i, err)
		}
		streams = append(streams, stream)
	}
	seen := make(map[int32]bool, len(specs))
	for len(seen) < len(specs) {
		select {
		case value := <-started:
			seen[value] = true
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d of %d frame handlers started", len(seen), len(specs))
		}
	}
	unaryDone := make(chan error, 1)
	var unaryOut wrapperspb.StringValue
	go func() {
		unaryDone <- connect.NewClient(transport).CallUnary(
			context.Background(), servicePoolHoldUnarySpec(),
			&wrapperspb.StringValue{Value: "stay"}, &unaryOut,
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
	service.abortStreams(errorf(connect.CodeDataLoss, "request inbox pool dropped 1 messages"))

	for i, stream := range streams {
		var res wrapperspb.Int32Value
		if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeDataLoss {
			t.Fatalf("stream %d Receive after pool drop = %v, want data loss", i, err)
		}
	}
	for i := range specs {
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("stream handler %d ended with %v, want context.Canceled", i, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a frame handler did not observe the cancellation")
		}
	}
	eventually(t, 5*time.Second, "aborted frame streams to leave the registries", func() bool {
		return len(service.snapshotStreams()) == 0 && syncMapLen(&service.poolRoutes) == 0
	})
	if got := service.cancelRouteCount(); got != 1 {
		t.Fatalf("unary routes after the frame-stream drop = %d, want the one in-flight unary call", got)
	}

	close(releaseUnary)
	select {
	case err := <-unaryDone:
		if err != nil {
			t.Fatalf("unary call after the frame-stream drop = %v, want success", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the unary call did not finish")
	}
	if unaryOut.Value != "pong:stay" {
		t.Fatalf("unary response after the frame-stream drop = %q, want %q", unaryOut.Value, "pong:stay")
	}
	eventually(t, 5*time.Second, "the unary call to leave the service registries", func() bool {
		return service.cancelRouteCount() == 0
	})
	service.mu.Lock()
	poolClosed := service.poolClosed
	service.mu.Unlock()
	if poolClosed {
		t.Fatal("a transient pool drop closed the service to new calls")
	}
	client := connect.NewClient(transport)
	var out wrapperspb.StringValue
	if err := client.CallUnary(context.Background(), testSpec(),
		&wrapperspb.StringValue{Value: "after"}, &out); err != nil {
		t.Fatalf("CallUnary after pool drop: %v", err)
	}
	if out.Value != "pong:after" {
		t.Fatalf("response after pool drop = %q, want %q", out.Value, "pong:after")
	}
}

// TestServicePoolDropIsIsolatedToService checks that a drop on one service's
// request pool leaves an in-flight call on an independent service and
// connection untouched.
func TestServicePoolDropIsIsolatedToService(t *testing.T) {
	t.Parallel()
	started := make(chan struct{}, 1)
	done := make(chan struct{}, 1)
	release := make(chan struct{})
	rpc := connect.NewServer()
	rpc.Register(blockingBidiMethod(started, done))
	service, transport, _, clientConn := startServicePoolPair(t, rpc)
	url := clientConn.ConnectedUrl()

	isolatedRPC := connect.NewServer()
	isolatedRPC.Register(connect.Method{
		Spec: servicePoolIsolatedSpec(),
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
	isolatedServerConn, err := nats.Connect(url, nats.NoReconnect())
	if err != nil {
		t.Fatalf("second server connect: %v", err)
	}
	t.Cleanup(isolatedServerConn.Close)
	isolatedService, err := Mount(isolatedServerConn, isolatedRPC)
	if err != nil {
		t.Fatalf("Mount on second server connection: %v", err)
	}
	t.Cleanup(func() {
		if err := isolatedService.Shutdown(context.Background()); err != nil {
			t.Errorf("isolated Shutdown: %v", err)
		}
	})
	isolatedClientConn, err := nats.Connect(url, nats.NoReconnect())
	if err != nil {
		t.Fatalf("second client connect: %v", err)
	}
	t.Cleanup(isolatedClientConn.Close)
	isolatedTransport, err := NewTransport(isolatedClientConn)
	if err != nil {
		t.Fatalf("NewTransport on second client connection: %v", err)
	}
	t.Cleanup(func() { _ = isolatedTransport.Close() })

	first := openBlockingBidi(t, transport)
	awaitClosed(t, started, "the first service handler to start")

	isolated, err := isolatedTransport.NewClientStream(context.Background(), servicePoolIsolatedSpec())
	if err != nil {
		t.Fatalf("NewClientStream on the second service: %v", err)
	}
	t.Cleanup(func() { _ = isolated.Close() })
	if err := isolated.Send(&wrapperspb.Int32Value{Value: 9}); err != nil {
		t.Fatalf("Send on the second service: %v", err)
	}
	var echo wrapperspb.Int32Value
	if err := isolated.Receive(&echo); err != nil {
		t.Fatalf("Receive echo on the second service: %v", err)
	}
	if echo.Value != 9 {
		t.Fatalf("echo on the second service = %d, want 9", echo.Value)
	}

	service.abortStreams(errorf(connect.CodeDataLoss, "request inbox pool dropped 1 messages"))
	var res wrapperspb.Int32Value
	if err := first.Receive(&res); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatalf("Receive on the dropped service = %v, want data loss", err)
	}
	awaitClosed(t, done, "the first service handler to observe cancellation")

	close(release)
	if err := isolated.Receive(&res); !errors.Is(err, io.EOF) {
		t.Fatalf("in-flight stream on the other service = %v, want io.EOF", err)
	}
	eventually(t, 5*time.Second, "the isolated service stream to leave its registry", func() bool {
		return len(isolatedService.snapshotStreams()) == 0
	})
}

// TestServiceRunPoolAbortsCallsOnNewDrop drives the service pool's demux with
// a fake drop counter and a frame carrying no route, so the only observable
// effect is the wiring from runPool to abortStreams. This is the server half
// of TestTransportRunPoolAbortsCallsOnNewDropOnce; a rising reading must end
// the live frame stream with DataLoss while leaving the real service open.
func TestServiceRunPoolAbortsCallsOnNewDrop(t *testing.T) {
	t.Parallel()
	started := make(chan struct{})
	done := make(chan struct{})
	rpc := connect.NewServer()
	rpc.Register(blockingBidiMethod(started, done))
	rpc.Register(echoMethod(testPingProcedure, "pong:"))
	service, transport, _, _ := startServicePoolPair(t, rpc)

	stream := openBlockingBidi(t, transport)
	awaitClosed(t, started, "the handler to receive its request")
	live := service.snapshotStreams()
	if len(live) != 1 {
		t.Fatalf("live service streams = %d, want 1", len(live))
	}

	probe := &Service{
		streams:      map[*serverStream]struct{}{live[0]: {}},
		poolFrames:   make(chan *nats.Msg, 2),
		poolGone:     make(chan struct{}),
		poolDone:     make(chan struct{}),
		poolPrefix:   service.poolPrefix,
		cancelRoutes: make(map[string]*serverUnaryCall),
		poolRoutes:   sync.Map{},
	}
	var readings atomic.Int32
	dropped := func() (int, error) {
		readings.Add(1)
		return 1, nil // one lost message, forever
	}
	go probe.runPool(dropped)

	probe.poolFrames <- &nats.Msg{Subject: probe.poolPrefix + "unknown." + inboxRequestSuffix}
	var res wrapperspb.Int32Value
	if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeDataLoss {
		t.Fatalf("Receive after the pool drop = %v, want data loss", err)
	}
	awaitClosed(t, done, "the handler to observe cancellation")

	probe.poolFrames <- &nats.Msg{Subject: probe.poolPrefix + "unknown." + inboxRequestSuffix}
	eventually(t, 5*time.Second, "the second pool message to reach runPool", func() bool {
		return readings.Load() >= 2
	})
	eventually(t, 5*time.Second, "the aborted stream to leave the service registry", func() bool {
		return len(service.snapshotStreams()) == 0
	})
	service.mu.Lock()
	poolClosed := service.poolClosed
	service.mu.Unlock()
	probe.mu.Lock()
	probeClosed := probe.poolClosed
	probe.mu.Unlock()
	if poolClosed || probeClosed {
		t.Fatalf("a transient drop closed the pool: service=%v probe=%v", poolClosed, probeClosed)
	}
	client := connect.NewClient(transport)
	var out wrapperspb.StringValue
	if err := client.CallUnary(context.Background(), testSpec(),
		&wrapperspb.StringValue{Value: "hi"}, &out); err != nil {
		t.Fatalf("CallUnary after the probe drop: %v", err)
	}
	if out.Value != "pong:hi" {
		t.Fatalf("response = %q, want %q", out.Value, "pong:hi")
	}

	close(probe.poolGone)
	<-probe.poolDone
}
