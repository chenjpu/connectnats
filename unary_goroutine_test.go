package connectnats

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestUnaryInFlightGoroutines pins the goroutine cost of a call that is simply
// waiting for its response. The client must not own a goroutine per in-flight
// call: watching the context is the runtime's job, and a per-call watcher is
// invisible until a process holds thousands of calls open.
//
// Each call contributes two goroutines in this shape: the caller blocked in
// CallUnary and the server's handler. A third one is a watcher, which is what
// this budget exists to catch. The slack absorbs scheduler noise, not a whole
// extra goroutine per call.
func TestUnaryInFlightGoroutines(t *testing.T) {
	const calls = 32
	entered := make(chan struct{}, calls)
	release := make(chan struct{})
	var served atomic.Int32
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			served.Add(1)
			entered <- struct{}{}
			<-release
			return stream.Send(&wrapperspb.StringValue{Value: req.Value})
		},
	})
	transport := startService(t, server)
	client := connect.NewClient(transport)

	before := runtime.NumGoroutine()
	var wg sync.WaitGroup
	wg.Add(calls)
	for i := 0; i < calls; i++ {
		go func() {
			defer wg.Done()
			var res wrapperspb.StringValue
			if err := client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "ping"}, &res); err != nil {
				t.Errorf("CallUnary: %v", err)
			}
		}()
	}
	for i := 0; i < calls; i++ {
		<-entered
	}
	inFlight := runtime.NumGoroutine() - before
	// Release the handlers before asserting: a failed budget must not leave the
	// service Shutdown waiting on a handler that never returns.
	close(release)
	wg.Wait()

	if served.Load() != calls {
		t.Fatalf("served %d calls, want %d", served.Load(), calls)
	}
	// Two per call is the floor in this harness; anything above it is a watcher
	// or a leaked goroutine. Logged so a change in the floor is visible when the
	// budget is re-derived rather than silently passing under the slack.
	t.Logf("%d in-flight calls added %d goroutines", calls, inFlight)
	if limit := 2*calls + calls/4; inFlight > limit {
		t.Fatalf("%d in-flight calls added %d goroutines, want at most %d (caller + handler per call)",
			calls, inFlight, limit)
	}
}

// TestShortUnaryBurstRetiresResources runs a burst of short unary calls whose
// contexts are cancellable, so every call takes the context.AfterFunc path, and
// checks that nothing scales with the finished calls: registries drain, the
// goroutine count returns to its pre-burst level, and live heap does not grow
// by a per-call residue.
func TestShortUnaryBurstRetiresResources(t *testing.T) {
	const (
		workers   = 32
		perWorker = 100
	)
	rpc := connect.NewServer()
	rpc.Register(echoMethod(testPingProcedure, "pong:"))
	service, transport, _, _ := startServicePoolPair(t, rpc)
	client := connect.NewClient(transport)

	// Warm up the pool subscriptions, codec and registry paths before sampling.
	for i := 0; i < workers; i++ {
		var out wrapperspb.StringValue
		if err := client.CallUnary(context.Background(), testSpec(),
			&wrapperspb.StringValue{Value: "warm"}, &out); err != nil {
			t.Fatalf("warm CallUnary: %v", err)
		}
	}
	if got := transport.SubscriptionCount(); got == 0 {
		t.Fatal("the transport pool subscription is missing")
	}
	before := sampleSoakResources()

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				var out wrapperspb.StringValue
				err := client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "ping"}, &out)
				cancel()
				if err != nil {
					t.Errorf("short CallUnary: %v", err)
					return
				}
				if out.Value != "pong:ping" {
					t.Errorf("response = %q, want pong:ping", out.Value)
					return
				}
			}
		}()
	}
	wg.Wait()

	eventually(t, 5*time.Second, "the short unary burst to retire its registries and goroutines", func() bool {
		return len(service.snapshotUnaryCalls()) == 0 &&
			service.cancelRouteCount() == 0 &&
			len(service.snapshotStreams()) == 0 &&
			syncMapLen(&service.poolRoutes) == 0 &&
			transportLiveStreams(transport) == 0 &&
			transport.routeCount() == 0 &&
			runtime.NumGoroutine() <= before.goroutines+4
	})
	after := sampleSoakResources()
	t.Logf("%d short unary calls: goroutines %d -> %d, heap %d -> %d bytes",
		workers*perWorker, before.goroutines, after.goroutines, before.heapBytes, after.heapBytes)
	if after.goroutines > before.goroutines+4 {
		t.Fatalf("goroutines after the burst = %d, want at most %d", after.goroutines, before.goroutines+4)
	}
	if after.heapBytes > before.heapBytes+(8<<20) {
		t.Fatalf("live heap after the burst = %d bytes, want at most %d",
			after.heapBytes, before.heapBytes+(8<<20))
	}
}
