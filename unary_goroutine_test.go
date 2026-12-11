package connectnats

import (
	"context"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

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
