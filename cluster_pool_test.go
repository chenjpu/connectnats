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
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nuid"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// clusterURLs2 returns the two seed URLs needed for a cross-node test, or
// skips. A single-node deployment cannot exercise route interest propagation.
func clusterURLs2(t *testing.T) (string, string) {
	t.Helper()
	urls := clusterURLs(t)
	if len(urls) < 2 {
		if clusterRequired() {
			t.Fatalf("%s is set but %s lists %d URL; a cross-node test needs at least two", requireClusterEnv, clusterURLEnv, len(urls))
		}
		t.Skipf("%s needs at least two URLs for a cross-node test", clusterURLEnv)
	}
	return urls[0], urls[1]
}

// TestClusterPoolCrossNodeUnary is the Q5b acceptance gate for a real cluster:
// 5000 unary calls across two nodes must all complete, so no ready frame is
// lost to the queue-group/route interest wake-up.
func TestClusterPoolCrossNodeUnary(t *testing.T) {
	serverURL, clientURL := clusterURLs2(t)
	pair := newClusterPair(t, clientURL, serverURL, "pool-cross-node-unary")

	// Wait until the service is reachable before counting calls, so the first
	// publish cannot lose the route interest propagation race and turn this into
	// a test of NATS subscription timing.
	if d := awaitService(t, 10*time.Second, func(ctx context.Context) error {
		var res wrapperspb.StringValue
		return pair.client.CallUnary(ctx, pair.spec(),
			&wrapperspb.StringValue{Value: "ready"}, &res)
	}); d > 0 {
		t.Logf("service interest ready after %s", d)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var res wrapperspb.StringValue
	const calls = 5000
	for i := 0; i < calls; i++ {
		if err := pair.client.CallUnary(ctx, pair.spec(),
			&wrapperspb.StringValue{Value: "hi"}, &res); err != nil {
			t.Fatalf("call %d of %d across nodes: %v", i+1, calls, err)
		}
	}
	if res.Value != "pong:hi" {
		t.Fatalf("response = %q, want %q", res.Value, "pong:hi")
	}
}

// TestClusterPoolLowSubscriptionLimit is the Q5b low-limit acceptance case on a
// real cluster: the nightly cluster job caps every client connection at 64
// subscriptions and checks that through /varz, so a green run here proves the
// pooled server needs a constant number of subscriptions. An unpooled server
// would need one request-inbox subscription per call and start failing at the
// limit long before 200 concurrent calls finish.
func TestClusterPoolLowSubscriptionLimit(t *testing.T) {
	serverURL, clientURL := clusterURLs2(t)
	const calls = 200

	pair := newClusterPair(t, clientURL, serverURL, "pool-low-subs")
	baseline := pair.serverConn.NumSubscriptions()

	// One successful call first. A freshly mounted service has a new subject
	// whose interest needs one route round trip to reach the node the client
	// publishes to; until then nats-server answers 503, which this package maps
	// to Unavailable. Readiness is bounded and retried, so a burst that starts
	// after this point is a property of the pool rather than of the propagation
	// window. Firing immediately and retrying the burst would hide the window
	// without proving anything.
	if d := awaitService(t, 10*time.Second, func(ctx context.Context) error {
		var res wrapperspb.StringValue
		return pair.client.CallUnary(ctx, pair.spec(),
			&wrapperspb.StringValue{Value: "ready"}, &res)
	}); d > 0 {
		t.Logf("service interest ready after %s", d)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	var wg sync.WaitGroup
	errs := make(chan error, calls)
	for i := 0; i < calls; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var res wrapperspb.StringValue
			if err := pair.client.CallUnary(ctx, pair.spec(),
				&wrapperspb.StringValue{Value: "hi"}, &res); err != nil {
				errs <- err
				return
			}
			if res.Value != "pong:hi" {
				errs <- fmt.Errorf("response = %q, want %q", res.Value, "pong:hi")
				return
			}
			errs <- nil
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("CallUnary: %v", err)
		}
	}
	if got := pair.serverConn.NumSubscriptions(); got != baseline {
		t.Fatalf("subscriptions after %d calls = %d, want %d", calls, got, baseline)
	}
}

// newClusterBlockingPair mounts a unary service whose handler reports that it
// started and then waits for release. It lets a test hold many calls in flight
// long enough to count subscriptions at the service instance.
func newClusterBlockingPair(
	t *testing.T,
	clientURL, serverURL string,
	started chan<- struct{},
	release <-chan struct{},
) (*connect.Client, *nats.Conn, connect.Spec) {
	t.Helper()
	clientConn := clusterDial(t, clientURL, "client-pool-footprint")
	serverConn := clusterDial(t, serverURL, "server-pool-footprint")

	prefix := "bench.q5b." + strings.ToLower(nuid.Next()[:10])
	procedure := "/bench.q5b.v1.PingService/Ping"
	spec := connect.Spec{Procedure: procedure, StreamType: connect.StreamTypeUnary}
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: spec,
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
	})
	service, err := Mount(serverConn, server, WithSubjectPrefix(prefix))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() {
		_ = service.Shutdown(context.Background())
	})
	transport, err := NewTransport(clientConn, WithSubjectPrefix(prefix))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	return connect.NewClient(transport), serverConn, spec
}

// TestClusterPoolFootprintAcrossNodes pins the other half of the Q5b gate:
// hundreds of in-flight cross-node calls add no subscription on the service
// instance. The unpooled server would need one reqInbox subscription per call
// and would hit max_subscriptions long before this count.
func TestClusterPoolFootprintAcrossNodes(t *testing.T) {
	serverURL, clientURL := clusterURLs2(t)
	const calls = 512
	started := make(chan struct{}, calls)
	release := make(chan struct{})
	client, serverConn, spec := newClusterBlockingPair(t, clientURL, serverURL, started, release)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	baseline := serverConn.NumSubscriptions()
	errs := make(chan error, calls)
	var wg sync.WaitGroup
	call := func() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var res wrapperspb.StringValue
			errs <- client.CallUnary(ctx, spec,
				&wrapperspb.StringValue{Value: "hi"}, &res)
		}()
	}

	// Burn calls until one handler actually starts. A freshly mounted service
	// has a new subject whose interest needs one route round trip to reach the
	// node the client publishes to; until then nats-server answers 503, which
	// this package maps to Unavailable. The call that reaches the handler is
	// kept in flight, so the burst below still holds `calls` handlers and the
	// subscription assertion is unchanged.
	deadline := time.Now().Add(10 * time.Second)
	for attempt := 1; ; attempt++ {
		call()
		select {
		case <-started:
		case err := <-errs:
			if connect.CodeOf(err) != connect.CodeUnavailable {
				t.Fatalf("readiness probe attempt %d: %v", attempt, err)
			}
			if time.Now().After(deadline) {
				t.Fatalf("service not reachable within 10s (%d attempts): %v", attempt, err)
			}
			time.Sleep(20 * time.Millisecond)
			continue
		}
		break
	}

	for i := 1; i < calls; i++ {
		call()
	}
	for i := 1; i < calls; i++ {
		select {
		case <-started:
		case <-time.After(time.Minute):
			t.Fatalf("only %d of %d handlers started", i+1, calls)
		}
	}
	if got := serverConn.NumSubscriptions(); got != baseline {
		t.Fatalf("subscriptions with %d calls in flight = %d, want %d",
			calls, got, baseline)
	}
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("CallUnary: %v", err)
		}
	}
}
