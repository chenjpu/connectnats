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
	"os"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// wanEnv gates the WAN and partition tests. They pass a NATS connection through
// a delay/cut proxy, so they are worth a nightly run but make the default suite
// slower and more timing-sensitive than it needs to be. The nightly workflow
// sets it; a manual run is `CONNECTNATS_WAN=1 go test -race -run 'WAN|Partition' .`.
const wanEnv = "CONNECTNATS_WAN"

// requireWAN skips the test unless the emulated-WAN gate is on.
func requireWAN(t *testing.T) {
	t.Helper()
	if os.Getenv(wanEnv) != "1" {
		t.Skipf("set %s=1 to run the WAN and partition tests", wanEnv)
	}
}

// dialThroughProxy connects to a proxy URL with reconnect enabled, so a cut can
// be restored inside the same test. The wait is short because the test, not the
// client, decides how long it is willing to wait for recovery.
func dialThroughProxy(t *testing.T, url string) *nats.Conn {
	t.Helper()
	conn, err := nats.Connect(url,
		nats.Name("connectnats-wan-test"),
		nats.Timeout(10*time.Second),
		nats.ReconnectWait(100*time.Millisecond),
		nats.MaxReconnects(-1),
	)
	if err != nil {
		t.Fatalf("connect through proxy %s: %v", url, err)
	}
	t.Cleanup(conn.Close)
	return conn
}

// TestWANLatencyKeepsCallsCorrect runs both shapes over a 40 ms round trip: a
// unary call proves the request/response pair is not sensitive to latency, a
// one-message window forces a credit round trip per streamed response, and a
// bidi exchange crosses the latency twice per message. The assertions are
// correctness and a lower bound on the observed delay, never an upper bound:
// the point is that flow control and wake-ups still work when every hop is
// asynchronous, not that a specific machine is fast.
func TestWANLatencyKeepsCallsCorrect(t *testing.T) {
	requireWAN(t)
	serverConn, srv := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.Int32Value
			if err := stream.Receive(&req); err != nil {
				return err
			}
			for i := int32(0); i < req.Value; i++ {
				if err := stream.Send(&wrapperspb.Int32Value{Value: i}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	server.Register(connect.Method{
		Spec:    bidiSpec(),
		Handler: bidiEchoHandler,
	})
	if _, err := Mount(serverConn, server, WithWindow(1)); err != nil {
		t.Fatalf("Mount: %v", err)
	}

	proxy := natstest.NewProxy(t, srv.ClientURL())
	proxy.SetLatency(natstest.WANDelay)
	transport, err := NewTransport(dialThroughProxy(t, proxy.URL()), WithWindow(1))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	client := connect.NewClient(transport)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	start := time.Now()
	var res wrapperspb.StringValue
	if err := client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "ping"}, &res); err != nil {
		t.Fatalf("CallUnary over %v RTT: %v", 2*natstest.WANDelay, err)
	}
	if res.Value != "pong:ping" {
		t.Fatalf("response = %q, want pong:ping", res.Value)
	}
	if elapsed := time.Since(start); elapsed < natstest.WANDelay {
		t.Fatalf("one unary call took %v, want at least the injected %v", elapsed, natstest.WANDelay)
	}

	stream, err := client.CallServerStream(ctx, serverStreamSpec(), &wrapperspb.Int32Value{Value: 20})
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	for want := int32(0); want < 20; want++ {
		var msg wrapperspb.Int32Value
		if err := stream.Receive(&msg); err != nil {
			t.Fatalf("Receive %d over the delayed link: %v", want, err)
		}
		if msg.Value != want {
			t.Fatalf("message %d = %d, want %d", want, msg.Value, want)
		}
	}
	var end wrapperspb.Int32Value
	if err := stream.Receive(&end); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive after the last message = %v, want io.EOF", err)
	}

	bidi, err := client.CallClientStream(ctx, bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	for i := int32(1); i <= 10; i++ {
		if err := bidi.Send(&wrapperspb.Int32Value{Value: i}); err != nil {
			t.Fatalf("bidi Send %d: %v", i, err)
		}
		var echo wrapperspb.Int32Value
		if err := bidi.Receive(&echo); err != nil {
			t.Fatalf("bidi Receive %d: %v", i, err)
		}
		if echo.Value != i {
			t.Fatalf("bidi echo %d = %d", i, echo.Value)
		}
	}
	if err := bidi.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	if err := bidi.Receive(&end); !errors.Is(err, io.EOF) {
		t.Fatalf("bidi Receive after CloseSend = %v, want io.EOF", err)
	}
}

// TestPartitionEndsInflightCallAndRecovers cuts the client's link while a unary
// handler is running, then restores it. The contract under test is bounded
// failure, not a specific code: the call must end (no goroutine stuck on a
// socket that will never answer), the route must be released, and a new call
// must work once the link is back without restarting the transport. The bound
// comes from the caller's deadline: a silently cut TCP connection is not
// detected faster than the NATS keepalive, so this test does not claim
// transport-level detection.
func TestPartitionEndsInflightCallAndRecovers(t *testing.T) {
	requireWAN(t)
	blockProcedure := "/bench.wan.v1.Block/Hold"
	blockSpec := connect.Spec{Procedure: blockProcedure, StreamType: connect.StreamTypeUnary}
	started := make(chan struct{}, 1)
	release := make(chan struct{})

	serverConn, srv := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	server.Register(connect.Method{
		Spec: blockSpec,
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			select {
			case started <- struct{}{}:
			default:
			}
			select {
			case <-release:
				return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	})
	if _, err := Mount(serverConn, server); err != nil {
		t.Fatalf("Mount: %v", err)
	}

	proxy := natstest.NewProxy(t, srv.ClientURL())
	transport, err := NewTransport(dialThroughProxy(t, proxy.URL()))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	client := connect.NewClient(transport)

	var warm wrapperspb.StringValue
	if err := client.CallUnary(context.Background(), testSpec(),
		&wrapperspb.StringValue{Value: "ping"}, &warm); err != nil {
		t.Fatalf("warm-up CallUnary: %v", err)
	}

	callCtx, callCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer callCancel()
	callErr := make(chan error, 1)
	go func() {
		var res wrapperspb.StringValue
		callErr <- client.CallUnary(callCtx, blockSpec, &wrapperspb.StringValue{Value: "hold"}, &res)
	}()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("the blocking handler never started")
	}

	proxy.Cut()
	select {
	case err := <-callErr:
		if err == nil {
			t.Fatal("the in-flight call succeeded across a cut link")
		}
		t.Logf("in-flight call ended with %v (code %v)", err, connect.CodeOf(err))
	case <-time.After(6 * time.Second):
		t.Fatal("the in-flight call did not end after the link was cut")
	}
	close(release)
	eventually(t, 5*time.Second, "the route of the failed call to be released", func() bool {
		return transport.routeCount() == 0
	})

	proxy.Restore()
	deadline := time.Now().Add(20 * time.Second)
	var lastErr error
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		var res wrapperspb.StringValue
		err := client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "ping"}, &res)
		cancel()
		if err == nil && res.Value == "pong:ping" {
			break
		}
		lastErr = err
		if time.Now().After(deadline) {
			t.Fatalf("the transport did not recover after the link was restored: %v", lastErr)
		}
		time.Sleep(100 * time.Millisecond)
	}
	eventually(t, 5*time.Second, "the route of the recovery call to be released", func() bool {
		return transport.routeCount() == 0
	})
}
