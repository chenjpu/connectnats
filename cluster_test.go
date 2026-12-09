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
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// mountInstance mounts one service instance on its own NATS connection and
// returns the counter the handler increments. Each instance owns a separate
// connect.Server because the handler closure captures the instance identity.
// Options are applied to the mount; the default queue group is used when none
// is given.
func mountInstance(
	t *testing.T,
	serverURL string,
	newMethod func(hits *atomic.Int64) connect.Method,
	options ...Option,
) *atomic.Int64 {
	t.Helper()
	hits := new(atomic.Int64)
	conn, err := nats.Connect(serverURL)
	if err != nil {
		t.Fatalf("connect instance: %v", err)
	}
	server := connect.NewServer()
	server.Register(newMethod(hits))
	service, err := Mount(conn, server, options...)
	if err != nil {
		conn.Close()
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() {
		_ = service.Shutdown(context.Background())
		conn.Close()
	})
	return hits
}

// TestQueueGroupBalancesUnaryCalls mounts two instances in the same queue group
// and checks that 1000 unary calls all succeed and are spread across both. With
// the default random queue delivery, landing all 1000 on one instance has
// probability 2^-1000, so the test does not depend on a particular split.
func TestQueueGroupBalancesUnaryCalls(t *testing.T) {
	t.Parallel()
	_, srv := natstest.RunServer(t)
	instances := []*atomic.Int64{
		mountInstance(t, srv.ClientURL(), func(hits *atomic.Int64) connect.Method {
			return connect.Method{
				Spec: testSpec(),
				Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
					hits.Add(1)
					var req wrapperspb.StringValue
					if err := stream.Receive(&req); err != nil {
						return err
					}
					return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
				},
			}
		}),
		mountInstance(t, srv.ClientURL(), func(hits *atomic.Int64) connect.Method {
			return connect.Method{
				Spec: testSpec(),
				Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
					hits.Add(1)
					var req wrapperspb.StringValue
					if err := stream.Receive(&req); err != nil {
						return err
					}
					return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
				},
			}
		}),
	}

	clientConn, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	t.Cleanup(clientConn.Close)
	transport, err := NewTransport(clientConn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	client := connect.NewClient(transport)

	const calls = 1000
	for i := 0; i < calls; i++ {
		var res wrapperspb.StringValue
		if err := client.CallUnary(
			context.Background(),
			testSpec(),
			&wrapperspb.StringValue{Value: "hi"},
			&res,
		); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
		if res.Value != "pong:hi" {
			t.Fatalf("call %d response = %q, want pong:hi", i, res.Value)
		}
	}

	total := instances[0].Load() + instances[1].Load()
	if total != calls {
		t.Errorf("handled %d calls, want %d", total, calls)
	}
	for i, hits := range instances {
		if hits.Load() == 0 {
			t.Errorf("instance %d handled no calls: queue group did not load-balance", i)
		}
	}
}

// TestQueueGroupPinsBidiToAcceptedInstance checks the other half of the queue
// group contract: only the open frame is load-balanced, so one bidi call stays
// on the instance that accepted it for its whole lifetime.
func TestQueueGroupPinsBidiToAcceptedInstance(t *testing.T) {
	t.Parallel()
	_, srv := natstest.RunServer(t)
	cumSum := func(hits *atomic.Int64) connect.Method {
		return connect.Method{
			Spec: bidiSpec(),
			Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				hits.Add(1)
				var sum int32
				for {
					var req wrapperspb.Int32Value
					err := stream.Receive(&req)
					if errors.Is(err, io.EOF) {
						return nil
					}
					if err != nil {
						return err
					}
					sum += req.Value
					if err := stream.Send(&wrapperspb.Int32Value{Value: sum}); err != nil {
						return err
					}
				}
			},
		}
	}
	instances := []*atomic.Int64{
		mountInstance(t, srv.ClientURL(), cumSum),
		mountInstance(t, srv.ClientURL(), cumSum),
	}

	clientConn, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	t.Cleanup(clientConn.Close)
	transport, err := NewTransport(clientConn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	stream, err := connect.NewClient(transport).CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })

	for i := int32(1); i <= 5; i++ {
		if err := stream.Send(&wrapperspb.Int32Value{Value: i}); err != nil {
			t.Fatalf("Send(%d): %v", i, err)
		}
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	for want := int32(1); want <= 5; want++ {
		var res wrapperspb.Int32Value
		if err := stream.Receive(&res); err != nil {
			t.Fatalf("Receive: %v", err)
		}
		if res.Value != want*(want+1)/2 {
			t.Fatalf("response = %d, want %d", res.Value, want*(want+1)/2)
		}
	}
	var end wrapperspb.Int32Value
	if err := stream.Receive(&end); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive after the responses = %v, want io.EOF", err)
	}

	if got := instances[0].Load() + instances[1].Load(); got != 1 {
		t.Errorf("the call was handled by %d instances, want 1", got)
	}
	for i, hits := range instances {
		if hits.Load() > 1 {
			t.Errorf("instance %d started %d handlers for one call", i, hits.Load())
		}
	}
}

// TestDistinctQueueGroupsEachReceiveTheCall pins the other half of the
// documented queue-group contract: instances in different groups share
// nothing, so one unary request runs on each of them. The group identity only
// means something on the subscription, so this also proves WithQueueGroup
// reaches the wire instead of stopping at ServerInfo.
func TestDistinctQueueGroupsEachReceiveTheCall(t *testing.T) {
	t.Parallel()
	_, srv := natstest.RunServer(t)
	echo := func(hits *atomic.Int64) connect.Method {
		return connect.Method{
			Spec: testSpec(),
			Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
				hits.Add(1)
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
				return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
			},
		}
	}
	instances := []*atomic.Int64{
		mountInstance(t, srv.ClientURL(), echo, WithQueueGroup("group-a")),
		mountInstance(t, srv.ClientURL(), echo, WithQueueGroup("group-b")),
	}

	clientConn, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	t.Cleanup(clientConn.Close)
	transport, err := NewTransport(clientConn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	var res wrapperspb.StringValue
	err = connect.NewClient(transport).CallUnary(
		context.Background(),
		testSpec(),
		&wrapperspb.StringValue{Value: "hi"},
		&res,
	)
	if err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	if res.Value != "pong:hi" {
		t.Errorf("response = %q, want %q", res.Value, "pong:hi")
	}
	eventually(t, 5*time.Second, "both group members to run the call", func() bool {
		return instances[0].Load() == 1 && instances[1].Load() == 1
	})
}
