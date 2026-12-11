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
	"net"
	"net/url"
	"strconv"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats-server/v2/server"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// reservePort returns a loopback port that is free at the moment of the call.
// The hub must know its leaf-node port before it starts, and nats-server does
// not expose the bound leaf port afterwards, so the port is probed and released
// first. The window is microseconds and the test does not run in parallel; a
// loss would fail the hub's readiness check rather than flake silently.
func reservePort(t *testing.T) int {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve a leaf-node port: %v", err)
	}
	tcpAddr, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("reserved listener address %T is not TCP", listener.Addr())
	}
	port := tcpAddr.Port
	if err := listener.Close(); err != nil {
		t.Fatalf("release the reserved port: %v", err)
	}
	return port
}

// TestLeafNodeCrossesInterestAndStreams starts a hub and a leaf node in the
// same process and runs a service on the hub with the client connected to the
// leaf. It covers the part of the P16-H matrix a route-only cluster cannot:
// interest from the hub must cross the leaf link before the first publish, and
// a bidi stream must keep both directions working across two servers. The test
// runs in the normal suite; unlike the WAN job it needs no delay and no second
// host.
func TestLeafNodeCrossesInterestAndStreams(t *testing.T) {
	leafPort := reservePort(t)
	hubConn, hub := natstest.RunServerWithOptions(t, func(opts *server.Options) {
		opts.LeafNode.Host = "127.0.0.1"
		opts.LeafNode.Port = leafPort
	})
	leafConn, leaf := natstest.RunServerWithOptions(t, func(opts *server.Options) {
		opts.LeafNode.Remotes = []*server.RemoteLeafOpts{{
			URLs: []*url.URL{{
				Scheme: "nats-leaf",
				Host:   net.JoinHostPort("127.0.0.1", strconv.Itoa(leafPort)),
			}},
		}}
		opts.LeafNode.ReconnectInterval = 50 * time.Millisecond
	})
	eventually(t, 15*time.Second, "the hub to accept the leaf connection", func() bool {
		return hub.NumLeafNodes() > 0 && leaf.NumLeafNodes() > 0
	})

	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	server.Register(connect.Method{
		Spec:    bidiSpec(),
		Handler: bidiEchoHandler,
	})
	if _, err := Mount(hubConn, server); err != nil {
		t.Fatalf("Mount: %v", err)
	}
	transport, err := NewTransport(leafConn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	client := connect.NewClient(transport)

	// Interest needs one leaf-link round trip, so retry the first call instead
	// of treating the propagation window as a failure.
	if d := awaitService(t, 15*time.Second, func(ctx context.Context) error {
		var res wrapperspb.StringValue
		return client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "ping"}, &res)
	}); d > 0 {
		t.Logf("leaf interest ready after %s", d)
	}
	var res wrapperspb.StringValue
	if err := client.CallUnary(context.Background(), testSpec(),
		&wrapperspb.StringValue{Value: "ping"}, &res); err != nil {
		t.Fatalf("CallUnary across the leaf link: %v", err)
	}
	if res.Value != "pong:ping" {
		t.Fatalf("response = %q, want pong:ping", res.Value)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stream, err := client.CallClientStream(ctx, bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream across the leaf link: %v", err)
	}
	for i := int32(1); i <= 5; i++ {
		if err := stream.Send(&wrapperspb.Int32Value{Value: i}); err != nil {
			t.Fatalf("Send %d across the leaf link: %v", i, err)
		}
		var echo wrapperspb.Int32Value
		if err := stream.Receive(&echo); err != nil {
			t.Fatalf("Receive %d across the leaf link: %v", i, err)
		}
		if echo.Value != i {
			t.Fatalf("echo %d = %d", i, echo.Value)
		}
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	var end wrapperspb.Int32Value
	if err := stream.Receive(&end); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive after CloseSend = %v, want io.EOF", err)
	}
}
