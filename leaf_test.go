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

// startACLLeafHub starts an in-process hub with the ACL account and a leafnode
// listener. The leaf link authenticates as its own user, so the hub exercises
// real account permissions on the data path while the leaf node carries the
// caller side.
func startACLLeafHub(t *testing.T, leafPort int, users map[string]*server.Permissions) *server.Server {
	t.Helper()
	app := server.NewAccount("APP")
	opts := &server.Options{
		Host:     "127.0.0.1",
		Port:     -1,
		NoLog:    true,
		NoSigs:   true,
		Accounts: []*server.Account{app},
	}
	opts.LeafNode.Host = "127.0.0.1"
	opts.LeafNode.Port = leafPort
	for name, permissions := range users {
		opts.Users = append(opts.Users, &server.User{
			Username:    name,
			Password:    aclPassword,
			Account:     app,
			Permissions: permissions,
		})
	}
	srv, err := server.NewServer(opts)
	if err != nil {
		t.Fatalf("new ACL leaf hub: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		srv.Shutdown()
		t.Fatal("ACL leaf hub did not become ready")
	}
	t.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	})
	return srv
}

// startACLLeafNode starts an in-process leaf server whose only local user is
// the restricted ACL client. It dials the hub as acl-leaf and keeps its global
// account mapped to the hub's APP account.
func startACLLeafNode(t *testing.T, leafPort int, clientPermissions *server.Permissions) *server.Server {
	t.Helper()
	opts := &server.Options{
		Host:   "127.0.0.1",
		Port:   -1,
		NoLog:  true,
		NoSigs: true,
		Users: []*server.User{{
			Username:    "acl-client",
			Password:    aclPassword,
			Permissions: clientPermissions,
		}},
	}
	opts.LeafNode.Remotes = []*server.RemoteLeafOpts{{
		URLs: []*url.URL{{
			Scheme: "nats-leaf",
			User:   url.UserPassword("acl-leaf", aclPassword),
			Host:   net.JoinHostPort("127.0.0.1", strconv.Itoa(leafPort)),
		}},
	}}
	opts.LeafNode.ReconnectInterval = 50 * time.Millisecond
	srv, err := server.NewServer(opts)
	if err != nil {
		t.Fatalf("new ACL leaf node: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		srv.Shutdown()
		t.Fatal("ACL leaf node did not become ready")
	}
	t.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	})
	return srv
}

// TestLeafNodeCarriesACLPermissions combines the two deployment prerequisites
// that are tested separately above: the narrowed per-user publish/subscribe
// matrix and a real leaf link. A service mounted on the ACL hub must serve a
// restricted client connected to the leaf for every RPC shape without a
// permission violation on either connection.
func TestLeafNodeCarriesACLPermissions(t *testing.T) {
	leafPort := reservePort(t)
	hub := startACLLeafHub(t, leafPort, map[string]*server.Permissions{
		"acl-service": aclServicePermissions,
		"acl-leaf":    aclPermissions([]string{">"}, []string{">"}),
	})
	leaf := startACLLeafNode(t, leafPort, aclClientPermissions)
	eventually(t, 15*time.Second, "the hub to accept the ACL leaf connection", func() bool {
		return hub.NumLeafNodes() > 0 && leaf.NumLeafNodes() > 0
	})

	serviceConn, serviceViolations := aclConnect(t, hub, "acl-service")
	clientConn, clientViolations := aclConnect(t, leaf, "acl-client")
	options := []Option{
		WithSubjectPrefix(aclSubjectPrefix),
		WithInboxPrefix(aclInboxPrefix),
	}
	service, err := Mount(serviceConn, aclServer(), options...)
	if err != nil {
		t.Fatalf("Mount on the ACL hub: %v", err)
	}
	t.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	transport, err := NewTransport(clientConn, options...)
	if err != nil {
		t.Fatalf("NewTransport on the ACL leaf: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	client := connect.NewClient(transport)

	// Interest needs one leaf-link round trip, so retry the first call instead
	// of treating the propagation window as a failure.
	if d := awaitService(t, 15*time.Second, func(ctx context.Context) error {
		var res wrapperspb.StringValue
		return client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "ping"}, &res)
	}); d > 0 {
		t.Logf("ACL leaf interest ready after %s", d)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var unary wrapperspb.StringValue
	if err := client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "ping"}, &unary); err != nil {
		t.Fatalf("CallUnary across the ACL leaf: %v", err)
	}
	if unary.Value != "pong:ping" {
		t.Fatalf("unary response = %q, want pong:ping", unary.Value)
	}

	serverStream, err := client.CallServerStream(ctx, serverStreamSpec(), &wrapperspb.Int32Value{Value: 3})
	if err != nil {
		t.Fatalf("CallServerStream across the ACL leaf: %v", err)
	}
	for i := int32(0); i < 3; i++ {
		var msg wrapperspb.Int32Value
		if err := serverStream.Receive(&msg); err != nil {
			t.Fatalf("server stream Receive %d: %v", i, err)
		}
		if msg.Value != i {
			t.Fatalf("server stream message %d = %d, want %d", i, msg.Value, i)
		}
	}
	var end wrapperspb.Int32Value
	if err := serverStream.Receive(&end); !errors.Is(err, io.EOF) {
		t.Fatalf("server stream end = %v, want io.EOF", err)
	}
	if err := serverStream.Close(); err != nil {
		t.Errorf("server stream Close: %v", err)
	}

	clientStream, err := client.CallClientStream(ctx, clientStreamSpec())
	if err != nil {
		t.Fatalf("CallClientStream across the ACL leaf: %v", err)
	}
	for i := int32(1); i <= 3; i++ {
		if err := clientStream.Send(&wrapperspb.Int32Value{Value: i}); err != nil {
			t.Fatalf("client stream Send %d: %v", i, err)
		}
	}
	if err := clientStream.CloseSend(); err != nil {
		t.Fatalf("client stream CloseSend: %v", err)
	}
	var sum wrapperspb.Int32Value
	if err := clientStream.Receive(&sum); err != nil {
		t.Fatalf("client stream Receive: %v", err)
	}
	if sum.Value != 6 {
		t.Fatalf("client stream sum = %d, want 6", sum.Value)
	}
	if err := clientStream.Close(); err != nil {
		t.Errorf("client stream Close: %v", err)
	}

	bidi, err := client.CallClientStream(ctx, bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream bidi across the ACL leaf: %v", err)
	}
	var wantSum int32
	for _, value := range []int32{1, 2, 3} {
		if err := bidi.Send(&wrapperspb.Int32Value{Value: value}); err != nil {
			t.Fatalf("bidi Send %d across the ACL leaf: %v", value, err)
		}
		wantSum += value
		var got wrapperspb.Int32Value
		if err := bidi.Receive(&got); err != nil {
			t.Fatalf("bidi Receive %d across the ACL leaf: %v", value, err)
		}
		if got.Value != wantSum {
			t.Fatalf("bidi sum after %d = %d, want %d", value, got.Value, wantSum)
		}
	}
	if err := bidi.CloseSend(); err != nil {
		t.Fatalf("bidi CloseSend across the ACL leaf: %v", err)
	}
	if err := bidi.Receive(&end); !errors.Is(err, io.EOF) {
		t.Fatalf("bidi end = %v, want io.EOF", err)
	}
	if err := bidi.Close(); err != nil {
		t.Errorf("bidi Close: %v", err)
	}

	// Cancel is the last permissioned direction: the client must publish to
	// the server's _cancel subtree across the leaf link.
	slowCtx, cancelSlow := context.WithTimeout(ctx, 15*time.Second)
	defer cancelSlow()
	slowSpec := connect.Spec{Procedure: aclSlowProcedure, StreamType: connect.StreamTypeServer}
	slow, err := client.CallServerStream(slowCtx, slowSpec, &wrapperspb.Int32Value{Value: 0})
	if err != nil {
		t.Fatalf("CallServerStream slow across the ACL leaf: %v", err)
	}
	if err := slow.Close(); err != nil {
		t.Errorf("slow Close: %v", err)
	}
	cancelSlow()

	assertNoPermissionViolation(t, "service", serviceViolations)
	assertNoPermissionViolation(t, "client", clientViolations)
}
