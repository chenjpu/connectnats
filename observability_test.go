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
	"net/url"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestServerInfoFields checks that every documented ServerInfo field carries
// the value the request supplied, and that the client-side lookup does not
// answer from a server context.
func TestServerInfoFields(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	captured := make(chan ServerInfo, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			info, ok := ServerInfoForContext(ctx)
			if !ok {
				return connect.NewError(connect.CodeInternal, "ServerInfoForContext: not found")
			}
			if _, ok := ClientInfoForContext(ctx); ok {
				return connect.NewError(connect.CodeInternal, "ClientInfoForContext answered from a server context")
			}
			captured <- *info
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "ok"})
		},
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.sendString("hi", nil)
	call.expectSuccess()

	info := <-captured
	if info.Subject != testOpenSubject {
		t.Errorf("Subject = %q, want %q", info.Subject, testOpenSubject)
	}
	if info.RequestSubject != "" {
		t.Errorf("RequestSubject = %q, want empty for a single-message unary call", info.RequestSubject)
	}
	if info.ResponseSubject != call.respInbox {
		t.Errorf("ResponseSubject = %q, want %q", info.ResponseSubject, call.respInbox)
	}
	if info.StreamID != call.streamID {
		t.Errorf("StreamID = %q, want %q", info.StreamID, call.streamID)
	}
	if want := queueGroupFor(defaultQueueGroup, testService); info.QueueGroup != want {
		t.Errorf("QueueGroup = %q, want %q", info.QueueGroup, want)
	}
	if err := validateInbox(defaultInboxPrefix, info.ResponseSubject, serverToClient); err != nil {
		t.Errorf("ResponseSubject is not a valid response inbox: %v", err)
	}
}

// TestWithQueueGroupNamesTheMountedGroup pins WithQueueGroup's documented
// effect: the value becomes the base of ServerInfo.QueueGroup, and the service
// token is appended so two services in one group never share a subscription.
func TestWithQueueGroupNamesTheMountedGroup(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	captured := make(chan ServerInfo, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			info, ok := ServerInfoForContext(ctx)
			if !ok {
				return connect.NewError(connect.CodeInternal, "ServerInfoForContext: not found")
			}
			captured <- *info
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "ok"})
		},
	})
	service, err := Mount(conn, server, WithQueueGroup("lab"))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.sendString("hi", nil)
	call.expectSuccess()

	info := <-captured
	if want := "lab-" + testService; info.QueueGroup != want {
		t.Errorf("QueueGroup = %q, want %q", info.QueueGroup, want)
	}
}

// TestClientInfoFieldsAfterCall checks the documented connecthttp pattern: with
// a CallInfo attached to the context, ClientInfo remains readable after the
// call returns, and the client-side lookup does not answer from it on the
// server side.
func TestClientInfoFieldsAfterCall(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	ctx, callInfo := connect.NewClientContext(context.Background())
	var res wrapperspb.StringValue
	if err := connect.NewClient(transport).CallUnary(
		ctx,
		testSpec(),
		&wrapperspb.StringValue{Value: "hi"},
		&res,
	); err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	if got := res.Value; got != "pong:hi" {
		t.Fatalf("response = %q, want pong:hi", got)
	}

	info, ok := ClientInfoForContext(ctx)
	if !ok {
		t.Fatal("ClientInfoForContext: not found after the call returned")
	}
	if got, ok := callInfo.TransportInfo.(*ClientInfo); !ok || got != info {
		t.Errorf("CallInfo.TransportInfo = %T, want the same *ClientInfo", callInfo.TransportInfo)
	}
	if info.StreamID == "" {
		t.Error("StreamID is empty")
	}
	if info.RequestSubject == info.ResponseSubject {
		t.Errorf("request and response subjects are both %q", info.RequestSubject)
	}
	if info.RequestSubject != testOpenSubject {
		t.Errorf("RequestSubject = %q, want the method subject %q", info.RequestSubject, testOpenSubject)
	}
	if err := validateInbox(defaultInboxPrefix, info.ResponseSubject, serverToClient); err != nil {
		t.Errorf("ResponseSubject is not a valid response inbox: %v", err)
	}
	if want := conn.ConnectedUrlRedacted(); info.ServerURL != want {
		t.Errorf("ServerURL = %q, want %q", info.ServerURL, want)
	}
	if _, ok := ServerInfoForContext(ctx); ok {
		t.Error("ServerInfoForContext answered from a client context")
	}
}

// TestClientInfoRedactsPassword checks that ServerURL never carries the
// connection's password, which would otherwise leak into logs and metrics.
func TestClientInfoRedactsPassword(t *testing.T) {
	t.Parallel()
	serverConn, srv := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := Mount(serverConn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	serverURL, err := url.Parse(srv.ClientURL())
	if err != nil {
		t.Fatalf("parse server URL: %v", err)
	}
	serverURL.User = url.UserPassword("alice", "s3cret")
	clientConn, err := nats.Connect(serverURL.String())
	if err != nil {
		t.Fatalf("connect with credentials: %v", err)
	}
	t.Cleanup(clientConn.Close)

	transport, err := NewTransport(clientConn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	ctx, _ := connect.NewClientContext(context.Background())
	var res wrapperspb.StringValue
	if err := connect.NewClient(transport).CallUnary(
		ctx,
		testSpec(),
		&wrapperspb.StringValue{Value: "hi"},
		&res,
	); err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	info, ok := ClientInfoForContext(ctx)
	if !ok {
		t.Fatal("ClientInfoForContext: not found")
	}
	if strings.Contains(info.ServerURL, "s3cret") {
		t.Errorf("ServerURL = %q, want the password redacted", info.ServerURL)
	}
	if !strings.Contains(info.ServerURL, "alice:xxxxx@") {
		t.Errorf("ServerURL = %q, want alice:xxxxx@", info.ServerURL)
	}
}

// TestInfoLookupsOutsideCalls checks the negative cases both helpers document:
// a context without CallInfo, and a client context whose CallInfo has no
// transport info yet, report (nil, false) instead of panicking.
func TestInfoLookupsOutsideCalls(t *testing.T) {
	t.Parallel()
	if info, ok := ClientInfoForContext(context.Background()); ok || info != nil {
		t.Errorf("ClientInfoForContext = (%v, %v), want (nil, false)", info, ok)
	}
	if info, ok := ServerInfoForContext(context.Background()); ok || info != nil {
		t.Errorf("ServerInfoForContext = (%v, %v), want (nil, false)", info, ok)
	}
	ctx, callInfo := connect.NewClientContext(context.Background())
	if info, ok := ClientInfoForContext(ctx); ok || info != nil {
		t.Errorf("ClientInfoForContext before the stream opens = (%v, %v), want (nil, false)", info, ok)
	}
	if callInfo.TransportInfo != nil {
		t.Errorf("TransportInfo = %T before the stream opens, want nil", callInfo.TransportInfo)
	}
}
