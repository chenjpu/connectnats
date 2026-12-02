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
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// The ACL tests run a real account with per-user publish/subscribe permissions,
// because the permission matrix in docs/design.md §12.2 is a deployment
// prerequisite: the two inbox directions are easy to get wrong and the failure
// mode ranges from a clear connect-time error to a silent timeout.
const (
	aclSubjectPrefix = "acl"
	aclServiceName   = "aclsvc"
	aclInboxPrefix   = "aclinbox"
	aclPassword      = "pw"
	aclSlowProcedure = "/acme.ping.v1.PingService/Slow"
)

// aclClientPermissions is the narrowed client side of §12.2: it may publish
// opens and cancels under the request prefix plus later frames into the
// server-assigned request inbox, and it may only subscribe to its own response
// inboxes.
var aclClientPermissions = aclPermissions(
	[]string{aclSubjectPrefix + ".>", aclInboxPrefix + ".*.*.req"},
	[]string{aclInboxPrefix + ".*.*.resp"},
)

// aclServicePermissions is the matching service side: it may only subscribe to
// the request prefix and its request pool, and only publish responses.
var aclServicePermissions = aclPermissions(
	[]string{aclInboxPrefix + ".*.*.resp"},
	[]string{aclSubjectPrefix + ".>", aclInboxPrefix + ".*.*.req"},
)

func aclPermissions(publish, subscribe []string) *server.Permissions {
	return &server.Permissions{
		Publish:   &server.SubjectPermission{Allow: publish},
		Subscribe: &server.SubjectPermission{Allow: subscribe},
	}
}

// startACLServer starts an in-process NATS server whose only account holds
// exactly the named users. A connection without credentials is refused, so a
// test cannot accidentally pass by landing in the unrestricted global account.
func startACLServer(t *testing.T, users map[string]*server.Permissions) *server.Server {
	t.Helper()
	app := server.NewAccount("APP")
	opts := &server.Options{
		Host:     "127.0.0.1",
		Port:     -1,
		NoLog:    true,
		NoSigs:   true,
		Accounts: []*server.Account{app},
	}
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
		t.Fatalf("new ACL server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		srv.Shutdown()
		t.Fatal("ACL server did not become ready")
	}
	t.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	})
	return srv
}

// aclConnect connects as user and records asynchronous errors such as
// permission violations, which nats.go otherwise only logs.
func aclConnect(t *testing.T, srv *server.Server, user string) (*nats.Conn, <-chan error) {
	t.Helper()
	violations := make(chan error, 8)
	conn, err := nats.Connect(
		srv.ClientURL(),
		nats.UserInfo(user, aclPassword),
		nats.Timeout(2*time.Second),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, asyncErr error) {
			select {
			case violations <- asyncErr:
			default:
			}
		}),
	)
	if err != nil {
		t.Fatalf("connect as %s: %v", user, err)
	}
	t.Cleanup(conn.Close)
	return conn, violations
}

// aclServer registers one method of every shape plus a method that only returns
// when its context ends, so the cancel frame is exercised as well.
func aclServer() *connect.Server {
	connection := connect.NewServer()
	connection.Register(echoMethod(testPingProcedure, "pong:"))
	connection.Register(connect.Method{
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
	connection.Register(connect.Method{
		Spec: clientStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var sum int32
			for {
				var req wrapperspb.Int32Value
				err := stream.Receive(&req)
				if errors.Is(err, io.EOF) {
					return stream.Send(&wrapperspb.Int32Value{Value: sum})
				}
				if err != nil {
					return err
				}
				sum += req.Value
			}
		},
	})
	connection.Register(cumSumMethod())
	connection.Register(connect.Method{
		Spec: connect.Spec{Procedure: aclSlowProcedure, StreamType: connect.StreamTypeServer},
		Handler: func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			<-ctx.Done()
			return ctx.Err()
		},
	})
	return connection
}

// aclMicroServer registers a single method whose service name is one NATS
// token, which is what the micro adapter requires.
func aclMicroServer() *connect.Server {
	connection := connect.NewServer()
	connection.Register(echoMethod("/"+aclServiceName+"/Ping", "pong:"))
	return connection
}

// TestACLNarrowPermissionsCarryEveryStreamType proves the narrowed matrix in
// §12.2 is sufficient on the wire: unary, server stream, client stream, bidi,
// and cancel all complete with per-user publish/subscribe permissions in place.
func TestACLNarrowPermissionsCarryEveryStreamType(t *testing.T) {
	t.Parallel()
	srv := startACLServer(t, map[string]*server.Permissions{
		"acl-client":  aclClientPermissions,
		"acl-service": aclServicePermissions,
	})
	serviceConn, serviceViolations := aclConnect(t, srv, "acl-service")
	clientConn, clientViolations := aclConnect(t, srv, "acl-client")

	options := []Option{
		WithSubjectPrefix(aclSubjectPrefix),
		WithInboxPrefix(aclInboxPrefix),
	}
	service, err := Mount(serviceConn, aclServer(), options...)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	transport, err := NewTransport(clientConn, options...)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	client := connect.NewClient(transport)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	var unary wrapperspb.StringValue
	if err := client.CallUnary(ctx, testSpec(), wrapperspb.String("hi"), &unary); err != nil {
		t.Fatalf("unary: %v", err)
	}
	if unary.Value != "pong:hi" {
		t.Errorf("unary response = %q, want %q", unary.Value, "pong:hi")
	}

	stream, err := client.CallServerStream(ctx, serverStreamSpec(), wrapperspb.Int32(3))
	if err != nil {
		t.Fatalf("server stream: %v", err)
	}
	messages := 0
	for {
		var msg wrapperspb.Int32Value
		err := stream.Receive(&msg)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("server stream Receive: %v", err)
		}
		messages++
	}
	if err := stream.Close(); err != nil {
		t.Errorf("server stream Close: %v", err)
	}
	if messages != 3 {
		t.Errorf("server stream messages = %d, want 3", messages)
	}

	clientStream, err := client.CallClientStream(ctx, clientStreamSpec())
	if err != nil {
		t.Fatalf("client stream: %v", err)
	}
	for _, value := range []int32{1, 2, 3} {
		if err := clientStream.Send(&wrapperspb.Int32Value{Value: value}); err != nil {
			t.Fatalf("client stream Send %d: %v", value, err)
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
		t.Errorf("client stream sum = %d, want 6", sum.Value)
	}
	if err := clientStream.Close(); err != nil {
		t.Errorf("client stream Close: %v", err)
	}

	bidi, err := client.CallClientStream(ctx, bidiSpec())
	if err != nil {
		t.Fatalf("bidi: %v", err)
	}
	for _, value := range []int32{1, 2, 3} {
		if err := bidi.Send(&wrapperspb.Int32Value{Value: value}); err != nil {
			t.Fatalf("bidi Send %d: %v", value, err)
		}
	}
	if err := bidi.CloseSend(); err != nil {
		t.Fatalf("bidi CloseSend: %v", err)
	}
	var want int32
	for _, value := range []int32{1, 2, 3} {
		want += value
		var msg wrapperspb.Int32Value
		if err := bidi.Receive(&msg); err != nil {
			t.Fatalf("bidi Receive: %v", err)
		}
		if msg.Value != want {
			t.Errorf("bidi sum = %d, want %d", msg.Value, want)
		}
	}
	if err := bidi.Close(); err != nil {
		t.Errorf("bidi Close: %v", err)
	}

	slowSpec := connect.Spec{Procedure: aclSlowProcedure, StreamType: connect.StreamTypeServer}
	slow, err := client.CallServerStream(ctx, slowSpec, wrapperspb.Int32(0))
	if err != nil {
		t.Fatalf("slow call: %v", err)
	}
	if err := slow.Close(); err != nil {
		t.Errorf("slow Close: %v", err)
	}

	assertNoPermissionViolation(t, "service", serviceViolations)
	assertNoPermissionViolation(t, "client", clientViolations)
}

// TestACLPermissionGaps pins where a missing permission surfaces. The two inbox
// pools are checked synchronously, so a rejected pool fails Mount or
// NewTransport with PermissionDenied. A denied response publish cannot be
// checked that way: the connection stays healthy and the caller only sees its
// deadline, which is the failure mode the deployment guide must warn about.
func TestACLPermissionGaps(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		name string
		// stage is where the refusal becomes visible: "mount", "transport", or
		// "timeout" when the transport cannot detect it at all.
		stage    string
		client   *server.Permissions
		service  *server.Permissions
		wantCode connect.Code
	}{
		{
			name:     "client response pool denied",
			stage:    "transport",
			client:   aclPermissions([]string{aclSubjectPrefix + ".>"}, []string{"unused.>"}),
			service:  aclServicePermissions,
			wantCode: connect.CodePermissionDenied,
		},
		{
			name:     "service method subject denied",
			stage:    "mount",
			client:   aclClientPermissions,
			service:  aclPermissions([]string{aclInboxPrefix + ".*.*.resp"}, []string{aclInboxPrefix + ".*.*.req"}),
			wantCode: connect.CodePermissionDenied,
		},
		{
			name:     "service response publish denied",
			stage:    "timeout",
			client:   aclClientPermissions,
			service:  aclPermissions([]string{aclSubjectPrefix + ".>"}, []string{aclSubjectPrefix + ".>", aclInboxPrefix + ".*.*.req"}),
			wantCode: connect.CodeDeadlineExceeded,
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			srv := startACLServer(t, map[string]*server.Permissions{
				"acl-client":  testCase.client,
				"acl-service": testCase.service,
			})
			serviceConn, serviceViolations := aclConnect(t, srv, "acl-service")
			clientConn, _ := aclConnect(t, srv, "acl-client")

			options := []Option{
				WithSubjectPrefix(aclSubjectPrefix),
				WithInboxPrefix(aclInboxPrefix),
			}
			service, err := Mount(serviceConn, aclServer(), options...)
			if testCase.stage == "mount" {
				natstest.RequireCode(t, err, testCase.wantCode)
				if service != nil {
					t.Fatal("Mount returned a service after NATS denied a subscription")
				}
				return
			}
			if err != nil {
				t.Fatalf("Mount: %v", err)
			}
			t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

			transport, err := NewTransport(clientConn, options...)
			if testCase.stage == "transport" {
				natstest.RequireCode(t, err, testCase.wantCode)
				return
			}
			if err != nil {
				t.Fatalf("NewTransport: %v", err)
			}
			client := connect.NewClient(transport)

			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()
			var res wrapperspb.StringValue
			err = client.CallUnary(ctx, testSpec(), wrapperspb.String("hi"), &res)
			natstest.RequireCode(t, err, testCase.wantCode)

			select {
			case asyncErr := <-serviceViolations:
				if !strings.Contains(strings.ToLower(asyncErr.Error()), "permission") {
					t.Errorf("async error = %v, want a permission violation", asyncErr)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the service connection did not report the refused publish")
			}
		})
	}
}

// TestACLMicroDiscoveryPermissions proves the discovery adapter needs both
// permissions the deployment guide must list: subscribe on "$SRV.>" to receive
// the control requests, and publish on the requester's reply inbox to answer
// them. Only the first is checked at Mount; a missing reply permission leaves
// $SRV.PING unanswered on an otherwise healthy connection.
func TestACLMicroDiscoveryPermissions(t *testing.T) {
	t.Parallel()
	probePermissions := aclPermissions([]string{"$SRV.>"}, []string{"_INBOX.>"})
	for _, testCase := range []struct {
		name            string
		permissions     *server.Permissions
		wantMountDenied bool
		wantAnswer      bool
	}{
		{
			name: "subscribe and reply publish",
			permissions: aclPermissions(
				[]string{aclInboxPrefix + ".*.*.resp", "_INBOX.>"},
				[]string{aclSubjectPrefix + ".>", aclInboxPrefix + ".*.*.req", "$SRV.>"},
			),
			wantAnswer: true,
		},
		{
			name: "no srv subscribe",
			permissions: aclPermissions(
				[]string{aclInboxPrefix + ".*.*.resp", "_INBOX.>"},
				[]string{aclSubjectPrefix + ".>", aclInboxPrefix + ".*.*.req"},
			),
			wantMountDenied: true,
		},
		{
			name: "no reply publish",
			permissions: aclPermissions(
				[]string{aclInboxPrefix + ".*.*.resp"},
				[]string{aclSubjectPrefix + ".>", aclInboxPrefix + ".*.*.req", "$SRV.>"},
			),
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			srv := startACLServer(t, map[string]*server.Permissions{
				"acl-service": testCase.permissions,
				"acl-probe":   probePermissions,
			})
			serviceConn, _ := aclConnect(t, srv, "acl-service")
			probeConn, _ := aclConnect(t, srv, "acl-probe")

			service, err := Mount(
				serviceConn,
				aclMicroServer(),
				WithSubjectPrefix(aclSubjectPrefix),
				WithInboxPrefix(aclInboxPrefix),
				WithMicroDiscovery(MicroConfig{Version: "v0.0.1"}),
			)
			if testCase.wantMountDenied {
				natstest.RequireCode(t, err, connect.CodePermissionDenied)
				if service != nil {
					t.Fatal("Mount returned a service after NATS denied $SRV.>")
				}
				return
			}
			if err != nil {
				t.Fatalf("Mount: %v", err)
			}
			t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

			_, err = probeConn.Request("$SRV.PING", nil, 500*time.Millisecond)
			if testCase.wantAnswer {
				if err != nil {
					t.Fatalf("$SRV.PING: %v", err)
				}
				return
			}
			if !errors.Is(err, nats.ErrTimeout) && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("$SRV.PING error = %v, want a timeout without the reply publish permission", err)
			}
		})
	}
}

// assertNoPermissionViolation fails the test if NATS refused a subscription or
// publish that the transport needs.
func assertNoPermissionViolation(t *testing.T, who string, violations <-chan error) {
	t.Helper()
	select {
	case asyncErr := <-violations:
		t.Fatalf("%s connection reported %v", who, asyncErr)
	default:
	}
}
