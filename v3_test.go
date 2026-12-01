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
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestUnaryV3RoundTrip(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	transport := startSingleMessageService(t, server)
	client := connect.NewClient(transport)

	var res wrapperspb.StringValue
	if err := client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res); err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	if res.Value != "pong:hi" {
		t.Fatalf("value = %q, want %q", res.Value, "pong:hi")
	}
}

func TestUnaryV3MethodError(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			return connect.NewError(connect.CodeNotFound, "missing")
		},
	})
	transport := startSingleMessageService(t, server)
	client := connect.NewClient(transport)

	var res wrapperspb.StringValue
	err := client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res)
	natstest.RequireCode(t, err, connect.CodeNotFound)
}

func TestUnaryV3MetadataAndTrailer(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			info, _ := connect.CallInfoForServerContext(ctx)
			info.ResponseHeader().Set("x-response", "header")
			info.ResponseHeader().Set("x-echo", info.RequestHeader().Get("x-request"))
			info.ResponseTrailer().Set("x-trailer", "done")
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "echo:" + req.Value})
		},
	})
	transport := startSingleMessageService(t, server)
	client := connect.NewClient(transport)

	ctx, info := connect.NewClientContext(context.Background())
	info.RequestHeader().Set("x-request", "client")
	var res wrapperspb.StringValue
	if err := client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res); err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	if got := info.ResponseHeader().Get("x-response"); got != "header" {
		t.Errorf("response header = %q, want %q", got, "header")
	}
	if got := info.ResponseHeader().Get("x-echo"); got != "client" {
		t.Errorf("echoed header = %q, want %q", got, "client")
	}
	if got := info.ResponseTrailer().Get("x-trailer"); got != "done" {
		t.Errorf("response trailer = %q, want %q", got, "done")
	}
}

func TestUnaryV3Compressed(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	options := []Option{WithSendCompression("gzip"), WithCompressMinBytes(1)}
	transport := startSingleMessageService(t, server, options...)
	client := connect.NewClient(transport)

	var res wrapperspb.StringValue
	if err := client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "compress me"}, &res); err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	if res.Value != "pong:compress me" {
		t.Fatalf("value = %q", res.Value)
	}
}

func TestUnaryV3NoResponders(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	client := connect.NewClient(transport)

	var res wrapperspb.StringValue
	err = client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "x"}, &res)
	natstest.RequireCode(t, err, connect.CodeUnavailable)
}

func TestUnaryV3ClientCancel(t *testing.T) {
	t.Parallel()
	handlerStarted := make(chan struct{})
	handlerDone := make(chan error, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			close(handlerStarted)
			<-ctx.Done()
			handlerDone <- ctx.Err()
			return ctx.Err()
		},
	})
	transport := startSingleMessageService(t, server)
	client := connect.NewClient(transport)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		var res wrapperspb.StringValue
		errCh <- client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res)
	}()
	select {
	case <-handlerStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not start")
	}
	cancel()
	select {
	case err := <-errCh:
		natstest.RequireCode(t, err, connect.CodeCanceled)
	case <-time.After(5 * time.Second):
		t.Fatal("call did not return after cancel")
	}
	select {
	case err := <-handlerDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handler context error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler was not canceled")
	}
}

// startVersions mounts server with serverOptions and dials it with
// clientOptions, so the two sides can be configured for different protocol
// versions.
func startVersions(
	t *testing.T,
	server *connect.Server,
	serverOptions, clientOptions []Option,
) *Transport {
	t.Helper()
	conn, _ := natstest.RunServer(t)
	service, err := Mount(conn, server, serverOptions...)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	transport, err := NewTransport(conn, clientOptions...)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	return transport
}

// TestUnaryV3ServerRejectsVersion2Unary checks one side of the unary shape cut:
// a server serving the single-message form rejects a frame-based unary open, and
// answers in the frame shape so the peer can read the status.
func TestUnaryV3ServerRejectsVersion2Unary(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	transport := startVersions(t, server, nil, []Option{withLegacyUnaryFrames()})
	client := connect.NewClient(transport)

	var res wrapperspb.StringValue
	err := client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res)
	natstest.RequireCode(t, err, connect.CodeUnimplemented)
}

// TestVersion2ServerRejectsUnaryV3 checks the other side: the frame-form mount
// used by the frame tests has no single-message form, so it reports the request
// as unimplemented in a shape the single-message client can read.
func TestVersion2ServerRejectsUnaryV3(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	transport := startVersions(t, server, []Option{withLegacyUnaryFrames()}, nil)
	client := connect.NewClient(transport)

	var res wrapperspb.StringValue
	err := client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res)
	natstest.RequireCode(t, err, connect.CodeUnimplemented)
}

// TestUnaryV3CancelReachesTheReplicaThatHoldsTheCall checks the D′ claim: the
// request is queue-delivered to one replica, but the cancellation is a plain
// subscription, so every replica sees it. Only the holder has a route and acts,
// and the handler that is actually running observes the cancellation.
func TestUnaryV3CancelReachesTheReplicaThatHoldsTheCall(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	handlerStarted := make(chan struct{}, 1)
	handlerCanceled := make(chan error, 2)
	newReplica := func() *connect.Server {
		server := connect.NewServer()
		server.Register(connect.Method{
			Spec: testSpec(),
			Handler: func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
				select {
				case handlerStarted <- struct{}{}:
				default:
				}
				<-ctx.Done()
				handlerCanceled <- ctx.Err()
				return ctx.Err()
			},
		})
		return server
	}
	for _, server := range []*connect.Server{newReplica(), newReplica()} {
		service, err := Mount(conn, server)
		if err != nil {
			t.Fatalf("Mount: %v", err)
		}
		t.Cleanup(func() {
			if err := service.Shutdown(context.Background()); err != nil {
				t.Errorf("Shutdown: %v", err)
			}
		})
	}
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	client := connect.NewClient(transport)

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() {
		var res wrapperspb.StringValue
		errCh <- client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res)
	}()
	select {
	case <-handlerStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not start")
	}
	cancel()
	select {
	case err := <-handlerCanceled:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handler context error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the replica holding the call was not canceled")
	}
	select {
	case err := <-errCh:
		natstest.RequireCode(t, err, connect.CodeCanceled)
	case <-time.After(5 * time.Second):
		t.Fatal("call did not return after cancel")
	}
}

// TestUnaryV3ReportsMetrics checks that both sides report a version 3 call, so
// enabling the option does not leave a hole in the Metrics stream lifecycle.
func TestUnaryV3ReportsMetrics(t *testing.T) {
	t.Parallel()
	type event struct {
		info   StreamMetrics
		server bool
	}
	started := make(chan event, 4)
	ended := make(chan event, 4)
	metrics := Metrics{
		StreamStarted: func(info StreamMetrics) { started <- event{info, info.Server} },
		StreamEnded:   func(info StreamMetrics, _ *connect.Error) { ended <- event{info, info.Server} },
	}
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	transport := startSingleMessageService(t, server, WithMetrics(metrics))
	client := connect.NewClient(transport)

	var res wrapperspb.StringValue
	if err := client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res); err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	collect := func(events <-chan event) map[bool]bool {
		seen := map[bool]bool{}
		for len(seen) < 2 {
			select {
			case ev := <-events:
				seen[ev.server] = true
				if ev.info.Procedure != testPingProcedure {
					t.Errorf("procedure = %q, want %q", ev.info.Procedure, testPingProcedure)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for both sides; saw %v", seen)
			}
		}
		return seen
	}
	collect(started)
	collect(ended)
}

// TestUnaryV3KeepsStreamingOnVersion2Frames checks that the version 3 option is
// a unary-only change: server streaming still uses the version 2 frame form.
func TestUnaryV3KeepsStreamingOnVersion2Frames(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			for i := 0; i < 3; i++ {
				if err := stream.Send(&wrapperspb.StringValue{Value: req.Value}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	transport := startSingleMessageService(t, server)
	client := connect.NewClient(transport)

	stream, err := client.CallServerStream(
		context.Background(),
		serverStreamSpec(),
		&wrapperspb.StringValue{Value: "frame"},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	defer stream.Close()
	var received int
	for {
		var res wrapperspb.StringValue
		receiveErr := stream.Receive(&res)
		if errors.Is(receiveErr, io.EOF) {
			break
		}
		if receiveErr != nil {
			t.Fatalf("Receive: %v", receiveErr)
		}
		if res.Value != "frame" {
			t.Fatalf("value = %q, want %q", res.Value, "frame")
		}
		received++
	}
	if received != 3 {
		t.Fatalf("received %d messages, want 3", received)
	}
}

// TestCancelSubjectDoesNotOverlapMethodSubjects pins the two subject shapes that
// protocol.md 13.1 documents: a method named "_cancel" is not delivered to the
// per-service cancellation wildcard, and an exact subscription on that method
// subject never sees a cancellation. Both follow from NATS matching semantics,
// but the transport relies on them, so a regression here would silently route
// cancellations into a procedure.
func TestCancelSubjectDoesNotOverlapMethodSubjects(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	const service = "acme.ping.v1.PingService"
	methodSubject, err := subjectForProcedure(testSubjectPrefix, "/"+service+"/_cancel")
	if err != nil {
		t.Fatalf("subjectForProcedure: %v", err)
	}
	if want := testSubjectPrefix + "." + service + "." + cancelToken; methodSubject != want {
		t.Fatalf("method subject = %q, want %q", methodSubject, want)
	}
	exact, err := conn.SubscribeSync(methodSubject)
	if err != nil {
		t.Fatalf("subscribe %q: %v", methodSubject, err)
	}
	t.Cleanup(func() { _ = exact.Unsubscribe() })
	wildcard, err := conn.SubscribeSync(cancelServiceSubject(testSubjectPrefix, service))
	if err != nil {
		t.Fatalf("subscribe cancel wildcard: %v", err)
	}
	t.Cleanup(func() { _ = wildcard.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	publish := func(subject string) {
		t.Helper()
		if err := conn.Publish(subject, []byte("x")); err != nil {
			t.Fatalf("publish %q: %v", subject, err)
		}
		if err := conn.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
	}
	expect := func(sub *nats.Subscription, label string) {
		t.Helper()
		if _, err := sub.NextMsg(2 * time.Second); err != nil {
			t.Fatalf("%s: expected a delivery: %v", label, err)
		}
	}
	expectNone := func(sub *nats.Subscription, label string) {
		t.Helper()
		if msg, err := sub.NextMsg(250 * time.Millisecond); err == nil {
			t.Fatalf("%s: unexpected delivery to %q", label, msg.Subject)
		}
	}

	publish(methodSubject)
	expect(exact, "method subject")
	expectNone(wildcard, "cancel wildcard")

	publish(cancelCallSubject(testSubjectPrefix, service, "abc123"))
	expect(wildcard, "cancel subject")
	expectNone(exact, "method subject")
}

// TestMountReservesTheCancelSubtree pins the registration-time guard: a method
// named _cancel/<sub> maps into the cancellation subtree every service
// subscribes to, so Mount refuses it. A method named exactly _cancel stays
// legal, because the cancellation wildcard needs a token after _cancel.
func TestMountReservesTheCancelSubtree(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	cases := []struct {
		name      string
		procedure string
		wantErr   bool
	}{
		{"plain cancel method", "/acme.ping.v1.PingService/_cancel", false},
		{"cancel subtree", "/acme.ping.v1.PingService/_cancel/status", true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			server := connect.NewServer()
			server.Register(echoMethod(testCase.procedure, ""))
			service, err := Mount(conn, server)
			if testCase.wantErr {
				if err == nil {
					_ = service.Shutdown(context.Background())
					t.Fatalf("Mount accepted %q", testCase.procedure)
				}
				if !strings.Contains(err.Error(), cancelToken) {
					t.Fatalf("error %q does not name the reserved token", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Mount: %v", err)
			}
			t.Cleanup(func() {
				if err := service.Shutdown(context.Background()); err != nil {
					t.Errorf("Shutdown: %v", err)
				}
			})
		})
	}
}

// TestShutdownAbortsUnaryV3Calls is the version 3 half of M7-T1: a version 3
// call has a single response, so Shutdown publishes the status there instead of
// an end frame, cancels the handler, and still waits for it to exit. Before the
// calls were tracked, Shutdown returned while the handler was still running and
// a client with no deadline waited forever.
func TestShutdownAbortsUnaryV3Calls(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	const releaseDelay = 100 * time.Millisecond
	started := make(chan struct{})
	exited := make(chan struct{})
	server := connect.NewServer()
	server.Register(shutdownMethod(testPingProcedure, started, func(ctx context.Context) error {
		<-ctx.Done()
		time.Sleep(releaseDelay)
		close(exited)
		return ctx.Err()
	}))
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	client := connect.NewClient(transport)

	// No deadline: only the status Shutdown publishes can end this call.
	errCh := make(chan error, 1)
	go func() {
		var res wrapperspb.StringValue
		errCh <- client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res)
	}()
	awaitClosed(t, started, "the handler to receive its request")

	start := time.Now()
	if err := service.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if elapsed := time.Since(start); elapsed < releaseDelay/2 {
		t.Fatalf("Shutdown returned after %v, want it to wait for the handler", elapsed)
	}
	select {
	case <-exited:
	default:
		t.Fatal("Shutdown returned before the handler exited")
	}
	natstest.RequireCode(t, <-errCh, connect.CodeUnavailable)
}

// countedMethod is a unary echo that counts handler runs, so a duplicate
// delivery shows up as an extra execution instead of a plausible reply.
func countedMethod(procedure string, runs *atomic.Int64) connect.Method {
	return connect.Method{
		Spec: connect.Spec{Procedure: procedure, StreamType: connect.StreamTypeUnary},
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			runs.Add(1)
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: req.Value})
		},
	}
}

// TestUnaryV3NestedServiceNamesExecuteOnce pins the ownership check. When one
// mounted service name is a prefix of another, a call to the longer one also
// matches the shorter subscription; without the check both subscriptions ran
// the handler, so every side effect happened twice while the client saw one
// success. Version 2 rejects the same case with errServiceMismatch.
func TestUnaryV3NestedServiceNamesExecuteOnce(t *testing.T) {
	t.Parallel()
	var outerRuns, innerRuns atomic.Int64
	server := connect.NewServer()
	server.Register(
		countedMethod("/acme.ping/Ping", &outerRuns),
		countedMethod("/acme.ping.v1.PingService/Ping", &innerRuns),
	)
	transport := startSingleMessageService(t, server)
	client := connect.NewClient(transport)

	call := func(procedure string) {
		t.Helper()
		spec := connect.Spec{Procedure: procedure, StreamType: connect.StreamTypeUnary}
		var res wrapperspb.StringValue
		if err := client.CallUnary(context.Background(), spec, &wrapperspb.StringValue{Value: "hi"}, &res); err != nil {
			t.Fatalf("CallUnary(%s): %v", procedure, err)
		}
		if res.Value != "hi" {
			t.Fatalf("%s: value = %q, want %q", procedure, res.Value, "hi")
		}
	}

	call("/acme.ping.v1.PingService/Ping")
	if got := innerRuns.Load(); got != 1 {
		t.Fatalf("inner handler ran %d times for one call, want 1", got)
	}
	if got := outerRuns.Load(); got != 0 {
		t.Fatalf("outer handler ran %d times for an inner call, want 0", got)
	}
	call("/acme.ping/Ping")
	if got := outerRuns.Load(); got != 1 {
		t.Fatalf("outer handler ran %d times for its own call, want 1", got)
	}
}

// TestRejectUnaryDropsInvalidReply pins the trust boundary on the status reply:
// a version 3 request for an unknown procedure must not turn the server into a
// publisher into an arbitrary subject chosen by the peer. A well-formed client
// inbox still receives the status, so the drop does not hide real errors.
func TestRejectUnaryDropsInvalidReply(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, ""))
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})

	bystander, err := conn.SubscribeSync("bystander.subject")
	if err != nil {
		t.Fatalf("subscribe bystander: %v", err)
	}
	t.Cleanup(func() { _ = bystander.Unsubscribe() })
	validReply := defaultInboxPrefix + ".abc.def." + inboxResponseSuffix
	status, err := conn.SubscribeSync(validReply)
	if err != nil {
		t.Fatalf("subscribe status inbox: %v", err)
	}
	t.Cleanup(func() { _ = status.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	header := nats.Header{
		headerProtocolVersion: {"3"}, // protocolVersion3
		headerProcedure:       {"/acme.ping.v1.PingService/Missing"},
		headerCodec:           {"proto"},
	}
	const missing = testSubjectPrefix + ".acme.ping.v1.PingService.Missing"
	for _, reply := range []string{"bystander.subject", validReply} {
		msg := &nats.Msg{Subject: missing, Reply: reply, Header: header}
		if err := conn.PublishMsg(msg); err != nil {
			t.Fatalf("publish reply %q: %v", reply, err)
		}
	}
	if err := conn.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	if msg, err := bystander.NextMsg(250 * time.Millisecond); err == nil {
		t.Fatalf("server published to an unvalidated reply subject %q", msg.Subject)
	}
	msg, err := status.NextMsg(2 * time.Second)
	if err != nil {
		t.Fatalf("status not delivered to a valid inbox: %v", err)
	}
	if got := msg.Header.Get(headerErrorCode); got != connect.CodeUnimplemented.String() {
		t.Fatalf("error code = %q, want %q", got, connect.CodeUnimplemented)
	}
}

// TestUnaryV3KeepsErrorDetails pins the error payload: the code and message
// travel as headers, and the body carries the end-stream object so details are
// not dropped by the single-message form.
func TestUnaryV3KeepsErrorDetails(t *testing.T) {
	t.Parallel()
	detail, err := proto.Marshal(&wrapperspb.StringValue{Value: "why"})
	if err != nil {
		t.Fatalf("marshal detail: %v", err)
	}
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			return connect.NewError(connect.CodeNotFound, "missing").
				WithDetail(&connect.ErrorDetail{Type: "google.protobuf.StringValue", Value: detail})
		},
	})
	transport := startSingleMessageService(t, server)

	var res wrapperspb.StringValue
	err = connect.NewClient(transport).CallUnary(
		context.Background(), testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res,
	)
	connectErr, ok := errors.AsType[*connect.Error](err)
	if !ok {
		t.Fatalf("error = %v, want *connect.Error", err)
	}
	if got := connectErr.Code(); got != connect.CodeNotFound {
		t.Errorf("code = %v, want not_found", got)
	}
	details := connectErr.Details()
	if len(details) != 1 {
		t.Fatalf("details = %d, want 1", len(details))
	}
	if details[0].Type != "google.protobuf.StringValue" {
		t.Errorf("detail type = %q", details[0].Type)
	}
	var value wrapperspb.StringValue
	if err := proto.Unmarshal(details[0].Value, &value); err != nil {
		t.Fatalf("unmarshal detail: %v", err)
	}
	if value.Value != "why" {
		t.Errorf("detail value = %q, want why", value.Value)
	}
}

// TestUnaryV3ResponseEndsTheStream checks that the single response is followed
// by io.EOF, which is what CallUnary and a second Receive expect.
func TestUnaryV3ResponseEndsTheStream(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	transport := startSingleMessageService(t, server)

	stream, err := connect.NewClient(transport).CallClientStream(context.Background(), testSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	if err := stream.Send(&wrapperspb.StringValue{Value: "hi"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	var res wrapperspb.StringValue
	if err := stream.Receive(&res); err != nil {
		t.Fatalf("Receive: %v", err)
	}
	if res.Value != "pong:hi" {
		t.Errorf("response = %q, want pong:hi", res.Value)
	}
	var second wrapperspb.StringValue
	if err := stream.Receive(&second); !errors.Is(err, io.EOF) {
		t.Fatalf("second Receive = %v, want io.EOF", err)
	}
}

// TestUnaryV3EnforcesStreamBudget checks that WithStreamMaxBytes applies to the
// single request message before the handler runs, as the frame dispatcher does.
func TestUnaryV3EnforcesStreamBudget(t *testing.T) {
	t.Parallel()
	ran := make(chan struct{}, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			ran <- struct{}{}
			return nil
		},
	})
	transport := startSingleMessageService(t, server, WithStreamMaxBytes(1<<20))

	var res wrapperspb.StringValue
	err := connect.NewClient(transport).CallUnary(
		context.Background(),
		testSpec(),
		&wrapperspb.StringValue{Value: strings.Repeat("x", 2<<20)},
		&res,
	)
	natstest.RequireCode(t, err, connect.CodeResourceExhausted)
	select {
	case <-ran:
		t.Fatal("handler ran for a request the dispatcher rejected")
	default:
	}
}

// TestUnaryV3HandlerWithoutResponse checks that a handler which returns without
// sending is reported instead of looking like an empty success: a single-message
// response cannot distinguish "no message" from a message with an empty body.
func TestUnaryV3HandlerWithoutResponse(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			return nil
		},
	})
	transport := startSingleMessageService(t, server)

	var res wrapperspb.StringValue
	err := connect.NewClient(transport).CallUnary(
		context.Background(), testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res,
	)
	natstest.RequireCode(t, err, connect.CodeInternal)
}

// rawSingleMessageStatus publishes one single-message request and returns the
// status response. It hand-builds the request so a test can omit or corrupt
// headers the client would otherwise fill in.
func rawSingleMessageStatus(
	t *testing.T,
	conn *nats.Conn,
	subject string,
	header nats.Header,
	payload []byte,
) *nats.Msg {
	t.Helper()
	reply := defaultInboxPrefix + "." + nuid.Next() + "." + nuid.Next() + "." + inboxResponseSuffix
	sub, err := conn.SubscribeSync(reply)
	if err != nil {
		t.Fatalf("subscribe %q: %v", reply, err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := conn.PublishMsg(&nats.Msg{
		Subject: subject,
		Reply:   reply,
		Header:  header,
		Data:    payload,
	}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if err := conn.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	msg, err := sub.NextMsg(2 * time.Second)
	if err != nil {
		t.Fatalf("status not delivered: %v", err)
	}
	return msg
}

// TestUnaryV3RejectsInvalidRequests pins the request validation the frame path
// applies to an open frame. The single-message form carries the same headers
// minus the frame marker, so a bad request must fail with the same codes.
func TestUnaryV3RejectsInvalidRequests(t *testing.T) {
	t.Parallel()
	valid := func() nats.Header {
		return nats.Header{
			headerProtocolVersion: {"3"}, // protocolVersion3
			headerProcedure:       {testPingProcedure},
			headerCodec:           {"proto"},
		}
	}
	cases := []struct {
		name   string
		mutate func(nats.Header)
		code   connect.Code
	}{
		{
			name:   "missing protocol version",
			mutate: func(h nats.Header) { delete(h, headerProtocolVersion) },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:   "unsupported protocol version",
			mutate: func(h nats.Header) { h.Set(headerProtocolVersion, "1") },
			code:   connect.CodeUnimplemented,
		},
		{
			name:   "missing procedure",
			mutate: func(h nats.Header) { delete(h, headerProcedure) },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:   "procedure does not map to the subject",
			mutate: func(h nats.Header) { h.Set(headerProcedure, "/acme.ping.v1.PingService/Other") },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:   "missing codec",
			mutate: func(h nats.Header) { delete(h, headerCodec) },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:   "unknown codec",
			mutate: func(h nats.Header) { h.Set(headerCodec, "thrift") },
			code:   connect.CodeUnimplemented,
		},
		{
			name:   "unknown compression",
			mutate: func(h nats.Header) { h.Set(headerContentEncoding, "snappy") },
			code:   connect.CodeUnimplemented,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			conn, _ := natstest.RunServer(t)
			server := connect.NewServer()
			server.Register(echoMethod(testPingProcedure, "pong:"))
			service, err := Mount(conn, server)
			if err != nil {
				t.Fatalf("Mount: %v", err)
			}
			t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

			header := valid()
			testCase.mutate(header)
			msg := rawSingleMessageStatus(t, conn, testOpenSubject, header, nil)
			if got := msg.Header.Get(headerErrorCode); got != testCase.code.String() {
				t.Fatalf(
					"error code = %q, want %q (message %q)",
					got,
					testCase.code,
					msg.Header.Get(headerErrorMessage),
				)
			}
		})
	}
}

// TestUnaryV3UnknownProcedureReachesTheUnknownHandler checks the connect Server
// contract: an unregistered procedure goes to SetUnknownHandler, which receives
// its own bidi Spec, not a transport error.
func TestUnaryV3UnknownProcedureReachesTheUnknownHandler(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	// The unknown method lives under a registered service, because Mount
	// subscribes per service.
	server.Register(echoMethod(testPingProcedure, "pong:"))
	specs := make(chan connect.Spec, 1)
	server.SetUnknownHandler(func(_ context.Context, spec connect.Spec, stream connect.ServerStream) error {
		specs <- spec
		var req wrapperspb.StringValue
		if err := stream.Receive(&req); err != nil {
			return err
		}
		return stream.Send(&wrapperspb.StringValue{Value: "unknown:" + req.Value})
	})
	transport := startSingleMessageService(t, server)
	unknown := connect.Spec{
		Procedure:  "/acme.ping.v1.PingService/Unknown",
		StreamType: connect.StreamTypeUnary,
	}

	var res wrapperspb.StringValue
	if err := connect.NewClient(transport).CallUnary(
		context.Background(), unknown, &wrapperspb.StringValue{Value: "hi"}, &res,
	); err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	if res.Value != "unknown:hi" {
		t.Errorf("response = %q, want unknown:hi", res.Value)
	}
	spec := <-specs
	if spec.Procedure != unknown.Procedure {
		t.Errorf("unknown handler procedure = %q, want %q", spec.Procedure, unknown.Procedure)
	}
	if spec.StreamType != connect.StreamTypeBidi {
		t.Errorf("unknown handler stream type = %v, want bidi (core contract)", spec.StreamType)
	}
}

// TestUnaryV3NegotiatesResponseEncoding checks that the single-message path
// honors Connect-Accept-Encoding: the client advertises gzip and the server
// compresses the response even without WithSendCompression.
func TestUnaryV3NegotiatesResponseEncoding(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	conn, _ := natstest.RunServer(t)
	service, err := Mount(conn, server, WithCompressMinBytes(1))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	ctx, info := connect.NewClientContext(context.Background())
	var res wrapperspb.StringValue
	if err := connect.NewClient(transport).CallUnary(
		ctx,
		testSpec(),
		&wrapperspb.StringValue{Value: strings.Repeat("x", 4096)},
		&res,
	); err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	if got := info.ResponseEncoding; got != "gzip" {
		t.Errorf("response encoding = %q, want gzip", got)
	}
	if info.ReceiveStats.CompressedSize == 0 {
		t.Error("response was not compressed")
	}
}
