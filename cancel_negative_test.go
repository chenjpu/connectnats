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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// The cancel form of protocol.md §13.3 names a service in its subject:
// <prefix>.<service>._cancel.<streamID>. These tests pin the documented
// negative space: an unknown or stale streamID must not cancel anything, a
// cancel published to another service's subtree must not reach this call, and
// a storm must terminate the call exactly once. The same-account forgery case
// is also pinned, because §13.3 accepts it and only NATS ACLs bound it.

const (
	cancelPingService  = "acme.ping.v1.PingService"
	cancelOtherService = "acme.other.v1.OtherService"
	cancelOtherRPC     = "/acme.other.v1.OtherService/Wait"
)

// cancelHarness is one in-process NATS server: conn is the connection the
// service and transport share, raw is an independent connection used to
// publish cancellation frames as a peer would.
type cancelHarness struct {
	conn *nats.Conn
	raw  *nats.Conn
}

func newCancelHarness(t *testing.T) *cancelHarness {
	t.Helper()
	conn, srv := natstest.RunServer(t)
	raw, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatalf("connect raw client: %v", err)
	}
	t.Cleanup(raw.Close)
	return &cancelHarness{conn: conn, raw: raw}
}

// start mounts rpc and returns a client whose transport reports client-side
// stream IDs and ended calls through the optional callbacks. mountOptions are
// passed to Mount, so a test can observe the service side as well.
func (h *cancelHarness) start(
	t *testing.T,
	rpc *connect.Server,
	ids chan<- string,
	ended func(StreamMetrics, *connect.Error),
	mountOptions ...Option,
) *connect.Client {
	t.Helper()
	service, err := Mount(h.conn, rpc, mountOptions...)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := service.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	transport, err := NewTransport(h.conn, WithMetrics(Metrics{
		StreamStarted: func(info StreamMetrics) {
			if info.Server || ids == nil {
				return
			}
			select {
			case ids <- info.StreamID:
			default:
			}
		},
		StreamEnded: ended,
	}))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() {
		if err := transport.Close(); err != nil {
			t.Errorf("Transport.Close: %v", err)
		}
	})
	return connect.NewClient(transport)
}

// cancel publishes one cancellation frame for service/streamID and flushes it,
// so the test knows the server has it before the next assertion.
func (h *cancelHarness) cancel(t *testing.T, service, streamID string) {
	t.Helper()
	subject := testSubjectPrefix + "." + service + "." + cancelToken + "." + streamID
	if err := h.raw.Publish(subject, nil); err != nil {
		t.Fatalf("publish cancel %q: %v", subject, err)
	}
	if err := h.raw.Flush(); err != nil {
		t.Fatalf("flush cancel %q: %v", subject, err)
	}
}

// blockingUnary registers a unary handler that reports when it starts and what
// its context reports when it ends. The calls under test must not end before
// the test releases them.
func blockingUnary(procedure string, started chan<- struct{}, canceled chan<- error) connect.Method {
	return connect.Method{
		Spec: connect.Spec{Procedure: procedure, StreamType: connect.StreamTypeUnary},
		Handler: func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			select {
			case started <- struct{}{}:
			default:
			}
			<-ctx.Done()
			select {
			case canceled <- ctx.Err():
			default:
			}
			return ctx.Err()
		},
	}
}

// callUnaryAsync starts one unary call and reports its result. The response is
// discarded: these tests only care whether the call ended and with what code.
func callUnaryAsync(ctx context.Context, client *connect.Client, spec connect.Spec) <-chan error {
	done := make(chan error, 1)
	go func() {
		var res wrapperspb.StringValue
		done <- client.CallUnary(ctx, spec, &wrapperspb.StringValue{Value: "payload"}, &res)
	}()
	return done
}

func awaitClientStreamID(t *testing.T, ids <-chan string) string {
	t.Helper()
	select {
	case id := <-ids:
		return id
	case <-time.After(5 * time.Second):
		t.Fatal("transport did not report a client stream id")
		return ""
	}
}

// awaitSignal fails the test if the signal does not arrive within the bound.
func awaitSignal[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
		var zero T
		return zero
	}
}

// requireNothingWithin asserts that ch stays quiet for d. It is the negative
// half of the cancel tests: the publish was flushed, so an immediate cancel
// would already have been delivered.
func requireNothingWithin[T any](t *testing.T, ch <-chan T, d time.Duration, what string) {
	t.Helper()
	select {
	case value := <-ch:
		t.Fatalf("%s happened unexpectedly: %v", what, value)
	case <-time.After(d):
	}
}

// requireCanceledHandler asserts that one handler wakeup reported
// context.Canceled, the error a peer cancellation must produce.
func requireCanceledHandler(t *testing.T, ch <-chan error, what string) {
	t.Helper()
	if err := awaitSignal(t, ch, what); !errors.Is(err, context.Canceled) {
		t.Fatalf("%s: handler error = %v, want context.Canceled", what, err)
	}
}

func TestCancelUnknownStreamIDIsIgnored(t *testing.T) {
	t.Parallel()
	h := newCancelHarness(t)
	started := make(chan struct{}, 1)
	canceled := make(chan error, 1)
	rpc := connect.NewServer()
	rpc.Register(blockingUnary(testPingProcedure, started, canceled))
	client := h.start(t, rpc, nil, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := callUnaryAsync(ctx, client, testSpec())
	<-started

	h.cancel(t, cancelPingService, "no-such-stream")
	requireNothingWithin(t, canceled, 150*time.Millisecond, "handler cancellation")

	cancel()
	requireCode(t, awaitSignal(t, done, "the call to end"), connect.CodeCanceled)
}

func TestCancelReplayAfterCompletionIsIgnored(t *testing.T) {
	t.Parallel()
	h := newCancelHarness(t)
	ids := make(chan string, 8)
	rpc := connect.NewServer()
	rpc.Register(echoMethod(testPingProcedure, "pong:"))
	client := h.start(t, rpc, ids, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var first wrapperspb.StringValue
	if err := client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "one"}, &first); err != nil {
		t.Fatalf("first call: %v", err)
	}
	completedID := awaitClientStreamID(t, ids)

	// Replaying a completed call's cancel must find no route. A later call must
	// be served normally rather than being canceled by the stale frame.
	h.cancel(t, cancelPingService, completedID)
	var second wrapperspb.StringValue
	if err := client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "two"}, &second); err != nil {
		t.Fatalf("call after replay: %v", err)
	}
	if second.Value != "pong:two" {
		t.Fatalf("response after replay = %q, want pong:two", second.Value)
	}
}

func TestCancelOtherServiceDoesNotCancelCall(t *testing.T) {
	t.Parallel()
	h := newCancelHarness(t)
	pingStarted := make(chan struct{}, 1)
	pingCanceled := make(chan error, 1)
	otherStarted := make(chan struct{}, 1)
	otherCanceled := make(chan error, 1)
	rpc := connect.NewServer()
	rpc.Register(blockingUnary(testPingProcedure, pingStarted, pingCanceled))
	rpc.Register(blockingUnary(cancelOtherRPC, otherStarted, otherCanceled))
	ids := make(chan string, 8)
	client := h.start(t, rpc, ids, nil)

	pingCtx, cancelPing := context.WithCancel(context.Background())
	defer cancelPing()
	pingDone := callUnaryAsync(pingCtx, client, testSpec())
	<-pingStarted
	pingID := awaitClientStreamID(t, ids)

	// A second call keeps the other service's cancellation subscription busy,
	// so the cross-service publish below is delivered rather than published
	// into an empty subtree.
	otherCtx, cancelOther := context.WithCancel(context.Background())
	defer cancelOther()
	var otherRes wrapperspb.StringValue
	otherSpec := connect.Spec{Procedure: cancelOtherRPC, StreamType: connect.StreamTypeUnary}
	otherDone := make(chan error, 1)
	go func() {
		otherDone <- client.CallUnary(otherCtx, otherSpec, &wrapperspb.StringValue{Value: "payload"}, &otherRes)
	}()
	<-otherStarted

	// The service token in the cancel subject is part of its scope: the other
	// service's subtree must not reach this call even though the ID is exact.
	h.cancel(t, cancelOtherService, pingID)
	requireNothingWithin(t, pingCanceled, 150*time.Millisecond, "cross-service cancellation")
	requireNothingWithin(t, otherCanceled, 0, "the other call to end")

	// Positive control: the owning service's subtree still cancels it. The
	// caller learns nothing from a forged cancel, so it stays pending until its
	// own context ends.
	h.cancel(t, cancelPingService, pingID)
	requireCanceledHandler(t, pingCanceled, "handler cancellation")
	requireNothingWithin(t, otherCanceled, 150*time.Millisecond, "the other call to end")
	requireNothingWithin(t, pingDone, 150*time.Millisecond, "the ping caller to end on its own")
	cancelPing()
	requireCode(t, awaitSignal(t, pingDone, "the ping call to end"), connect.CodeCanceled)
	cancelOther()
	requireCode(t, awaitSignal(t, otherDone, "the other call to end"), connect.CodeCanceled)
}

func TestCancelStormEndsCallOnce(t *testing.T) {
	t.Parallel()
	h := newCancelHarness(t)
	started := make(chan struct{}, 1)
	canceled := make(chan error, 2)
	var serverEnded, clientEnded atomic.Int32
	rpc := connect.NewServer()
	rpc.Register(blockingUnary(testPingProcedure, started, canceled))
	ids := make(chan string, 8)
	client := h.start(t, rpc, ids, func(info StreamMetrics, _ *connect.Error) {
		if !info.Server {
			clientEnded.Add(1)
		}
	}, WithMetrics(Metrics{
		StreamEnded: func(info StreamMetrics, _ *connect.Error) {
			if info.Server {
				serverEnded.Add(1)
			}
		},
	}))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := callUnaryAsync(ctx, client, testSpec())
	<-started
	streamID := awaitClientStreamID(t, ids)

	const storm = 100
	var wg sync.WaitGroup
	errs := make(chan error, storm)
	subject := testSubjectPrefix + "." + cancelPingService + "." + cancelToken + "." + streamID
	for i := 0; i < storm; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- h.raw.Publish(subject, nil)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("publish during storm: %v", err)
		}
	}
	if err := h.raw.Flush(); err != nil {
		t.Fatalf("flush storm: %v", err)
	}

	requireCanceledHandler(t, canceled, "handler cancellation")
	// A forged cancel is silent on the caller: it stays pending until its own
	// context ends.
	requireNothingWithin(t, done, 150*time.Millisecond, "the caller to end on its own")
	cancel()
	requireCode(t, awaitSignal(t, done, "the call to end"), connect.CodeCanceled)
	eventually(t, 5*time.Second, "the StreamEnded callbacks", func() bool {
		return serverEnded.Load() >= 1 && clientEnded.Load() >= 1
	})
	// A second termination would show up as another handler wakeup or another
	// StreamEnded within the same window.
	requireNothingWithin(t, canceled, 150*time.Millisecond, "second handler cancellation")
	if got := serverEnded.Load(); got != 1 {
		t.Fatalf("server StreamEnded callbacks = %d, want 1", got)
	}
	if got := clientEnded.Load(); got != 1 {
		t.Fatalf("client StreamEnded callbacks = %d, want 1", got)
	}
}

// TestCancelSameAccountCanForgeLiveStreamID pins the boundary protocol.md
// §13.3 accepts: streamID is not a credential. Any publisher in the same NATS
// account that may write the service's _cancel subtree can cancel a live call.
// ACLs, not the token format, are the boundary. This test keeps a future
// hardening change deliberate: it must also update the protocol.
func TestCancelSameAccountCanForgeLiveStreamID(t *testing.T) {
	t.Parallel()
	h := newCancelHarness(t)
	started := make(chan struct{}, 1)
	canceled := make(chan error, 1)
	rpc := connect.NewServer()
	rpc.Register(blockingUnary(testPingProcedure, started, canceled))
	ids := make(chan string, 8)
	client := h.start(t, rpc, ids, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := callUnaryAsync(ctx, client, testSpec())
	<-started
	streamID := awaitClientStreamID(t, ids)

	h.cancel(t, cancelPingService, streamID)
	requireCanceledHandler(t, canceled, "handler cancellation")
	// §13.3: the forged cancel ends the handler but the caller is not told; it
	// stays blocked until its own deadline or cancellation.
	requireNothingWithin(t, done, 150*time.Millisecond, "the caller to end on its own")
	cancel()
	requireCode(t, awaitSignal(t, done, "the call to end"), connect.CodeCanceled)
}

// TestCancelErrorIsContextCanceled checks the handler sees cancellation, not a
// deadline: a forged cancel must not be reported as the caller's own timeout.
func TestCancelErrorIsContextCanceled(t *testing.T) {
	t.Parallel()
	h := newCancelHarness(t)
	started := make(chan struct{}, 1)
	canceled := make(chan error, 1)
	rpc := connect.NewServer()
	rpc.Register(blockingUnary(testPingProcedure, started, canceled))
	ids := make(chan string, 8)
	client := h.start(t, rpc, ids, nil)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := callUnaryAsync(ctx, client, testSpec())
	<-started
	h.cancel(t, cancelPingService, awaitClientStreamID(t, ids))

	requireCanceledHandler(t, canceled, "handler cancellation")
	requireNothingWithin(t, done, 150*time.Millisecond, "the caller to end on its own")
	cancel()
	requireCode(t, awaitSignal(t, done, "the call to end"), connect.CodeCanceled)
}
