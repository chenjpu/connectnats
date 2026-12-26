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
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func waitServerUnaryReleased(t *testing.T, service *Service) {
	t.Helper()
	eventually(t, 5*time.Second, "the server unary call to release", func() bool {
		service.mu.Lock()
		live, routes := service.unaryLive, len(service.cancelRoutes)
		service.mu.Unlock()
		if live != 0 || routes != 0 {
			return false
		}
		if !service.acquire() {
			return false
		}
		service.release()
		return true
	})
}

func countServerEnds(recorder *metricsRecorder, procedure string) int {
	_, ended, _ := recorder.snapshot()
	count := 0
	for _, end := range ended {
		if end.info.Server && end.info.Procedure == procedure {
			count++
		}
	}
	return count
}

// TestServerUnaryConnectionCloseCancelsHandler pins that losing the server's
// NATS connection ends an in-flight single-message unary call, even when the
// caller gave no deadline and the handler is simply waiting on its context.
func TestServerUnaryConnectionCloseCancelsHandler(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	started := make(chan struct{})
	finished := make(chan error, 1)
	rpc := connect.NewServer()
	rpc.Register(shutdownMethod(testPingProcedure, started, func(ctx context.Context) error {
		<-ctx.Done()
		finished <- ctx.Err()
		return ctx.Err()
	}))
	service, transport, serverConn, _ := startServicePoolPair(
		t,
		rpc,
		WithMetrics(recorder.metrics()),
		WithMaxConcurrentCalls(1),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := transport.NewClientStream(ctx, testSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	if err := stream.Send(&wrapperspb.StringValue{Value: "hi"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	awaitClosed(t, started, "the unary handler to start")

	serverConn.Close()
	select {
	case err := <-finished:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handler context error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler was not canceled after the server connection closed")
	}

	waitServerUnaryReleased(t, service)
	if got := service.SubscriptionCount(); got != 0 {
		t.Errorf("SubscriptionCount after connection close = %d, want 0", got)
	}
	end := recorder.findEnd(t, true, testPingProcedure)
	if connect.CodeOf(end.err) != connect.CodeUnavailable {
		t.Fatalf("server StreamEnded outcome = %v, want unavailable", end.err)
	}
	if got := countServerEnds(recorder, testPingProcedure); got != 1 {
		t.Errorf("server StreamEnded calls = %d, want 1", got)
	}

	// The client connection is still healthy, so only the client's own context
	// release ends its half of the call.
	cancel()
	var res wrapperspb.StringValue
	if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeCanceled {
		t.Fatalf("client Receive after cancel = %v, want canceled", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestServerUnaryConnectionCloseDuringShutdownEndsOnce makes connection loss
// race Service.Shutdown while the handler is held after its context ended. The
// call must be aborted once, with one StreamEnded callback.
func TestServerUnaryConnectionCloseDuringShutdownEndsOnce(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	started := make(chan struct{})
	release := make(chan struct{})
	finished := make(chan struct{})
	var releaseOnce sync.Once
	releaseHandler := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseHandler()

	rpc := connect.NewServer()
	rpc.Register(shutdownMethod(testPingProcedure, started, func(ctx context.Context) error {
		<-ctx.Done()
		<-release
		close(finished)
		return ctx.Err()
	}))
	service, transport, serverConn, _ := startServicePoolPair(
		t,
		rpc,
		WithMetrics(recorder.metrics()),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := transport.NewClientStream(ctx, testSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	if err := stream.Send(&wrapperspb.StringValue{Value: "hi"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	awaitClosed(t, started, "the unary handler to start")

	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- service.Shutdown(context.Background()) }()
	eventually(t, 5*time.Second, "Shutdown to abort the unary call", func() bool {
		service.mu.Lock()
		var call *serverUnaryCall
		for _, live := range service.cancelRoutes {
			call = live
		}
		service.mu.Unlock()
		if call == nil {
			return false
		}
		call.mu.Lock()
		aborted := call.aborted
		call.mu.Unlock()
		return aborted
	})

	serverConn.Close()
	select {
	case <-service.poolDone:
	case <-time.After(5 * time.Second):
		t.Fatal("pool demux did not exit after the connection closed")
	}
	releaseHandler()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not return after release")
	}
	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("Shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Shutdown did not return after the handler exited")
	}
	waitServerUnaryReleased(t, service)
	end := recorder.findEnd(t, true, testPingProcedure)
	if connect.CodeOf(end.err) != connect.CodeUnavailable {
		t.Fatalf("server StreamEnded outcome = %v, want unavailable", end.err)
	}
	if got := countServerEnds(recorder, testPingProcedure); got != 1 {
		t.Errorf("server StreamEnded calls = %d, want 1", got)
	}
	if got := service.SubscriptionCount(); got != 0 {
		t.Errorf("SubscriptionCount after shutdown = %d, want 0", got)
	}

	// Whether Shutdown's status response reached the client before the server
	// connection closed is a race; closing the client only exercises its local
	// cleanup here.
	cancel()
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestServerUnaryConnectionCloseDoesNotWaitForIgnoringHandler checks that
// closePool cancels the handler context and returns even if the handler ignores
// it; the call's residue is still bounded by the documented handler contract.
func TestServerUnaryConnectionCloseDoesNotWaitForIgnoringHandler(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	started := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseHandler := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseHandler()

	rpc := connect.NewServer()
	rpc.Register(shutdownMethod(testPingProcedure, started, func(context.Context) error {
		<-release
		return context.Canceled
	}))
	service, transport, serverConn, _ := startServicePoolPair(
		t,
		rpc,
		WithMetrics(recorder.metrics()),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := transport.NewClientStream(ctx, testSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	if err := stream.Send(&wrapperspb.StringValue{Value: "hi"}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	awaitClosed(t, started, "the unary handler to start")

	serverConn.Close()
	select {
	case <-service.poolDone:
	case <-time.After(5 * time.Second):
		t.Fatal("pool demux blocked on a handler that ignores its context")
	}
	service.mu.Lock()
	live, routes := service.unaryLive, len(service.cancelRoutes)
	service.mu.Unlock()
	if live != 1 || routes != 1 {
		t.Fatalf("live unary calls = %d, routes = %d, want 1 and 1 before handler returns", live, routes)
	}

	releaseHandler()
	waitServerUnaryReleased(t, service)
	end := recorder.findEnd(t, true, testPingProcedure)
	if connect.CodeOf(end.err) != connect.CodeUnavailable {
		t.Fatalf("server StreamEnded outcome = %v, want unavailable", end.err)
	}

	cancel()
	var res wrapperspb.StringValue
	if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeCanceled {
		t.Fatalf("client Receive after cancel = %v, want canceled", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestServerUnaryPoolClosedRejectsRegistration(t *testing.T) {
	t.Parallel()
	service := &Service{cancelRoutes: make(map[string]*serverUnaryCall)}
	if pending, err := service.registerUnary(&serverUnaryCall{streamID: "first"}); err != nil || pending {
		t.Fatalf("registerUnary before pool close: pending=%v err=%v", pending, err)
	}
	service.mu.Lock()
	service.poolClosed = true
	service.mu.Unlock()
	if pending, err := service.registerUnary(&serverUnaryCall{streamID: "second"}); connect.CodeOf(err) != connect.CodeUnavailable || pending {
		t.Fatalf("registerUnary after pool close: pending=%v err=%v, want unavailable", pending, err)
	}
	if got := len(service.cancelRoutes); got != 1 {
		t.Errorf("cancelRoutes = %d, want 1", got)
	}
	if got := service.unaryLive; got != 1 {
		t.Errorf("unaryLive = %d, want 1", got)
	}
}
