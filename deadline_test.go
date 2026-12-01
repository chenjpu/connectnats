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
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestServerDeadlineSendsEnd is M6-T7: Connect-Timeout-Ms becomes a handler
// context deadline, the handler observes context.DeadlineExceeded, and the
// client gets an end frame rather than a silent stream (M6-T8's server side).
func TestServerDeadlineSendsEnd(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	handlerErr := make(chan error, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: connect.Spec{Procedure: testPingProcedure, StreamType: connect.StreamTypeBidi},
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			err := stream.Receive(&req)
			handlerErr <- err
			return err
		},
	})
	service, err := legacyMount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testPingProcedure, "bidi")
	call.open(nil, func(h map[string][]string) {
		setHeaderInt(h, headerTimeoutMs, 150)
	})
	call.expect(frameReady)

	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeDeadlineExceeded)
	select {
	case err := <-handlerErr:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("handler Receive = %v, want context.DeadlineExceeded", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("handler was not released by the deadline")
	}
	call.expectSilence()
}

// TestClientDeadlineEndsStream is M6-T7 on the client: when the caller's
// context expires, Receive reports DeadlineExceeded instead of hanging.
func TestClientDeadlineEndsStream(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			<-ctx.Done()
			return ctx.Err()
		},
	})
	client := connect.NewClient(startService(t, server))

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	stream, err := client.CallClientStream(ctx, bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	defer func() { _ = stream.Close() }()

	var msg wrapperspb.StringValue
	err = stream.Receive(&msg)
	switch {
	case err == nil:
		t.Fatal("Receive succeeded, want a deadline failure")
	case errors.Is(err, context.DeadlineExceeded):
		// The local context won the race with the server's end frame.
	default:
		// The server noticed the same deadline first and reported it as an
		// end frame (M6-T7).
		natstest.RequireCode(t, err, connect.CodeDeadlineExceeded)
	}
}

// TestClientCloseCancelsServer is M6-T8: Close publishes cancel, which ends the
// handler's context. The client's own Receive then reports Canceled.
func TestClientCloseCancelsServer(t *testing.T) {
	t.Parallel()
	started := make(chan struct{}, 1)
	handlerErr := make(chan error, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			started <- struct{}{}
			var req wrapperspb.StringValue
			err := stream.Receive(&req)
			handlerErr <- err
			return err
		},
	})
	client := connect.NewClient(startService(t, server))

	stream, err := client.CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	if err := stream.SendHeaders(); err != nil {
		t.Fatalf("SendHeaders: %v", err)
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("handler never started")
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case err := <-handlerErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handler Receive = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("server did not observe the cancel")
	}
	var msg wrapperspb.StringValue
	natstest.RequireCode(t, stream.Receive(&msg), connect.CodeCanceled)
}
