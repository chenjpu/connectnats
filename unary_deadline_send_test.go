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
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestUnaryMaxCallDurationRejectsLateSend pins F-006 (ADR-102): a unary handler
// that ignores its context past WithMaxCallDuration must not publish a late
// success. The deadline verdict reaches the caller while the handler is still
// blocked, and a later Send returns an error instead of a success.
func TestUnaryMaxCallDurationRejectsLateSend(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	handlerSend := make(chan error, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			<-release
			err := stream.Send(&wrapperspb.StringValue{Value: "late"})
			handlerSend <- err
			return err
		},
	})
	service, err := Mount(conn, server, WithMaxCallDuration(50*time.Millisecond))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var res wrapperspb.StringValue
	result := make(chan error, 1)
	go func() {
		result <- connect.NewClient(transport).CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "x"}, &res)
	}()
	select {
	case err := <-result:
		natstest.RequireCode(t, err, connect.CodeDeadlineExceeded)
	case <-time.After(500 * time.Millisecond):
		unblock()
		t.Fatal("the unary call did not end when WithMaxCallDuration expired")
	}
	unblock()
	select {
	case err := <-handlerSend:
		if err == nil {
			t.Fatal("Send succeeded after the unary call deadline expired")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not return after release")
	}
}

// TestUnaryOnDeadlineIgnoresNonDeadlineCancel covers the branch where the
// server-capped call context ends for a reason other than its deadline (peer
// cancel or Shutdown). onDeadline must not publish a deadline verdict.
func TestUnaryOnDeadlineIgnoresNonDeadlineCancel(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	call := &serverUnaryCall{ctx: ctx, cancel: cancel}
	cancel()
	call.onDeadline()
	call.mu.Lock()
	aborted, published := call.aborted, call.publishedErr
	call.mu.Unlock()
	if aborted || published != nil {
		t.Fatalf("onDeadline aborted a non-deadline cancellation: aborted=%v published=%v", aborted, published)
	}
}

// TestUnaryMaxCallDurationSilentHandlerReturn pins the other half of F-006: a
// handler that waits for ctx.Done and returns nil (without ctx.Err) must still
// yield DeadlineExceeded through the server cap, not Unimplemented.
func TestUnaryMaxCallDurationSilentHandlerReturn(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			<-ctx.Done()
			return nil
		},
	})
	service, err := Mount(conn, server, WithMaxCallDuration(50*time.Millisecond))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var res wrapperspb.StringValue
	err = connect.NewClient(transport).CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "x"}, &res)
	natstest.RequireCode(t, err, connect.CodeDeadlineExceeded)
}
