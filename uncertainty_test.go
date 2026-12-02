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
	"github.com/chenjpu/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestCommittedButCanceled pins the row of the uncertainty table that matters
// most: the handler applied the request and then lost the caller before it
// could answer. The caller can only observe Canceled, so it must not infer
// that the business operation did not happen.
//
// That no frame follows a cancel is covered separately by
// TestServerFramesAfterCancelInvisible; this test records the business-side
// commit and the client-side failure in the same RPC.
func TestCommittedButCanceled(t *testing.T) {
	t.Parallel()
	committed := make(chan struct{})
	handlerErr := make(chan error, 1)
	// Canceling before the client has processed the server's ready frame lands
	// in the opening grace window (protocol.md §10.5): the cancel frame is
	// deliberately delayed by up to five seconds, which is exactly this test's
	// observation timeout. Wait for ready so the cancel is immediate and the
	// test measures the post-commit path rather than the grace path.
	ready := make(chan struct{}, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				handlerErr <- err
				return err
			}
			// The request is applied. Everything after this point is
			// transport bookkeeping the caller may never observe.
			close(committed)
			<-ctx.Done()
			handlerErr <- ctx.Err()
			return ctx.Err()
		},
	})
	transport := startService(t, server,
		WithMetrics(Metrics{
			StreamReady: func(info StreamMetrics, _ time.Duration) {
				if info.Server {
					return
				}
				select {
				case ready <- struct{}{}:
				default:
				}
			},
		}),
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream, err := connect.NewClient(transport).CallClientStream(ctx, bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	defer func() { _ = stream.Close() }()
	if err := stream.Send(&wrapperspb.StringValue{Value: "commit"}); err != nil {
		t.Fatalf("Send: %v", err)
	}

	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("client never observed the server's ready frame")
	}

	select {
	case <-committed:
	case <-time.After(5 * time.Second):
		t.Fatal("handler never applied the request")
	}

	// The caller gives up after the commit. There is no protocol signal that
	// can tell it the business operation succeeded.
	cancel()
	var res wrapperspb.StringValue
	err = stream.Receive(&res)
	natstest.RequireCode(t, err, connect.CodeCanceled)

	select {
	case got := <-handlerErr:
		if !errors.Is(got, context.Canceled) {
			t.Fatalf("handler error = %v, want context.Canceled", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler did not observe the cancel")
	}
}

// lostResponseServer mounts a unary method whose handler never answers: it
// records that it ran, waits for its context to end, and returns. That is what
// an instance crash or a response lost in flight looks like to the caller: the
// connection stays healthy and no frame ever arrives.
func lostResponseServer(t *testing.T) *Transport {
	t.Helper()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			<-ctx.Done()
			return ctx.Err()
		},
	})
	return startService(t, server)
}

// TestUnaryLostResponseHonorsDeadline pins the deployment rule for the row of
// the uncertainty table that has no transport-level fallback: unary calls have
// no keepalive, so a lost response only ends when the caller's deadline fires.
func TestUnaryLostResponseHonorsDeadline(t *testing.T) {
	t.Parallel()
	transport := lostResponseServer(t)
	client := connect.NewClient(transport)

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	var res wrapperspb.StringValue
	err := client.CallUnary(ctx, testSpec(), wrapperspb.String("lost"), &res)
	natstest.RequireCode(t, err, connect.CodeDeadlineExceeded)
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("call returned %v after %v, want the deadline to end it promptly", err, elapsed)
	}
}

// TestUnaryWithoutDeadlineBlocks shows the other half of the same rule: without
// a deadline the call never returns on its own. It stays blocked until the
// caller cancels, and the cancel can only report Canceled, not whether the
// handler ran. The test observes "still blocked" for a short window instead of
// waiting forever.
func TestUnaryWithoutDeadlineBlocks(t *testing.T) {
	t.Parallel()
	transport := lostResponseServer(t)
	client := connect.NewClient(transport)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		var res wrapperspb.StringValue
		done <- client.CallUnary(ctx, testSpec(), wrapperspb.String("lost"), &res)
	}()

	select {
	case err := <-done:
		t.Fatalf("unary call returned %v without a response or deadline", err)
	case <-time.After(200 * time.Millisecond):
	}

	cancel()
	select {
	case err := <-done:
		natstest.RequireCode(t, err, connect.CodeCanceled)
	case <-time.After(5 * time.Second):
		t.Fatal("unary call did not end after cancel")
	}
}
