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
