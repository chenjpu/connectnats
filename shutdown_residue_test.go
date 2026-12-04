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
	"log/slog"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestShutdownTimeoutLogsResidualCalls pins ADR-032: a handler that ignores its
// canceled context keeps its route and concurrency slot, and the library must
// not pretend otherwise. Shutdown returns the context error and, with a logger,
// records exactly how many calls were still registered. Once the handlers
// return, the residue drains and a later Shutdown completes.
func TestShutdownTimeoutLogsResidualCalls(t *testing.T) {
	conn, _ := natstest.RunServer(t)
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))

	var releaseOnce sync.Once
	release := make(chan struct{})
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)

	streamStarted := make(chan struct{}, 1)
	unaryStarted := make(chan struct{}, 1)

	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			streamStarted <- struct{}{}
			// Deliberately ignores the canceled context: this is the handler
			// contract violation that leaves residue behind.
			<-release
			return nil
		},
	})
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			unaryStarted <- struct{}{}
			<-release
			return nil
		},
	})

	service, err := Mount(conn, server, WithLogger(logger))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() {
		// The release above runs first (cleanups are LIFO), so this drain can
		// complete instead of blocking on the stuck handlers.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = service.Shutdown(ctx)
	})
	transport, err := NewTransport(conn, WithLogger(logger))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	client := connect.NewClient(transport)

	ctx := context.Background()
	stream, err := client.CallServerStream(
		ctx,
		serverStreamSpec(),
		&wrapperspb.StringValue{Value: "frame"},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	unaryDone := make(chan error, 1)
	go func() {
		var out wrapperspb.StringValue
		unaryDone <- client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "unary"}, &out)
	}()

	waitStarted(t, streamStarted, "streaming handler")
	waitStarted(t, unaryStarted, "unary handler")

	shutdownCtx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	if err := service.Shutdown(shutdownCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown = %v, want context.DeadlineExceeded", err)
	}

	// The record is written before Shutdown returns, so it is already visible.
	requireLogged(t, logs.String(),
		`msg="`+msgShutdownResidue+`"`,
		"streams=1",
		"unary_calls=1",
		"cancel_routes=1",
	)

	// The residue is explainable, not permanent: releasing the handlers ends
	// both calls, and the tables return to their baseline.
	unblock()
	select {
	case err := <-unaryDone:
		natstest.RequireCode(t, err, connect.CodeUnavailable)
	case <-time.After(5 * time.Second):
		t.Fatal("the unary call did not observe the shutdown")
	}
	eventually(t, 5*time.Second, "the service registry drains after the handlers return", func() bool {
		service.mu.Lock()
		streams, unary := len(service.streams), service.unaryLive
		service.mu.Unlock()
		return streams == 0 && unary == 0 && syncMapLen(&service.cancelRoutes) == 0
	})
	if err := service.Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown after the drain: %v", err)
	}
}

func waitStarted(t *testing.T, started <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s did not start", what)
	}
}
