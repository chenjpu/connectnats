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
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestTransportMaxConcurrentCalls checks the client half: a Transport running
// its limit rejects the next stream with ResourceExhausted, and closing a
// stream returns the slot.
func TestTransportMaxConcurrentCalls(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	transport, err := legacyNewTransport(conn, WithMaxConcurrentCalls(1))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}

	first, err := transport.NewClientStream(context.Background(), serverStreamSpec())
	if err != nil {
		t.Fatalf("first NewClientStream: %v", err)
	}

	subsBefore := conn.NumSubscriptions()
	second, err := transport.NewClientStream(context.Background(), serverStreamSpec())
	if connect.CodeOf(err) != connect.CodeResourceExhausted {
		t.Fatalf("second NewClientStream error = %v, want resource_exhausted", err)
	}
	if second != nil {
		t.Fatalf("second NewClientStream = %v, want nil", second)
	}
	if subsAfter := conn.NumSubscriptions(); subsAfter != subsBefore {
		t.Fatalf("subscriptions = %d after the rejection, want %d", subsAfter, subsBefore)
	}

	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	third, err := transport.NewClientStream(context.Background(), serverStreamSpec())
	if err != nil {
		t.Fatalf("NewClientStream after Close: %v", err)
	}
	_ = third.Close()
}

// TestTransportMaxConcurrentCallsUnlimited checks that zero disables the
// client-side cap.
func TestTransportMaxConcurrentCallsUnlimited(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	transport, err := legacyNewTransport(conn, WithMaxConcurrentCalls(0))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}

	const streams = 8
	open := make([]connect.ClientStream, 0, streams)
	for i := 0; i < streams; i++ {
		stream, err := transport.NewClientStream(context.Background(), serverStreamSpec())
		if err != nil {
			t.Fatalf("NewClientStream %d: %v", i, err)
		}
		open = append(open, stream)
	}
	for _, stream := range open {
		_ = stream.Close()
	}
}

// TestServerMaxConcurrentCallsUnlimited checks that zero disables the server
// cap instead of rejecting every call.
func TestServerMaxConcurrentCallsUnlimited(t *testing.T) {
	t.Parallel()
	const concurrent = 4
	var entered atomic.Int32
	allIn := make(chan struct{})
	release := make(chan struct{})
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			if entered.Add(1) == concurrent {
				close(allIn)
			}
			<-release
			return stream.Send(&wrapperspb.StringValue{Value: "ok"})
		},
	})
	transport := startService(t, server, WithMaxConcurrentCalls(0))

	errs := make(chan error, concurrent)
	for i := 0; i < concurrent; i++ {
		go func() {
			var res wrapperspb.StringValue
			errs <- connect.NewClient(transport).CallUnary(
				context.Background(),
				testSpec(),
				&wrapperspb.StringValue{Value: "hi"},
				&res,
			)
		}()
	}
	select {
	case <-allIn:
	case <-time.After(5 * time.Second):
		t.Fatal("handlers did not run concurrently with the limit disabled")
	}
	close(release)
	for i := 0; i < concurrent; i++ {
		if err := <-errs; err != nil {
			t.Errorf("CallUnary: %v", err)
		}
	}
}
