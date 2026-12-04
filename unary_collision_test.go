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
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nuid"
)

// TestUnaryStreamIDCollisionIsRejected pins ADR-031: the client chooses the
// stream ID, so two live unary calls can name the same one. The second must be
// rejected before it installs a route. Overwriting the first would make its
// cancellation reach the wrong call, and the first call's release would delete
// the newer entry.
func TestUnaryStreamIDCollisionIsRejected(t *testing.T) {
	conn, srv := natstest.RunServer(t)
	peer, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatalf("connect peer: %v", err)
	}
	t.Cleanup(peer.Close)

	started := make(chan struct{}, 1)
	canceled := make(chan error, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			started <- struct{}{}
			<-ctx.Done()
			canceled <- ctx.Err()
			return ctx.Err()
		},
	})
	service, err := Mount(conn, server)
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

	serviceName, _, err := splitProcedure(testPingProcedure)
	if err != nil {
		t.Fatalf("splitProcedure: %v", err)
	}

	// Two different transport tokens, one shared stream ID: the server keys the
	// cancel route by the stream ID alone, so this is the collision it must
	// refuse.
	streamID := nuid.Next()
	first := newRawUnaryCallWithStreamID(t, peer, testPingProcedure, streamID)
	first.sendString("first", nil)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("first handler never started")
	}

	second := newRawUnaryCallWithStreamID(t, peer, testPingProcedure, streamID)
	second.sendString("second", nil)
	if err := second.expectError(); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("second call = %v (code %v), want invalid_argument", err, connect.CodeOf(err))
	}
	if got := syncMapLen(&service.cancelRoutes); got != 1 {
		t.Fatalf("cancelRoutes = %d, want 1: the rejected call left a route behind", got)
	}
	service.mu.Lock()
	live := service.unaryLive
	service.mu.Unlock()
	if live != 1 {
		t.Fatalf("unaryLive = %d, want 1: the rejected call kept or released a slot", live)
	}

	// A cancellation addressed to the shared ID must still reach the call that
	// owns the route, not the rejected one.
	if err := peer.Publish(cancelCallSubject(testSubjectPrefix, serviceName, streamID), nil); err != nil {
		t.Fatalf("publish cancel: %v", err)
	}
	if err := peer.Flush(); err != nil {
		t.Fatalf("flush cancel: %v", err)
	}
	select {
	case err := <-canceled:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handler context error = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the first call was not canceled: the route no longer points at it")
	}

	eventually(t, 5*time.Second, "the unary registry drains", func() bool {
		service.mu.Lock()
		live := service.unaryLive
		service.mu.Unlock()
		return live == 0 && syncMapLen(&service.cancelRoutes) == 0
	})
}
