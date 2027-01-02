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
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestImmediateUnaryCancelDoesNotLeakHandler pins the dispatch race between a
// unary request and its service-scoped cancellation broadcast. The client
// cancels right after Send returns, so the request and cancel are published
// back-to-back. The server receives them on two subscription goroutines; a
// cancel handled before registerUnary must still cancel the request once it
// registers instead of dropping and leaving the handler alive.
func TestImmediateUnaryCancelDoesNotLeakHandler(t *testing.T) {
	t.Parallel()
	_, srv := natstest.RunServer(t)
	serviceConn, err := nats.Connect(srv.ClientURL(), nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect service: %v", err)
	}
	t.Cleanup(serviceConn.Close)
	clientConn, err := nats.Connect(srv.ClientURL(), nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	t.Cleanup(clientConn.Close)

	var started atomic.Int32
	handlerErr := make(chan error, 256)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, _ connect.ServerStream) error {
			<-ctx.Done()
			err := ctx.Err()
			handlerErr <- err
			return err
		},
	})
	service, err := Mount(serviceConn, server, WithMetrics(Metrics{
		StreamStarted: func(info StreamMetrics) {
			if info.Server {
				started.Add(1)
			}
		},
	}))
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
	transport, err := NewTransport(clientConn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() {
		if err := transport.Close(); err != nil {
			t.Errorf("Transport.Close: %v", err)
		}
	})

	const iterations = 200
	for i := 0; i < iterations; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		stream, err := transport.NewClientStream(ctx, testSpec())
		if err != nil {
			cancel()
			t.Fatalf("iteration %d NewClientStream: %v", i, err)
		}
		if err := stream.Send(wrapperspb.String("x")); err != nil {
			cancel()
			t.Fatalf("iteration %d Send: %v", i, err)
		}
		cancel()
		if err := clientConn.Flush(); err != nil {
			t.Fatalf("iteration %d Flush: %v", i, err)
		}
		var res wrapperspb.StringValue
		if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeCanceled {
			t.Fatalf("iteration %d Receive: %v, want canceled", i, err)
		}
		if err := stream.Close(); err != nil {
			t.Fatalf("iteration %d Close: %v", i, err)
		}

		deadline := time.Now().Add(2 * time.Second)
		for started.Load() < int32(i+1) && time.Now().Before(deadline) {
			time.Sleep(100 * time.Microsecond)
		}
		if started.Load() < int32(i+1) {
			t.Fatalf("iteration %d: server never dispatched the request", i)
		}
		for service.cancelRouteCount() != 0 && time.Now().Before(deadline) {
			time.Sleep(100 * time.Microsecond)
		}
		if got := service.cancelRouteCount(); got != 0 {
			t.Fatalf("iteration %d: %d unary handler(s) survived an immediate cancel", i, got)
		}
		select {
		case err := <-handlerErr:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("iteration %d handler context ended with %v, want context.Canceled", i, err)
			}
		case <-time.After(time.Second):
			t.Fatalf("iteration %d: handler did not observe cancellation", i)
		}
	}
}

// TestPendingUnaryCancelCancelsLateRegistration pins the deterministic half of
// the same race: a cancel broadcast processed before its request registers is
// retained briefly and applied when the request arrives on a later dispatch.
func TestPendingUnaryCancelCancelsLateRegistration(t *testing.T) {
	t.Parallel()
	h := newCancelHarness(t)
	started := make(chan struct{}, 1)
	canceled := make(chan error, 1)
	rpc := connect.NewServer()
	rpc.Register(blockingUnary(testPingProcedure, started, canceled))
	service, err := Mount(h.conn, rpc)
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

	const streamID = "early-cancel"
	call := newRawUnaryCallWithStreamID(t, h.raw, testPingProcedure, streamID)
	h.cancel(t, cancelPingService, streamID)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		service.mu.Lock()
		_, pending := service.pendingCancels[pendingCancelKey{
			service:  cancelPingService,
			streamID: streamID,
		}]
		service.mu.Unlock()
		if pending {
			break
		}
		time.Sleep(time.Millisecond)
	}
	service.mu.Lock()
	_, pending := service.pendingCancels[pendingCancelKey{
		service:  cancelPingService,
		streamID: streamID,
	}]
	service.mu.Unlock()
	if !pending {
		t.Fatal("cancel was not retained before the request registered")
	}

	call.sendString("hi", nil)
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("handler did not start")
	}
	requireCanceledHandler(t, canceled, "the pending cancel to reach the handler")
	eventually(t, 2*time.Second, "the canceled call to drain", func() bool {
		return service.cancelRouteCount() == 0
	})
	call.expectSilence()

	service.mu.Lock()
	remaining := len(service.pendingCancels)
	service.mu.Unlock()
	if remaining != 0 {
		t.Fatalf("pending cancels after consumption = %d, want 0", remaining)
	}
}

// TestPendingCancelTableIsBoundedAndExpires pins the cache's resource bounds:
// live entries expire, a full table evicts expired entries before refusing a
// new one, and the table never exceeds its limit.
func TestPendingCancelTableIsBoundedAndExpires(t *testing.T) {
	t.Parallel()
	service := &Service{}
	now := time.Now()
	service.mu.Lock()
	for i := 0; i < pendingCancelLimit+50; i++ {
		service.rememberPendingCancelLocked(cancelPingService, fmt.Sprintf("stream-%d", i), now)
	}
	full := len(service.pendingCancels)
	service.mu.Unlock()
	if full != pendingCancelLimit {
		t.Fatalf("pending table size = %d, want limit %d", full, pendingCancelLimit)
	}

	service.mu.Lock()
	live := service.consumePendingCancelLocked(cancelPingService, "stream-0", now)
	expired := service.consumePendingCancelLocked(
		cancelPingService,
		"stream-1",
		now.Add(pendingCancelTTL+time.Millisecond),
	)
	service.pendingCancels = nil
	for i := 0; i < pendingCancelLimit; i++ {
		service.rememberPendingCancelLocked(cancelPingService, fmt.Sprintf("expired-%d", i), now)
	}
	service.rememberPendingCancelLocked(
		cancelPingService,
		"fresh",
		now.Add(pendingCancelTTL+time.Second),
	)
	pruned := len(service.pendingCancels)
	_, freshPresent := service.pendingCancels[pendingCancelKey{
		service:  cancelPingService,
		streamID: "fresh",
	}]
	service.mu.Unlock()
	if !live {
		t.Fatal("live pending cancel was not consumed")
	}
	if expired {
		t.Fatal("expired pending cancel was reported live")
	}
	if pruned != 1 || !freshPresent {
		t.Fatalf("pending table after pruning expired entries = %d (fresh present %t), want 1 fresh entry", pruned, freshPresent)
	}
}

// TestPendingCancelFullTableThrottlesPruneScans pins N16: once a full table has
// scanned, another miss inside pendingCancelPruneInterval must not walk the
// whole table again under mu. The next scan after the interval prunes expired
// entries and admits the new key.
func TestPendingCancelFullTableThrottlesPruneScans(t *testing.T) {
	t.Parallel()
	service := &Service{}
	now := time.Now()
	service.mu.Lock()
	defer service.mu.Unlock()
	for i := 0; i < pendingCancelLimit; i++ {
		service.rememberPendingCancelLocked(cancelPingService, fmt.Sprintf("fill-%d", i), now)
	}
	service.rememberPendingCancelLocked(cancelPingService, "scan-trigger", now)
	if service.pendingCancelPruneAt.IsZero() {
		t.Fatal("the first full-table miss did not record a prune scan")
	}
	// Expire every entry without moving the prune timestamp, then make a miss
	// inside the throttle window: no scan may run and the new key is dropped.
	for key := range service.pendingCancels {
		service.pendingCancels[key] = now
	}
	within := now.Add(pendingCancelPruneInterval / 2)
	service.rememberPendingCancelLocked(cancelPingService, "within-window", within)
	if got := len(service.pendingCancels); got != pendingCancelLimit {
		t.Fatalf("table size inside throttle window = %d, want %d: a scan pruned entries too early", got, pendingCancelLimit)
	}
	withinKey := pendingCancelKey{service: cancelPingService, streamID: "within-window"}
	if _, ok := service.pendingCancels[withinKey]; ok {
		t.Fatal("a new pending cancel was admitted inside the throttle window")
	}

	after := now.Add(pendingCancelPruneInterval)
	service.rememberPendingCancelLocked(cancelPingService, "after-window", after)
	if got := len(service.pendingCancels); got != 1 {
		t.Fatalf("table size after throttle window = %d, want 1 pruned entry", got)
	}
	afterKey := pendingCancelKey{service: cancelPingService, streamID: "after-window"}
	if _, ok := service.pendingCancels[afterKey]; !ok {
		t.Fatal("the new pending cancel was not admitted after the throttle window")
	}
}
