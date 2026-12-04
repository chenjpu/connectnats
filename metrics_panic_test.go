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
	"github.com/chenjpu/connectnats/internal/natstest"
)

// TestMetricsPanicDuringConstructionReleasesTheSlot pins task I. Both client
// constructors attach the call to the transport and then run Metrics
// callbacks before returning it. If StreamStarted panics, the caller never
// receives the call, so nothing else can release its route or its concurrency
// slot: the transport would keep the entry forever and Close would wait on
// drained forever. The panic must still reach the caller.
func TestMetricsPanicDuringConstructionReleasesTheSlot(t *testing.T) {
	conn, _ := natstest.RunServer(t)
	cases := []struct {
		name      string
		construct func(*Transport)
	}{
		{"unary", func(transport *Transport) {
			_, _ = newUnaryCall(context.Background(), transport, testSpec())
		}},
		{"stream", func(transport *Transport) {
			_, _ = transport.NewClientStream(context.Background(), serverStreamSpec())
		}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			var started, ended atomic.Int64
			transport, err := NewTransport(
				conn,
				WithMaxConcurrentCalls(1),
				WithMetrics(Metrics{
					StreamStarted: func(StreamMetrics) {
						started.Add(1)
						panic("metrics callback panicked")
					},
					StreamEnded: func(StreamMetrics, *connect.Error) { ended.Add(1) },
				}),
			)
			if err != nil {
				t.Fatalf("NewTransport: %v", err)
			}
			// Bounded: under a regression the leak keeps Close waiting on a
			// stream that no longer exists, and a hanging cleanup would hide
			// the assertion that already failed.
			t.Cleanup(func() {
				closed := make(chan struct{})
				go func() {
					_ = transport.Close()
					close(closed)
				}()
				select {
				case <-closed:
				case <-time.After(5 * time.Second):
				}
			})

			func() {
				defer func() {
					if recovered := recover(); recovered == nil {
						t.Fatal("constructor returned normally, want the callback panic")
					}
				}()
				testCase.construct(transport)
			}()

			transport.mu.Lock()
			streams, pending := len(transport.streams), transport.pending
			transport.mu.Unlock()
			if streams != 0 || pending != 0 {
				t.Fatalf("after the panic: %d streams, %d pending, want 0 and 0", streams, pending)
			}
			if got := syncMapLen(&transport.routes); got != 0 {
				t.Fatalf("after the panic: %d routes, want 0", got)
			}
			if got := started.Load(); got != 1 {
				t.Fatalf("StreamStarted calls = %d, want 1", got)
			}
			if got := ended.Load(); got != 1 {
				t.Fatalf("StreamEnded calls = %d, want 1: a started stream must also end", got)
			}

			// The limit is one, so a leaked slot would make this reservation
			// fail with ResourceExhausted.
			if err := transport.reserve(); err != nil {
				t.Fatalf("reserve after the panic: %v", err)
			}
			transport.abandon()

			closed := make(chan struct{})
			go func() {
				_ = transport.Close()
				close(closed)
			}()
			select {
			case <-closed:
			case <-time.After(5 * time.Second):
				t.Fatal("Close did not return after a constructor panicked")
			}
		})
	}
}
