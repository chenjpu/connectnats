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
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestRegistryNeverExceedsMaxConcurrent pins the order that bounds every
// service-side table: acquire a slot first, register the call second. The
// mixed burst makes both the single-message and the frame form compete for the
// same semaphore, which is the documented default.
//
// Rejections arrive differently per form: a single-message unary call reports
// ResourceExhausted from CallUnary, while a frame call opens a stream and
// reports it from the first Receive. Both are checked, so a regression that
// queues instead of rejecting cannot hide behind the frame form.
func TestRegistryNeverExceedsMaxConcurrent(t *testing.T) {
	const (
		limit = 64
		calls = 2000
	)

	conn, _ := natstest.RunServer(t)
	release := make(chan struct{})
	var started atomic.Int64

	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			started.Add(1)
			<-release
			return stream.Send(wrapperspb.String("ok"))
		},
	})
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			started.Add(1)
			<-release
			return stream.Send(wrapperspb.Int32(1))
		},
	})

	service, err := Mount(conn, server, WithMaxConcurrentCalls(limit))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	// No client-side limit: the test isolates the server semaphore.
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := service.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
		if err := transport.Close(); err != nil {
			t.Errorf("Transport.Close: %v", err)
		}
	})

	client := connect.NewClient(transport)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	var peak atomic.Int64
	stopSampling := make(chan struct{})
	var sampler sync.WaitGroup
	sampler.Add(1)
	go func() {
		defer sampler.Done()
		for {
			select {
			case <-stopSampling:
				return
			default:
			}
			size := int64(serviceRegistryEntries(service))
			for {
				old := peak.Load()
				if size <= old || peak.CompareAndSwap(old, size) {
					break
				}
			}
			runtime.Gosched()
		}
	}()

	var (
		rejects  atomic.Int64
		admitted atomic.Int64
	)
	var admittedMu sync.Mutex
	var admittedStreams []connect.ClientStream
	var callsDone sync.WaitGroup
	for i := 0; i < calls; i++ {
		callsDone.Add(1)
		go func(i int) {
			defer callsDone.Done()
			if i%2 == 0 {
				err := client.CallUnary(ctx, testSpec(), wrapperspb.String("hold"), &wrapperspb.StringValue{})
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					requireExhausted(t, err)
					rejects.Add(1)
					return
				}
				admitted.Add(1)
				return
			}
			stream, err := client.CallServerStream(ctx, serverStreamSpec(), wrapperspb.Int32(1))
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				requireExhausted(t, err)
				rejects.Add(1)
				return
			}
			var msg wrapperspb.Int32Value
			if err := stream.Receive(&msg); err != nil {
				if ctx.Err() != nil {
					return
				}
				requireExhausted(t, err)
				rejects.Add(1)
				return
			}
			admitted.Add(1)
			admittedMu.Lock()
			admittedStreams = append(admittedStreams, stream)
			admittedMu.Unlock()
		}(i)
	}

	// Every admitted handler is blocked on release. The excess calls must have
	// failed already, so the admitted count is exactly the limit. This is also
	// the no-queue assertion: a queued call would neither reject nor start.
	eventually(t, 20*time.Second, "every admitted handler starts", func() bool {
		return started.Load() >= limit
	})
	if got := started.Load(); got != limit {
		t.Fatalf("handlers started = %d, want %d", got, limit)
	}
	eventually(t, 20*time.Second, "all excess calls return ResourceExhausted", func() bool {
		return rejects.Load() == calls-limit
	})

	close(stopSampling)
	sampler.Wait()
	if got := peak.Load(); got > limit {
		t.Fatalf("registry peak = %d, want <= %d", got, limit)
	}

	close(release)
	callsDone.Wait()

	admittedMu.Lock()
	for _, stream := range admittedStreams {
		if err := stream.Close(); err != nil {
			t.Errorf("accepted stream Close: %v", err)
		}
	}
	admittedMu.Unlock()

	eventually(t, 15*time.Second, "registries drain after the handlers return", func() bool {
		return registrySnapshotOf(service, transport) == registrySnapshot{}
	})
}

func requireExhausted(t *testing.T, err error) {
	t.Helper()
	if code := connect.CodeOf(err); code != connect.CodeResourceExhausted {
		t.Errorf("call error = %v (code %v), want resource_exhausted", err, code)
	}
}

// serviceRegistryEntries counts the service-side calls that hold a concurrency
// slot: frame streams in the active set plus single-message calls in
// cancelRoutes. poolRoutes mirrors streams one-to-one, so it is not added.
func serviceRegistryEntries(service *Service) int {
	service.mu.Lock()
	streams := len(service.streams)
	service.mu.Unlock()
	return streams + syncMapLen(&service.cancelRoutes)
}
