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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestConcurrentStreamsBoundWindowGoroutinesAndRetire opens many bidi streams
// at once and pins the three resource bounds that make a concurrent streaming
// deployment safe: each server may send only its advertised message window
// before credit blocks it, the per-stream goroutines stay within the known
// reader/handler set, and closing the calls returns the registries, goroutines
// and live heap to their pre-test level.
func TestConcurrentStreamsBoundWindowGoroutinesAndRetire(t *testing.T) {
	const (
		streamCount = 64
		window      = 4
	)
	done := make(chan error, streamCount)
	var serverSent atomic.Int64
	rpc := connect.NewServer()
	rpc.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) (retErr error) {
			defer func() { done <- retErr }()
			var req wrapperspb.Int32Value
			if err := stream.Receive(&req); err != nil {
				return err
			}
			// The client never reads, so no credit ever arrives: only the
			// advertised window's worth of sends can complete before Send
			// blocks. The response queue has control slack for ready, so the
			// window frames fit without overflowing the stream.
			for i := 0; i < window*2; i++ {
				if err := stream.Send(&wrapperspb.Int32Value{Value: req.Value}); err != nil {
					return err
				}
				serverSent.Add(1)
			}
			return nil
		},
	})
	service, transport, _, _ := startServicePoolPair(t, rpc, WithWindow(window))
	before := sampleSoakResources()

	streams := make([]connect.ClientStream, streamCount)
	openErrs := make(chan error, streamCount)
	var opening sync.WaitGroup
	for i := 0; i < streamCount; i++ {
		opening.Add(1)
		go func(index int) {
			defer opening.Done()
			stream, err := transport.NewClientStream(context.Background(), bidiSpec())
			if err != nil {
				openErrs <- fmt.Errorf("stream %d open: %w", index, err)
				return
			}
			streams[index] = stream
			if err := stream.Send(&wrapperspb.Int32Value{Value: int32(index)}); err != nil {
				openErrs <- fmt.Errorf("stream %d send: %w", index, err)
				return
			}
		}(i)
	}
	opening.Wait()
	close(openErrs)
	for err := range openErrs {
		if err != nil {
			t.Fatal(err)
		}
	}
	opened := 0
	for _, stream := range streams {
		if stream != nil {
			opened++
		}
	}
	if opened != streamCount {
		t.Fatalf("opened %d streams, want %d", opened, streamCount)
	}

	wantSent := int64(streamCount * window)
	deadline := time.Now().Add(5 * time.Second)
	for serverSent.Load() != wantSent && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := serverSent.Load(); got != wantSent {
		t.Fatalf("server sent %d messages without credit, want %d (returned handlers: %d)",
			got, wantSent, len(done))
	}
	// The handlers are now blocked waiting for credit. A short quiet period
	// makes sure the bound holds rather than merely being passed through.
	time.Sleep(50 * time.Millisecond)
	if got := serverSent.Load(); got != wantSent {
		t.Fatalf("server sent %d messages without credit, want %d", got, wantSent)
	}

	whileOpen := sampleSoakResources()
	inFlightGoroutines := whileOpen.goroutines - before.goroutines
	t.Logf("%d open streams (window=%d): goroutines %d -> %d (+%d), heap %d -> %d bytes",
		streamCount, window, before.goroutines, whileOpen.goroutines, inFlightGoroutines,
		before.heapBytes, whileOpen.heapBytes)
	if limit := 5*streamCount + streamCount/4; inFlightGoroutines > limit {
		t.Fatalf("%d open streams added %d goroutines, want at most %d (client reader/watcher + server reader/watcher/handler per stream)",
			streamCount, inFlightGoroutines, limit)
	}
	if limit := uint64(streamCount) * (128 << 10); whileOpen.heapBytes > before.heapBytes+limit {
		t.Fatalf("live heap with %d open streams grew by %d bytes, want at most %d",
			streamCount, whileOpen.heapBytes-before.heapBytes, limit)
	}

	for _, stream := range streams {
		_ = stream.Close()
	}
	for i := 0; i < streamCount; i++ {
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("stream handler %d ended with %v, want context.Canceled", i, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a stream handler did not observe the cancellation")
		}
	}
	eventually(t, 5*time.Second, "the closed streams to leave the registries and goroutines", func() bool {
		return len(service.snapshotStreams()) == 0 &&
			syncMapLen(&service.poolRoutes) == 0 &&
			transportLiveStreams(transport) == 0 &&
			transport.routeCount() == 0 &&
			service.cancelRouteCount() == 0 &&
			len(service.snapshotUnaryCalls()) == 0
	})
	final := sampleSoakResources()
	t.Logf("after closing %d streams: goroutines %d -> %d, heap %d -> %d bytes",
		streamCount, before.goroutines, final.goroutines, before.heapBytes, final.heapBytes)
	if final.goroutines > before.goroutines+4 {
		t.Fatalf("goroutines after closing the streams = %d, want at most %d", final.goroutines, before.goroutines+4)
	}
	if final.heapBytes > before.heapBytes+(8<<20) {
		t.Fatalf("live heap after closing the streams = %d bytes, want at most %d",
			final.heapBytes, before.heapBytes+(8<<20))
	}
}
