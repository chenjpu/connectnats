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
	"fmt"
	"io"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// soakDurationEnv turns TestSoak on. The nightly workflow sets it to 1h; a
// developer can run a short pass with CONNECTNATS_SOAK_DURATION=10s.
const soakDurationEnv = "CONNECTNATS_SOAK_DURATION"

// TestSoak is the long-running steady-state check. It is skipped unless
// CONNECTNATS_SOAK_DURATION is set, so ordinary CI stays fast.
//
// The test drives all four RPC shapes from several goroutines and churns client
// transports alongside them. Workers stop issuing calls one call-timeout before
// the soak ends, so the soak's own deadline never aborts a call and every error
// is treated as a transport or protocol fault; a call that silently hangs for
// its per-call budget fails the run. Late in the run it stops the workload,
// waits for the calls in flight to retire, and compares live heap and goroutine
// counts against a warmup sample taken the same way, so a leak that scales with
// the call count fails instead of only showing up in the log. Goroutine leaks
// are also caught by TestMain's goleak check.
func TestSoak(t *testing.T) {
	raw := strings.TrimSpace(os.Getenv(soakDurationEnv))
	if raw == "" {
		t.Skipf("%s is not set; the nightly workflow runs this for an hour", soakDurationEnv)
	}
	duration, err := time.ParseDuration(raw)
	if err != nil || duration < 5*time.Second {
		t.Fatalf("%s = %q, want a Go duration of at least 5s", soakDurationEnv, raw)
	}

	// Workers stop issuing calls one call-timeout before the soak ends, so the
	// soak's own deadline never aborts a call. Any error is therefore a real
	// fault; a normal shutdown cannot be mistaken for one.
	callTimeout := duration / 10
	if callTimeout > 5*time.Second {
		callTimeout = 5 * time.Second
	}
	if callTimeout < time.Second {
		callTimeout = time.Second
	}
	start := time.Now()
	issueUntil := start.Add(duration - callTimeout - 500*time.Millisecond)

	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
		},
	})
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.Int32Value
			if err := stream.Receive(&req); err != nil {
				return err
			}
			for i := int32(0); i < req.Value; i++ {
				if err := stream.Send(&wrapperspb.Int32Value{Value: i}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	server.Register(connect.Method{
		Spec: clientStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var sum int32
			for {
				var req wrapperspb.Int32Value
				err := stream.Receive(&req)
				if errors.Is(err, io.EOF) {
					return stream.Send(&wrapperspb.Int32Value{Value: sum})
				}
				if err != nil {
					return err
				}
				sum += req.Value
			}
		},
	})
	server.Register(connect.Method{
		Spec:    bidiSpec(),
		Handler: cumSumMethod().Handler,
	})
	service, err := Mount(conn, server, WithQueueGroup("soak"))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	client := connect.NewClient(transport)

	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()
	issueCtx, stopIssuing := context.WithDeadline(ctx, issueUntil)
	defer stopIssuing()

	warmup := duration / 10
	if warmup < 250*time.Millisecond {
		warmup = 250 * time.Millisecond
	}
	if warmup > 30*time.Second {
		warmup = 30 * time.Second
	}
	steadyAt := start.Add(issueUntil.Sub(start) * 9 / 10)

	var (
		ok       atomic.Int64
		errMu    sync.Mutex
		firstErr error
	)
	record := func(err error) {
		errMu.Lock()
		defer errMu.Unlock()
		if firstErr == nil {
			firstErr = err
			// Stop the other workers instead of running out the whole soak.
			cancel()
		}
	}

	// gate quiesces the workload for a sample. A worker holds the read side for
	// one call; the sampler takes the write side, which waits for the calls in
	// flight to finish and holds off new ones. Without it the two readings differ
	// by however many streams happened to be open at that instant -- four to six
	// goroutines per call, up to a dozen with eight workers -- which is noise, not
	// growth.
	var gate sync.RWMutex

	const workers = 8
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; issueCtx.Err() == nil; i++ {
				gate.RLock()
				callCtx, cancelCall := context.WithTimeout(ctx, callTimeout)
				err := soakCall(callCtx, client, i)
				cancelCall()
				gate.RUnlock()
				if err != nil {
					// Calls are no longer issued near the end, so any error is a
					// transport or protocol fault rather than an orderly stop.
					record(fmt.Errorf("worker %d call %d: %w", worker, i, err))
					return
				}
				ok.Add(1)
			}
		}(worker)
	}

	// Churn opens and closes a transport every two seconds: the response inbox
	// pool subscription must be created, used, and released without leaking.
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-issueCtx.Done():
				return
			case <-ticker.C:
			}
			// The churn cycle sits inside the gate too: the sample must not land
			// between NewTransport and Close of a second transport.
			err := func() error {
				gate.RLock()
				defer gate.RUnlock()
				churn, err := NewTransport(conn)
				if err != nil {
					return fmt.Errorf("churn NewTransport: %w", err)
				}
				callCtx, churnCancel := context.WithTimeout(ctx, callTimeout)
				var res wrapperspb.StringValue
				err = connect.NewClient(churn).CallUnary(
					callCtx,
					testSpec(),
					&wrapperspb.StringValue{Value: "churn"},
					&res,
				)
				churnCancel()
				if closeErr := churn.Close(); closeErr != nil {
					return fmt.Errorf("churn Close: %w", closeErr)
				}
				if err != nil {
					return fmt.Errorf("churn call: %w", err)
				}
				return nil
			}()
			if err != nil {
				record(err)
				return
			}
			ok.Add(1)
		}
	}()

	// Sample live resources while the soak is running: a leak that grows with
	// the call count must fail here, not only after the process exits. Both
	// readings are taken with the workload stopped and the previous calls
	// retired, so they differ only by what the transport actually retains.
	sample := func() soakSample {
		gate.Lock()
		defer gate.Unlock()
		waitQuiet(2 * time.Second)
		return sampleSoakResources()
	}
	samples := make(chan soakSample, 2)
	wg.Add(1)
	go func() {
		defer wg.Done()
		if !waitUntil(ctx, start.Add(warmup)) {
			return
		}
		samples <- sample()
		if !waitUntil(ctx, steadyAt) {
			return
		}
		samples <- sample()
	}()

	wg.Wait()
	close(samples)
	var measured []soakSample
	for reading := range samples {
		measured = append(measured, reading)
	}

	if firstErr != nil {
		t.Fatalf("soak failed: %v", firstErr)
	}
	if ok.Load() == 0 {
		t.Fatal("soak completed no calls")
	}
	if len(measured) == 2 {
		baseline, steady := measured[0], measured[1]
		if grown := steady.goroutines - baseline.goroutines; grown > 8 {
			t.Errorf("goroutines grew from %d to %d during the soak", baseline.goroutines, steady.goroutines)
		}
		if steady.heapBytes > baseline.heapBytes*4+(64<<20) {
			t.Errorf(
				"live heap grew from %d MiB to %d MiB during the soak",
				baseline.heapBytes>>20,
				steady.heapBytes>>20,
			)
		}
		t.Logf(
			"soak growth: heap %dMiB -> %dMiB, goroutines %d -> %d",
			baseline.heapBytes>>20,
			steady.heapBytes>>20,
			baseline.goroutines,
			steady.goroutines,
		)
	}
	final := sampleSoakResources()
	t.Logf(
		"soak: duration=%v ok=%d heap=%dMiB goroutines=%d",
		duration,
		ok.Load(),
		final.heapBytes>>20,
		final.goroutines,
	)
}

// soakSample is one live-resource reading. HeapBytes comes from HeapAlloc
// immediately after a forced collection, so it approximates live data rather
// than allocation rate.
type soakSample struct {
	goroutines int
	heapBytes  uint64
}

func sampleSoakResources() soakSample {
	runtime.GC()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	return soakSample{goroutines: runtime.NumGoroutine(), heapBytes: mem.HeapAlloc}
}

// waitQuiet waits for the goroutine count to stop moving, or for budget to run
// out. The caller has already stopped new calls; this gives the last ones, and
// the goroutines they started, time to retire.
func waitQuiet(budget time.Duration) {
	deadline := time.Now().Add(budget)
	last := runtime.NumGoroutine()
	for time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
		current := runtime.NumGoroutine()
		if current == last {
			return
		}
		last = current
	}
}

// waitUntil sleeps until deadline and reports whether it got there before the
// context ended.
func waitUntil(ctx context.Context, deadline time.Time) bool {
	delay := time.Until(deadline)
	if delay <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// soakCall runs one RPC shape, cycling with the iteration so every shape gets
// roughly equal time.
func soakCall(ctx context.Context, client *connect.Client, i int) error {
	switch i % 4 {
	case 0:
		var res wrapperspb.StringValue
		err := client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res)
		if err == nil && res.Value != "pong:hi" {
			return fmt.Errorf("unary response = %q, want pong:hi", res.Value)
		}
		return err
	case 1:
		stream, err := client.CallServerStream(ctx, serverStreamSpec(), &wrapperspb.Int32Value{Value: 4})
		if err != nil {
			return err
		}
		defer func() { _ = stream.Close() }()
		for n := 0; ; n++ {
			var msg wrapperspb.Int32Value
			err := stream.Receive(&msg)
			if errors.Is(err, io.EOF) {
				return nil
			}
			if err != nil {
				return err
			}
			// Every eighth call abandons the stream after two messages to
			// exercise the early-cancel path.
			if i%8 == 1 && n == 1 {
				return nil
			}
		}
	case 2:
		stream, err := client.CallClientStream(ctx, clientStreamSpec())
		if err != nil {
			return err
		}
		defer func() { _ = stream.Close() }()
		for n := int32(0); n < 5; n++ {
			if err := stream.Send(&wrapperspb.Int32Value{Value: n}); err != nil {
				return err
			}
		}
		if err := stream.CloseSend(); err != nil {
			return err
		}
		var res wrapperspb.Int32Value
		if err := stream.Receive(&res); err != nil {
			return err
		}
		if res.Value != 10 {
			return fmt.Errorf("client stream sum = %d, want 10", res.Value)
		}
		return nil
	default:
		stream, err := client.CallClientStream(ctx, bidiSpec())
		if err != nil {
			return err
		}
		defer func() { _ = stream.Close() }()
		for n := int32(1); n <= 3; n++ {
			if err := stream.Send(&wrapperspb.Int32Value{Value: n}); err != nil {
				return err
			}
			var msg wrapperspb.Int32Value
			if err := stream.Receive(&msg); err != nil {
				return err
			}
		}
		if err := stream.CloseSend(); err != nil {
			return err
		}
		var msg wrapperspb.Int32Value
		if err := stream.Receive(&msg); err == nil {
			return errors.New("bidi stream still producing messages after close-send")
		} else if !errors.Is(err, io.EOF) {
			return err
		}
		return nil
	}
}
