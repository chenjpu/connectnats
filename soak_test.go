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
	"connectrpc.com/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// soakDurationEnv turns TestSoak on. The nightly workflow sets it to 1h; a
// developer can run a short pass with CONNECTNATS_SOAK_DURATION=10s.
const soakDurationEnv = "CONNECTNATS_SOAK_DURATION"

// TestSoak is the long-running steady-state check. It is skipped unless
// CONNECTNATS_SOAK_DURATION is set, so ordinary CI stays fast.
//
// The test drives all four RPC shapes from several goroutines and churns client
// transports alongside them. It fails on any terminal code that indicates a
// transport or protocol fault (DataLoss, Internal, Unavailable, Unknown);
// Canceled and DeadlineExceeded are expected from the deliberately abandoned
// calls. Goroutine leaks are caught by TestMain's goleak check.
func TestSoak(t *testing.T) {
	raw := strings.TrimSpace(os.Getenv(soakDurationEnv))
	if raw == "" {
		t.Skipf("%s is not set; the nightly workflow runs this for an hour", soakDurationEnv)
	}
	duration, err := time.ParseDuration(raw)
	if err != nil || duration < time.Second {
		t.Fatalf("%s = %q, want a Go duration of at least 1s", soakDurationEnv, raw)
	}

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

	var (
		ok       atomic.Int64
		canceled atomic.Int64
		errMu    sync.Mutex
		firstErr error
	)
	record := func(err error) {
		errMu.Lock()
		defer errMu.Unlock()
		if firstErr == nil {
			firstErr = err
		}
	}

	const workers = 8
	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := 0; ctx.Err() == nil; i++ {
				callCtx, cancelCall := context.WithTimeout(ctx, 5*time.Second)
				err := soakCall(callCtx, client, i)
				cancelCall()
				switch {
				case err == nil:
					ok.Add(1)
				case soakExpected(err):
					canceled.Add(1)
				default:
					record(fmt.Errorf("worker %d call %d: %w", worker, i, err))
					return
				}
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
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			churn, err := NewTransport(conn)
			if err != nil {
				record(fmt.Errorf("churn NewTransport: %w", err))
				return
			}
			callCtx, churnCancel := context.WithTimeout(ctx, 5*time.Second)
			var res wrapperspb.StringValue
			err = connect.NewClient(churn).CallUnary(
				callCtx,
				testSpec(),
				&wrapperspb.StringValue{Value: "churn"},
				&res,
			)
			churnCancel()
			if closeErr := churn.Close(); closeErr != nil {
				record(fmt.Errorf("churn Close: %w", closeErr))
				return
			}
			if err != nil && !soakExpected(err) {
				record(fmt.Errorf("churn call: %w", err))
				return
			}
			ok.Add(1)
		}
	}()

	wg.Wait()

	if firstErr != nil {
		t.Fatalf("soak failed: %v", firstErr)
	}
	if ok.Load() == 0 {
		t.Fatal("soak completed no calls")
	}
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	t.Logf(
		"soak: duration=%v ok=%d canceled=%d heap=%dMiB goroutines=%d",
		duration,
		ok.Load(),
		canceled.Load(),
		mem.HeapAlloc>>20,
		runtime.NumGoroutine(),
	)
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

// soakExpected reports whether err is a normal consequence of a canceled or
// expired call rather than a transport or protocol fault.
func soakExpected(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	switch connect.CodeOf(err) {
	case connect.CodeCanceled, connect.CodeDeadlineExceeded:
		return true
	}
	return false
}
