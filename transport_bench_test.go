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
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// benchStreamMessages is the number of response messages one server-streaming
// call sends in the window benchmarks. It stays below the default read buffer
// so window=0 never turns the benchmark into a slow-consumer drop test.
const benchStreamMessages = 1000

// These benchmarks quantify the per-call inbox barrier that Q5a (client-side
// inbox multiplexing) would remove. Every client stream currently pays a
// ChanSubscribe + flush round trip before it may publish open, and every
// server stream pays the same before ready. A mux turns both into one
// subscription per Transport or per Service.
//
// BenchmarkInboxBarrier is that sequence in isolation: subscribe, flush,
// unsubscribe. Its cost is an upper bound on what Q5a saves per call; subtract
// BenchmarkSubscribeUnsubscribe to isolate the round trip, which is the part
// that grows in a routed or leaf-node deployment. A mux replaces the whole
// sequence with a demux on a subscription that already exists.

// unlimitedWindow returns the option set for a benchmark at the given window.
// WithWindow(0) disables the count window, which requires an explicit byte
// budget; the benchmarks consume messages promptly, so it never trips.
func unlimitedWindow(window int) []Option {
	if window != 0 {
		return []Option{WithWindow(window)}
	}
	return []Option{WithWindow(0), WithStreamMaxBytes(64 << 20)}
}

// benchEcho mounts an echo service on a fresh NATS server and returns a client
// for it. The options apply to both sides, so a window setting is measured end
// to end rather than only in one direction.
func benchEcho(b *testing.B, options ...Option) *connect.Client {
	b.Helper()
	conn, _ := natstest.RunServer(b)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, ""))
	service, err := Mount(conn, server, options...)
	if err != nil {
		b.Fatalf("Mount: %v", err)
	}
	b.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			b.Errorf("Shutdown: %v", err)
		}
	})
	transport, err := NewTransport(conn, options...)
	if err != nil {
		b.Fatalf("NewTransport: %v", err)
	}
	return connect.NewClient(transport)
}

// benchServerStream mounts a server-streaming method that sends count messages
// per call and returns a client for it. Both sides share the window so the
// benchmark measures one configuration end to end.
func benchServerStream(b *testing.B, window, count int) *connect.Client {
	b.Helper()
	conn, _ := natstest.RunServer(b)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.Int32Value
			if err := stream.Receive(&req); err != nil {
				return err
			}
			for i := 0; i < count; i++ {
				if err := stream.Send(&wrapperspb.Int32Value{Value: int32(i)}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	options := unlimitedWindow(window)
	service, err := Mount(conn, server, options...)
	if err != nil {
		b.Fatalf("Mount: %v", err)
	}
	b.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			b.Errorf("Shutdown: %v", err)
		}
	})
	transport, err := NewTransport(conn, options...)
	if err != nil {
		b.Fatalf("NewTransport: %v", err)
	}
	return connect.NewClient(transport)
}

// BenchmarkUnary is one complete unary RPC: one request message and one
// response message, with no open/ready handshake and no request inbox. Both
// sides share one connection here, which no deployment does, so use it for the
// allocation profile; the External pair carries the latency and throughput
// numbers. Timing in this shape varies enough between runs that a single sample
// proves nothing.
func BenchmarkUnary(b *testing.B) {
	client := benchEcho(b)
	spec := testSpec()
	req := &wrapperspb.StringValue{Value: "ping"}
	var res wrapperspb.StringValue
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := client.CallUnary(context.Background(), spec, req, &res); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkUnaryDeadline is BenchmarkUnary with a per-call deadline context,
// the shape most callers use. The context and its cancel function are created
// inside the loop so the budget includes the context machinery and the
// context watcher a cancellable call registers (ADR-091), not only the RPC.
func BenchmarkUnaryDeadline(b *testing.B) {
	client := benchEcho(b)
	spec := testSpec()
	req := &wrapperspb.StringValue{Value: "ping"}
	var res wrapperspb.StringValue
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		err := client.CallUnary(ctx, spec, req, &res)
		cancel()
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkUnaryParallel runs unary RPCs concurrently. Each call publishes one
// request, so the shared connection carries no per-call subscription churn.
func BenchmarkUnaryParallel(b *testing.B) {
	client := benchEcho(b)
	spec := testSpec()
	b.ReportAllocs()
	b.SetParallelism(benchParallelism(b))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		req := &wrapperspb.StringValue{Value: "ping"}
		var res wrapperspb.StringValue
		for pb.Next() {
			if err := client.CallUnary(context.Background(), spec, req, &res); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// BenchmarkFlush is the round trip a flush costs with an idle connection, for
// reference against the barrier below.
func BenchmarkFlush(b *testing.B) {
	conn, _ := natstest.RunServer(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := conn.Flush(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkSubscribeUnsubscribe is the local subscription bookkeeping without
// the flush, so it separates the CPU cost from the round trip.
func BenchmarkSubscribeUnsubscribe(b *testing.B) {
	conn, _ := natstest.RunServer(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		frames := make(chan *nats.Msg, defaultWindow+controlSlack)
		sub, err := conn.ChanSubscribe("_INBOX.bench."+strconv.Itoa(i)+".resp", frames)
		if err != nil {
			b.Fatal(err)
		}
		if err := sub.Unsubscribe(); err != nil {
			b.Fatal(err)
		}
	}
	_ = conn.Flush()
}

// BenchmarkUnaryWindow runs one unary RPC at each window size. A unary call
// carries one message per direction, so the window should not matter; the table
// is the baseline for the streaming benchmark below.
func BenchmarkUnaryWindow(b *testing.B) {
	for _, window := range []int{1, defaultWindow, 64, 0} {
		b.Run(fmt.Sprintf("window=%d", window), func(b *testing.B) {
			client := benchEcho(b, unlimitedWindow(window)...)
			spec := testSpec()
			req := &wrapperspb.StringValue{Value: "ping"}
			var res wrapperspb.StringValue
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := client.CallUnary(context.Background(), spec, req, &res); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkServerStreamWindow is M6-T11: a 1000-message server stream at window
// 1, the default (16), 64, and unlimited. Small windows trade credit round trips
// for bounded memory; unlimited is fastest but pushes the buffering into the
// subscription channel.
func BenchmarkServerStreamWindow(b *testing.B) {
	for _, window := range []int{1, defaultWindow, 64, 0} {
		b.Run(fmt.Sprintf("window=%d", window), func(b *testing.B) {
			client := benchServerStream(b, window, benchStreamMessages)
			spec := serverStreamSpec()
			request := &wrapperspb.Int32Value{Value: benchStreamMessages}
			var msg wrapperspb.Int32Value
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				stream, err := client.CallServerStream(context.Background(), spec, request)
				if err != nil {
					b.Fatal(err)
				}
				for j := 0; j < benchStreamMessages; j++ {
					if err := stream.Receive(&msg); err != nil {
						b.Fatalf("Receive %d: %v", j, err)
					}
				}
				var extra wrapperspb.Int32Value
				if err := stream.Receive(&extra); !errors.Is(err, io.EOF) {
					b.Fatalf("Receive after end = %v, want io.EOF", err)
				}
				_ = stream.Close()
			}
			b.ReportMetric(
				float64(b.N*benchStreamMessages)/b.Elapsed().Seconds(),
				"msgs/s",
			)
		})
	}
}

// BenchmarkInboxBarrier is the exact sequence a client stream runs before open:
// subscribe to its response inbox, flush so the subscription is visible, then
// unsubscribe when the stream ends.
func BenchmarkInboxBarrier(b *testing.B) {
	conn, _ := natstest.RunServer(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		frames := make(chan *nats.Msg, defaultWindow+controlSlack)
		sub, err := conn.ChanSubscribe("_INBOX.bench."+strconv.Itoa(i)+".resp", frames)
		if err != nil {
			b.Fatal(err)
		}
		if err := conn.Flush(); err != nil {
			b.Fatal(err)
		}
		if err := sub.Unsubscribe(); err != nil {
			b.Fatal(err)
		}
	}
}

// bidiEchoHandler echoes every bidi request until the peer closes the request
// direction. It is shared by the warm and cold bidi benchmarks.
func bidiEchoHandler(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
	for {
		var req wrapperspb.Int32Value
		err := stream.Receive(&req)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.Send(&wrapperspb.Int32Value{Value: req.Value}); err != nil {
			return err
		}
	}
}

// BenchmarkBidiPingPong measures one request/response exchange on an already
// open bidi stream. It excludes the unary open barrier, so ns/op here is the
// steady-state round trip: Send publishes, the handler echoes, Receive wakes.
func BenchmarkBidiPingPong(b *testing.B) {
	conn, _ := natstest.RunServer(b)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec:    bidiSpec(),
		Handler: bidiEchoHandler,
	})
	service, err := Mount(conn, server)
	if err != nil {
		b.Fatalf("Mount: %v", err)
	}
	b.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			b.Errorf("Shutdown: %v", err)
		}
	})
	transport, err := NewTransport(conn)
	if err != nil {
		b.Fatalf("NewTransport: %v", err)
	}
	stream, err := connect.NewClient(transport).CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		b.Fatalf("CallClientStream: %v", err)
	}
	req := &wrapperspb.Int32Value{Value: 1}
	var res wrapperspb.Int32Value
	// Warm up so the handshake and first message are outside the timer.
	if err := stream.SendHeaders(); err != nil {
		b.Fatalf("SendHeaders: %v", err)
	}
	if err := stream.Send(req); err != nil {
		b.Fatalf("warmup Send: %v", err)
	}
	if err := stream.Receive(&res); err != nil {
		b.Fatalf("warmup Receive: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := stream.Send(req); err != nil {
			b.Fatal(err)
		}
		if err := stream.Receive(&res); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	_ = stream.Close()
}

// BenchmarkBidiConcurrentStreams measures one ping-pong on each of N streams
// that are already open, so every message crosses the service-side demuxes:
// the method subscription, the per-instance request pool, and the per-stream
// delivery queue. The msgs/s metric is the aggregate rate; a plateau as streams
// grow is the signal that a single demux goroutine, not the streams, sets the
// ceiling.
//
// It does not cover the client response-pool demux, which only unary calls use
// (a stream has its own inbox subscription); BenchmarkUnaryParallel covers that
// side. Neither benchmark is gated: they exist to answer whether sharding a
// demux has a measurable target, which is the precondition in
// docs/development-plan.md §19.7.
//
// The CPU profile is the other half of that answer:
//
//	go test -run '^$' -bench '^BenchmarkBidiConcurrentStreams$' -benchtime=5s \
//	    -cpuprofile cpu.out .
//	go tool pprof -top -nodecount=20 cpu.out
func BenchmarkBidiConcurrentStreams(b *testing.B) {
	for _, count := range []int{1, 2, 4, 8, 16, 32} {
		b.Run(fmt.Sprintf("streams=%d", count), func(b *testing.B) {
			conn, _ := natstest.RunServer(b)
			server := connect.NewServer()
			server.Register(connect.Method{
				Spec:    bidiSpec(),
				Handler: bidiEchoHandler,
			})
			service, err := Mount(conn, server)
			if err != nil {
				b.Fatalf("Mount: %v", err)
			}
			b.Cleanup(func() {
				if err := service.Shutdown(context.Background()); err != nil {
					b.Errorf("Shutdown: %v", err)
				}
			})
			transport, err := NewTransport(conn)
			if err != nil {
				b.Fatalf("NewTransport: %v", err)
			}
			client := connect.NewClient(transport)

			// Open and warm every stream before the timer starts: the open
			// handshake and the first message are per-stream setup, not the
			// multiplexing cost this benchmark measures.
			streams := make([]connect.ClientStream, count)
			for i := range streams {
				stream, err := client.CallClientStream(context.Background(), bidiSpec())
				if err != nil {
					b.Fatalf("CallClientStream %d: %v", i, err)
				}
				streams[i] = stream
				var warm wrapperspb.Int32Value
				if err := stream.Send(&wrapperspb.Int32Value{Value: 1}); err != nil {
					b.Fatalf("warmup Send %d: %v", i, err)
				}
				if err := stream.Receive(&warm); err != nil {
					b.Fatalf("warmup Receive %d: %v", i, err)
				}
			}

			// b.N iterations are shared across the streams. That keeps the
			// reported ns/op comparable between counts: each iteration is still
			// one round trip, and the framework's growth of b.N does not
			// multiply the per-stream work.
			var remaining atomic.Int64
			remaining.Store(int64(b.N))
			var failed atomic.Bool
			b.ReportAllocs()
			b.ResetTimer()
			var group sync.WaitGroup
			for i := range streams {
				group.Add(1)
				go func(stream connect.ClientStream) {
					defer group.Done()
					var res wrapperspb.Int32Value
					for remaining.Add(-1) >= 0 && !failed.Load() {
						if err := stream.Send(&wrapperspb.Int32Value{Value: 1}); err != nil {
							failed.Store(true)
							b.Errorf("Send: %v", err)
							return
						}
						if err := stream.Receive(&res); err != nil {
							failed.Store(true)
							b.Errorf("Receive: %v", err)
							return
						}
					}
				}(streams[i])
			}
			group.Wait()
			b.StopTimer()
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "msgs/s")
			for _, stream := range streams {
				_ = stream.Close()
			}
		})
	}
}

// BenchmarkBidiOpen measures a cold bidi call: the open handshake, one
// request/response exchange, and the close. BidiPingPong deliberately excludes
// the open, so this is where per-call construction shows up.
func BenchmarkBidiOpen(b *testing.B) {
	conn, _ := natstest.RunServer(b)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec:    bidiSpec(),
		Handler: bidiEchoHandler,
	})
	service, err := Mount(conn, server)
	if err != nil {
		b.Fatalf("Mount: %v", err)
	}
	b.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			b.Errorf("Shutdown: %v", err)
		}
	})
	transport, err := NewTransport(conn)
	if err != nil {
		b.Fatalf("NewTransport: %v", err)
	}
	client := connect.NewClient(transport)
	req := &wrapperspb.Int32Value{Value: 1}
	var res wrapperspb.Int32Value
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		stream, err := client.CallClientStream(context.Background(), bidiSpec())
		if err != nil {
			b.Fatal(err)
		}
		if err := stream.Send(req); err != nil {
			b.Fatal(err)
		}
		if err := stream.Receive(&res); err != nil {
			b.Fatal(err)
		}
		_ = stream.Close()
	}
}

// The external-server benchmarks below run against a nats-server in another
// process, named by CONNECTNATS_BENCH_URL (for example nats://127.0.0.1:4222).
// They are skipped when it is unset, so `go test ./...` stays hermetic.
// Credentials, if the deployment needs them, come from CONNECTNATS_BENCH_USER
// and CONNECTNATS_BENCH_PASS.
//
// Reproduce with:
//
//	CONNECTNATS_BENCH_URL='nats://127.0.0.1:4222' \
//	go test -run '^$' -bench 'External' -benchtime=60s -count=1 .
//
// They exist because natstest's in-process server shares the Go runtime with the
// client and understates every round trip: on a loopback link the cross-process
// hop alone was worth 50-60us per call on the machine where these were written.
const (
	benchURLEnv         = "CONNECTNATS_BENCH_URL"
	benchUserEnv        = "CONNECTNATS_BENCH_USER"
	benchPassEnv        = "CONNECTNATS_BENCH_PASS"
	benchParallelismEnv = "CONNECTNATS_BENCH_PARALLELISM"
)

// benchServerURL returns the server to use, or skips the benchmark.
func benchServerURL(tb testing.TB) string {
	tb.Helper()
	url := strings.TrimSpace(os.Getenv(benchURLEnv))
	if url == "" {
		tb.Skipf("%s is not set; skipping benchmarks against an external NATS server", benchURLEnv)
	}
	return url
}

// benchDial connects to the external server. NoReconnect keeps a failed run from
// silently measuring a reconnect instead of the call.
func benchDial(tb testing.TB, url, role string) *nats.Conn {
	tb.Helper()
	opts := []nats.Option{
		nats.Name("connectnats-bench-" + role),
		nats.Timeout(10 * time.Second),
		nats.NoReconnect(),
	}
	if user := os.Getenv(benchUserEnv); user != "" {
		opts = append(opts, nats.UserInfo(user, os.Getenv(benchPassEnv)))
	}
	conn, err := nats.Connect(url, opts...)
	if err != nil {
		tb.Fatalf("connect %s: %v", url, err)
	}
	tb.Cleanup(conn.Close)
	return conn
}

// benchExternalEcho mounts an echo service on the external server and returns a
// client for it. Each side gets its own connection, as in a two-process
// deployment.
func benchExternalEcho(b *testing.B, options ...Option) *connect.Client {
	b.Helper()
	url := benchServerURL(b)
	serverConn := benchDial(b, url, "server")
	clientConn := benchDial(b, url, "client")
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, ""))
	service, err := Mount(serverConn, server, options...)
	if err != nil {
		b.Fatalf("Mount: %v", err)
	}
	b.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			b.Errorf("Shutdown: %v", err)
		}
	})
	transport, err := NewTransport(clientConn, options...)
	if err != nil {
		b.Fatalf("NewTransport: %v", err)
	}
	return connect.NewClient(transport)
}

// benchParallelism returns the RunParallel multiplier: 8 by default, which is
// what the in-process parallel benchmarks use, or CONNECTNATS_BENCH_PARALLELISM
// when a run is mapping the throughput curve.
func benchParallelism(tb testing.TB) int {
	tb.Helper()
	raw := strings.TrimSpace(os.Getenv(benchParallelismEnv))
	if raw == "" {
		return 8
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		tb.Fatalf("%s=%q is not a positive integer", benchParallelismEnv, raw)
	}
	return n
}

// BenchmarkUnaryExternal is BenchmarkUnary against a separate nats-server
// process, which is how the transport is deployed.
func BenchmarkUnaryExternal(b *testing.B) {
	client := benchExternalEcho(b)
	spec := testSpec()
	req := &wrapperspb.StringValue{Value: "ping"}
	var res wrapperspb.StringValue
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := client.CallUnary(context.Background(), spec, req, &res); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkUnaryExternalParallel is BenchmarkUnaryParallel against a separate
// nats-server process. Every concurrent call shares the two connections the
// transport opened, so the cost per call is the multiplexing cost and nothing
// else.
func BenchmarkUnaryExternalParallel(b *testing.B) {
	client := benchExternalEcho(b)
	spec := testSpec()
	b.ReportAllocs()
	b.SetParallelism(benchParallelism(b))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		req := &wrapperspb.StringValue{Value: "ping"}
		var res wrapperspb.StringValue
		for pb.Next() {
			if err := client.CallUnary(context.Background(), spec, req, &res); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// BenchmarkTwoMessageFloorExternal is not the transport. It measures the shape
// the single-message unary path has: one request and one response, each carrying
// Connect headers, with the protobuf codec in the loop. The point is to bound
// what the transport's own bookkeeping adds on top of the bare request/reply.
//
// The subscription is created and flushed once, at setup, which is what the
// transport does at Mount time; per-call publishes therefore never race the
// SUB. Without that flush the first request can arrive before the server has
// registered the subscription and fails with "no responders available".
func BenchmarkTwoMessageFloorExternal(b *testing.B) {
	url := benchServerURL(b)
	serverConn := benchDial(b, url, "server")
	clientConn := benchDial(b, url, "client")

	const subject = "bench.floor"
	req := &wrapperspb.StringValue{Value: "ping"}
	resBytes, err := proto.Marshal(&wrapperspb.StringValue{Value: "pong:ping"})
	if err != nil {
		b.Fatalf("marshal response: %v", err)
	}
	header := nats.Header{}
	header.Set("Connect-Protocol-Version", "1")
	header.Set("Connect-Content-Type", "application/proto")
	sub, err := serverConn.Subscribe(subject, func(msg *nats.Msg) {
		_ = msg.RespondMsg(&nats.Msg{Header: header, Data: resBytes})
	})
	if err != nil {
		b.Fatalf("Subscribe: %v", err)
	}
	b.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := serverConn.FlushTimeout(5 * time.Second); err != nil {
		b.Fatalf("Flush: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		payload, err := proto.Marshal(req)
		if err != nil {
			b.Fatal(err)
		}
		msg := &nats.Msg{Subject: subject, Header: header, Data: payload}
		reply, err := clientConn.RequestMsg(msg, 5*time.Second)
		if err != nil {
			b.Fatal(err)
		}
		var out wrapperspb.StringValue
		if err := proto.Unmarshal(reply.Data, &out); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkTwoMessageFloorExternalParallel is BenchmarkTwoMessageFloorExternal
// with the same concurrency as BenchmarkUnaryExternalParallel. nats.go serves
// every pending request from one wildcard subscription and one demux map, so
// this is also the shape the transport's own unary path has to match.
func BenchmarkTwoMessageFloorExternalParallel(b *testing.B) {
	url := benchServerURL(b)
	serverConn := benchDial(b, url, "server")
	clientConn := benchDial(b, url, "client")

	const subject = "bench.floor"
	resBytes, err := proto.Marshal(&wrapperspb.StringValue{Value: "pong:ping"})
	if err != nil {
		b.Fatalf("marshal response: %v", err)
	}
	header := nats.Header{}
	header.Set("Connect-Protocol-Version", "3")
	header.Set("Connect-Content-Type", "application/proto")
	sub, err := serverConn.Subscribe(subject, func(msg *nats.Msg) {
		_ = msg.RespondMsg(&nats.Msg{Header: header, Data: resBytes})
	})
	if err != nil {
		b.Fatalf("Subscribe: %v", err)
	}
	b.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := serverConn.FlushTimeout(5 * time.Second); err != nil {
		b.Fatalf("Flush: %v", err)
	}

	b.ReportAllocs()
	b.SetParallelism(benchParallelism(b))
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		req := &wrapperspb.StringValue{Value: "ping"}
		for pb.Next() {
			payload, err := proto.Marshal(req)
			if err != nil {
				b.Error(err)
				return
			}
			msg := &nats.Msg{Subject: subject, Header: header, Data: payload}
			reply, err := clientConn.RequestMsg(msg, 5*time.Second)
			if err != nil {
				b.Error(err)
				return
			}
			var out wrapperspb.StringValue
			if err := proto.Unmarshal(reply.Data, &out); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// BenchmarkCancelPublish is the client cost of one cancellation message. The
// subject carries no reply, because the single-message cancellation has no
// acknowledgement.
func BenchmarkCancelPublish(b *testing.B) {
	conn, _ := natstest.RunServer(b)
	subject := cancelCallSubject(testSubjectPrefix, "acme.ping.v1.PingService", "abc123")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := conn.Publish(subject, nil); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkCancelDispatchMiss is what every replica that does not hold the call
// pays for a cancellation broadcast: one map lookup, then a drop. The decision
// to broadcast instead of acknowledge rests on this staying allocation-free and
// constant-time.
func BenchmarkCancelDispatchMiss(b *testing.B) {
	service := &Service{opts: &options{subjectPrefix: testSubjectPrefix}}
	msg := &nats.Msg{
		Subject: cancelCallSubject(testSubjectPrefix, "acme.ping.v1.PingService", "abc123"),
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		service.dispatchCancel(msg)
	}
}
