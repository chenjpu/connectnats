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
	"strconv"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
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

// BenchmarkUnary is one complete unary RPC: open, subscriptions, response, end.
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

// BenchmarkUnaryParallel runs unary RPCs concurrently, so subscription churn
// is exercised on the shared connection.
func BenchmarkUnaryParallel(b *testing.B) {
	client := benchEcho(b)
	spec := testSpec()
	b.ReportAllocs()
	b.SetParallelism(8)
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
// 1, the default, 64, and unlimited. Small windows trade credit round trips for
// bounded memory; unlimited is fastest but pushes the buffering into the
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

// BenchmarkBidiPingPong measures one request/response exchange on an already
// open bidi stream. It excludes the unary open barrier, so ns/op here is the
// steady-state round trip: Send publishes, the handler echoes, Receive wakes.
func BenchmarkBidiPingPong(b *testing.B) {
	conn, _ := natstest.RunServer(b)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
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
		},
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
