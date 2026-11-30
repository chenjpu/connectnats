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
	"strconv"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"connectrpc.com/connectnats/internal/natstest"
)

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

// benchEcho mounts an echo service on a fresh NATS server and returns a client
// for it.
func benchEcho(b *testing.B) *connect.Client {
	b.Helper()
	conn, _ := natstest.RunServer(b)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, ""))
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
