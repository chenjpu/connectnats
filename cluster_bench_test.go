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
	"os"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nuid"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// The benchmarks in this file run the Q5a barrier measurements against a real
// NATS deployment instead of the in-process loopback server used by
// transport_bench_test.go. They are skipped unless CONNECTNATS_CLUSTER_URL is
// set, so `go test ./...` stays hermetic. Credentials, if the deployment needs
// them, come from CONNECTNATS_CLUSTER_USER and CONNECTNATS_CLUSTER_PASS.
//
// Reproduce with:
//
//	CONNECTNATS_CLUSTER_URL='nats://host-a,nats://host-b' \
//	CONNECTNATS_CLUSTER_USER=... CONNECTNATS_CLUSTER_PASS=... \
//	go test -run '^$' -bench 'Cluster' -benchtime=2000x -count=5 .
//
// The cross-node sub-benchmarks mount the service on a different server than
// the one the client is connected to, so the open frame and the response both
// cross a route. That is the deployment where an extra flush round trip is
// expected to matter most.

const (
	clusterURLEnv  = "CONNECTNATS_CLUSTER_URL"
	clusterUserEnv = "CONNECTNATS_CLUSTER_USER"
	clusterPassEnv = "CONNECTNATS_CLUSTER_PASS"

	// requireClusterEnv forces the skip paths to fail instead. The nightly
	// workflow sets it on the main repository, so a missing or renamed secret
	// cannot produce a green run that executed no cross-node test. Forks leave
	// it unset and keep the skip.
	requireClusterEnv = "CONNECTNATS_REQUIRE_CLUSTER"
)

// clusterRequired reports whether an absent cluster deployment must fail the
// run rather than skip it.
func clusterRequired() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv(requireClusterEnv))) {
	case "1", "true", "yes":
		return true
	default:
		return false
	}
}

// clusterURLs returns the seed URLs from the environment, or skips.
func clusterURLs(tb testing.TB) []string {
	tb.Helper()
	raw := strings.TrimSpace(os.Getenv(clusterURLEnv))
	if raw == "" {
		if clusterRequired() {
			tb.Fatalf("%s is set but %s is empty; refusing to skip a required cluster run", requireClusterEnv, clusterURLEnv)
		}
		tb.Skipf("%s is not set; skipping real-cluster benchmark", clusterURLEnv)
	}
	var urls []string
	for _, part := range strings.Split(raw, ",") {
		if url := strings.TrimSpace(part); url != "" {
			urls = append(urls, url)
		}
	}
	if len(urls) == 0 {
		tb.Fatalf("%s is set but contains no URLs", clusterURLEnv)
	}
	return urls
}

// clusterDial connects to one server of the deployment.
func clusterDial(tb testing.TB, url, role string) *nats.Conn {
	tb.Helper()
	opts := []nats.Option{
		nats.Name("connectnats-bench-" + role),
		nats.Timeout(10 * time.Second),
		nats.NoReconnect(),
	}
	if user := os.Getenv(clusterUserEnv); user != "" {
		opts = append(opts, nats.UserInfo(user, os.Getenv(clusterPassEnv)))
	}
	conn, err := nats.Connect(url, opts...)
	if err != nil {
		tb.Fatalf("connect %s: %v", url, err)
	}
	tb.Cleanup(conn.Close)
	return conn
}

// clusterPair is a mounted service and a client, each on its own connection.
type clusterPair struct {
	client    *connect.Client
	procedure string
	// serverConn is the connection the service is mounted on. Tests that count
	// subscriptions on the service instance need it; the benchmarks ignore it.
	serverConn *nats.Conn
}

// newClusterPair mounts an echo service on serverURL and returns a unary client
// connected to clientURL. The two URLs may name the same server (same-node) or
// different servers of one cluster (cross-node).
func newClusterPair(tb testing.TB, clientURL, serverURL, tag string) *clusterPair {
	tb.Helper()
	clientConn := clusterDial(tb, clientURL, "client-"+tag)
	serverConn := clusterDial(tb, serverURL, "server-"+tag)

	// A per-process prefix keeps concurrent benchmark runs from serving each
	// other's calls on a shared deployment.
	prefix := "bench.q5a." + strings.ToLower(nuid.Next()[:10])
	procedure := "/bench.q5a.v1.Ping" + tag + "/Ping"

	server := connect.NewServer()
	server.Register(echoMethod(procedure, "pong:"))
	service, err := Mount(serverConn, server, WithSubjectPrefix(prefix))
	if err != nil {
		tb.Fatalf("Mount: %v", err)
	}
	tb.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			tb.Errorf("Shutdown: %v", err)
		}
	})
	transport, err := NewTransport(clientConn, WithSubjectPrefix(prefix))
	if err != nil {
		tb.Fatalf("NewTransport: %v", err)
	}
	return &clusterPair{
		client:     connect.NewClient(transport),
		procedure:  procedure,
		serverConn: serverConn,
	}
}

func (p *clusterPair) spec() connect.Spec {
	return connect.Spec{Procedure: p.procedure, StreamType: connect.StreamTypeUnary}
}

// awaitService retries probe until the service is reachable, and returns how
// long that took. A test that publishes right after Mount otherwise races route
// interest propagation: a fresh subject's interest needs one round trip to
// reach another node, and until it does nats-server answers 503, which this
// package maps to Unavailable. Any other error fails immediately, and running
// out of budget means the service never became reachable rather than slowly so.
func awaitService(tb testing.TB, budget time.Duration, probe func(context.Context) error) time.Duration {
	tb.Helper()
	start := time.Now()
	for attempt := 1; ; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := probe(ctx)
		cancel()
		if err == nil {
			return time.Since(start)
		}
		if connect.CodeOf(err) != connect.CodeUnavailable {
			tb.Fatalf("readiness probe attempt %d: %v", attempt, err)
		}
		if time.Since(start) > budget {
			tb.Fatalf("service not reachable within %s (%d attempts): %v", budget, attempt, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestClusterEndpoints reports which server each seed URL lands on. It is
// useful when a run mislabels same-node and cross-node timings.
func TestClusterEndpoints(t *testing.T) {
	for _, url := range clusterURLs(t) {
		conn := clusterDial(t, url, "probe")
		rtt, err := conn.RTT()
		if err != nil {
			t.Fatalf("rtt %s: %v", url, err)
		}
		t.Logf("%s -> server %s (id %s, version %s) rtt %v",
			url, conn.ConnectedUrl(), conn.ConnectedServerId(), conn.ConnectedServerVersion(), rtt)
	}
}

// BenchmarkClusterRTT is one PING/PONG to the connected server: the floor of
// any flush or subscribe barrier.
func BenchmarkClusterRTT(b *testing.B) {
	conn := clusterDial(b, clusterURLs(b)[0], "rtt")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := conn.RTT(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkClusterFlush measures an explicit flush on a live connection.
func BenchmarkClusterFlush(b *testing.B) {
	conn := clusterDial(b, clusterURLs(b)[0], "flush")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := conn.Flush(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkClusterSubscribeUnsubscribe is the local bookkeeping half of the
// inbox barrier, without the flush round trip. The flush that ships the last
// queued SUB/UNSUB frames happens after the timer stops: it is not per-call
// bookkeeping and Q5a removes it along with the barrier.
func BenchmarkClusterSubscribeUnsubscribe(b *testing.B) {
	conn := clusterDial(b, clusterURLs(b)[0], "sub")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		frames := make(chan *nats.Msg, defaultWindow+controlSlack)
		sub, err := conn.ChanSubscribe("_INBOX.bench."+nuid.Next()+".resp", frames)
		if err != nil {
			b.Fatal(err)
		}
		if err := sub.Unsubscribe(); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	if err := conn.Flush(); err != nil {
		b.Fatal(err)
	}
}

// BenchmarkClusterInboxBarrier is the exact work a client stream does before
// publishing open: subscribe to the response inbox, flush, unsubscribe. The
// difference against BenchmarkClusterSubscribeUnsubscribe is what Q5a removes
// per call.
func BenchmarkClusterInboxBarrier(b *testing.B) {
	conn := clusterDial(b, clusterURLs(b)[0], "barrier")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		frames := make(chan *nats.Msg, defaultWindow+controlSlack)
		sub, err := conn.ChanSubscribe("_INBOX.bench."+nuid.Next()+".resp", frames)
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

// BenchmarkClusterUnary runs sequential unary RPCs, first with client and
// service on the same server, then on different servers of the cluster.
func BenchmarkClusterUnary(b *testing.B) {
	urls := clusterURLs(b)
	b.Run("same-node", func(b *testing.B) {
		pair := newClusterPair(b, urls[0], urls[0], "same")
		benchClusterUnary(b, pair)
	})
	if len(urls) > 1 {
		b.Run("cross-node", func(b *testing.B) {
			pair := newClusterPair(b, urls[0], urls[1], "cross")
			benchClusterUnary(b, pair)
		})
	}
}

func benchClusterUnary(b *testing.B, pair *clusterPair) {
	b.Helper()
	spec := pair.spec()
	req := &wrapperspb.StringValue{Value: "ping"}
	var res wrapperspb.StringValue
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := pair.client.CallUnary(context.Background(), spec, req, &res); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkClusterUnaryLarge64KiB repeats the cross-node unary call with a
// 64 KiB body, to show the barrier does not scale with payload size.
func BenchmarkClusterUnaryLarge64KiB(b *testing.B) {
	urls := clusterURLs(b)
	serverURL := urls[0]
	if len(urls) > 1 {
		serverURL = urls[1]
	}
	pair := newClusterPair(b, urls[0], serverURL, "large")
	spec := pair.spec()
	req := &wrapperspb.StringValue{Value: strings.Repeat("x", 64<<10)}
	var res wrapperspb.StringValue
	b.SetBytes(int64(len(req.Value)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := pair.client.CallUnary(context.Background(), spec, req, &res); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkClusterUnaryParallel measures 8-way concurrent unary RPCs across
// nodes: flushes from different streams coalesce into shared round trips.
func BenchmarkClusterUnaryParallel(b *testing.B) {
	urls := clusterURLs(b)
	serverURL := urls[0]
	if len(urls) > 1 {
		serverURL = urls[1]
	}
	pair := newClusterPair(b, urls[0], serverURL, "par")
	spec := pair.spec()
	b.SetParallelism(8)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		req := &wrapperspb.StringValue{Value: "ping"}
		var res wrapperspb.StringValue
		for pb.Next() {
			if err := pair.client.CallUnary(context.Background(), spec, req, &res); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
