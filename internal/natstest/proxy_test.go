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

package natstest_test

import (
	"context"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chenjpu/connectnats/internal/natstest"
)

// startEchoServer starts a loopback TCP echo server. The proxy tests need an
// upstream that behaves like a NATS server for connection lifetime purposes
// but speaks nothing, so no server is started and no protocol is involved.
func startEchoServer(t *testing.T) string {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("echo server listen: %v", err)
	}
	var wg sync.WaitGroup
	// Registered before the proxy's cleanup, so LIFO order closes the proxy
	// first and this listener second: no upstream connection outlives it.
	t.Cleanup(func() {
		_ = listener.Close()
		wg.Wait()
	})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer conn.Close()
				_, _ = io.Copy(conn, conn)
			}()
		}
	}()
	return listener.Addr().String()
}

// proxyAddr strips the client-URL scheme so the result can be dialed directly.
func proxyAddr(proxy *natstest.Proxy) string {
	return strings.TrimPrefix(proxy.URL(), "nats://")
}

// dialProxy connects to the proxy with a deadline-bounded dial and closes the
// connection at test end.
func dialProxy(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := (&net.Dialer{Timeout: 2 * time.Second}).DialContext(context.Background(), "tcp", addr)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// echoOnce writes payload and requires the same bytes back.
func echoOnce(t *testing.T, conn net.Conn, payload string) {
	t.Helper()
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	if _, err := conn.Write([]byte(payload)); err != nil {
		t.Fatalf("write %q: %v", payload, err)
	}
	buffer := make([]byte, len(payload))
	if _, err := io.ReadFull(conn, buffer); err != nil {
		t.Fatalf("read echo of %q: %v", payload, err)
	}
	if string(buffer) != payload {
		t.Fatalf("echo = %q, want %q", buffer, payload)
	}
}

// TestProxyLatencyIsAppliedToForwardedChunks pins the delay the WAN tests rely
// on. The assertion is a lower bound: an echo pays the delay on the way to the
// upstream and on the way back, and a request split across writes pays it more
// than once. Zero or missing delay is the failure this catches.
func TestProxyLatencyIsAppliedToForwardedChunks(t *testing.T) {
	t.Parallel()
	proxy := natstest.NewProxy(t, "nats://"+startEchoServer(t))
	proxy.SetLatency(30 * time.Millisecond)
	conn := dialProxy(t, proxyAddr(proxy))

	start := time.Now()
	echoOnce(t, conn, "ping")
	if elapsed := time.Since(start); elapsed < 30*time.Millisecond {
		t.Fatalf("echo through a 30ms-per-chunk proxy took %v, want at least 30ms", elapsed)
	}
}

// TestProxyCutEndsLiveConnectionsAndRestoreAcceptsAgain covers both halves of
// the api the partition test uses: Cut must end connections that were already
// established and must not forward new ones, and Restore must make the same
// address usable again without restarting anything.
func TestProxyCutEndsLiveConnectionsAndRestoreAcceptsAgain(t *testing.T) {
	t.Parallel()
	proxy := natstest.NewProxy(t, "nats://"+startEchoServer(t))
	addr := proxyAddr(proxy)
	live := dialProxy(t, addr)
	echoOnce(t, live, "before")

	proxy.Cut()
	if err := live.SetReadDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	if _, err := live.Read(make([]byte, 1)); err == nil {
		t.Fatal("a connection established before Cut survived it")
	}

	// The TCP handshake can still succeed while cut, because the listener is
	// still open; what must not happen is forwarding.
	blocked := dialProxy(t, addr)
	if err := blocked.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	_, _ = blocked.Write([]byte("during"))
	if _, err := blocked.Read(make([]byte, len("during"))); err == nil {
		t.Fatal("a connection dialed during Cut was forwarded")
	}

	proxy.Restore()
	echoOnce(t, dialProxy(t, addr), "after")
}

// TestProxyCloseEndsConnectionsAndStopsListening checks the cleanup path. The
// test's own cleanup calls Close again, so this also pins that a second Close
// returns instead of blocking.
func TestProxyCloseEndsConnectionsAndStopsListening(t *testing.T) {
	t.Parallel()
	proxy := natstest.NewProxy(t, "nats://"+startEchoServer(t))
	addr := proxyAddr(proxy)
	live := dialProxy(t, addr)
	echoOnce(t, live, "before")

	proxy.Close()
	if _, err := (&net.Dialer{Timeout: time.Second}).DialContext(context.Background(), "tcp", addr); err == nil {
		t.Fatal("the proxy accepted a connection after Close")
	}
	if err := live.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatalf("set deadline: %v", err)
	}
	if _, err := live.Read(make([]byte, 1)); err == nil {
		t.Fatal("a connection established before Close survived it")
	}
}
