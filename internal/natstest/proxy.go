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

package natstest

import (
	"context"
	"net"
	"net/url"
	"sync"
	"testing"
	"time"
)

// WANDelay is the one-way delay the WAN tests inject: 20 ms each way is at
// least a 40 ms round trip, roughly an inter-region link. The delay is applied
// per forwarded chunk, so a request split across several writes pays it more
// than once. It is slow enough that a credit round trip dominates a small
// stream, and short enough to keep the suite quick.
const WANDelay = 20 * time.Millisecond

// Proxy is a loopback TCP proxy in front of a NATS server. It exists for tests
// that need something a plain loopback listener cannot provide: a fixed one-way
// delay, or a hard cut that leaves the server itself running. Native NATS
// tooling for this (toxiproxy, tc netem) needs privileges or a container, so
// the emulation stays in process.
//
// Every connection is closed when the test finishes, so the root package's
// goroutine-leak check sees a clean process.
type Proxy struct {
	tb       testing.TB
	scheme   string
	user     *url.Userinfo
	upstream string
	listener net.Listener
	wg       sync.WaitGroup
	// done is closed by Close, so a delayed forward stops waiting instead of
	// holding Close for a whole injected delay.
	done chan struct{}

	mu     sync.Mutex
	delay  time.Duration
	cut    bool
	closed bool
	conns  map[net.Conn]struct{}
}

// NewProxy starts a proxy in front of targetURL and registers its shutdown with
// the test. targetURL is a NATS client URL such as the one RunServer returns.
func NewProxy(tb testing.TB, targetURL string) *Proxy {
	tb.Helper()
	parsed, err := url.Parse(targetURL)
	if err != nil {
		tb.Fatalf("natstest: parse proxy target %q: %v", targetURL, err)
	}
	if parsed.Host == "" {
		tb.Fatalf("natstest: proxy target %q has no host (want nats://host:port)", targetURL)
	}
	scheme := parsed.Scheme
	if scheme == "" {
		scheme = "nats"
	}
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		tb.Fatalf("natstest: proxy listen: %v", err)
	}
	proxy := &Proxy{
		tb:       tb,
		scheme:   scheme,
		user:     parsed.User,
		upstream: parsed.Host,
		listener: listener,
		done:     make(chan struct{}),
		conns:    make(map[net.Conn]struct{}),
	}
	proxy.wg.Add(1)
	go proxy.accept()
	tb.Cleanup(proxy.Close)
	return proxy
}

// URL returns the client URL that reaches the proxied server. It keeps the
// scheme and credentials of the target, so a proxy in front of an authenticated
// server still yields a URL the client can log in with.
func (p *Proxy) URL() string {
	u := url.URL{Scheme: p.scheme, Host: p.listener.Addr().String(), User: p.user}
	return u.String()
}

// SetLatency sets the one-way delay applied to every chunk written through the
// proxy. Zero restores a plain forwarder.
func (p *Proxy) SetLatency(delay time.Duration) {
	p.mu.Lock()
	p.delay = delay
	p.mu.Unlock()
}

// Cut drops every live connection and refuses new ones until Restore. The
// upstream server keeps running, so this is the client-side half of a
// partition, not a server shutdown.
func (p *Proxy) Cut() {
	p.mu.Lock()
	p.cut = true
	live := make([]net.Conn, 0, len(p.conns))
	for conn := range p.conns {
		live = append(live, conn)
	}
	p.mu.Unlock()
	for _, conn := range live {
		_ = conn.Close()
	}
}

// Restore accepts connections again. Connections cut earlier are not revived:
// the client reconnects on its own.
func (p *Proxy) Restore() {
	p.mu.Lock()
	p.cut = false
	p.mu.Unlock()
}

// Close stops the proxy and closes every connection. It waits for the accept
// loop and the per-connection goroutines, so a test that returns right after
// cleanup has no proxy goroutine left behind. It is idempotent: a test that
// calls it explicitly still gets a safe second call from its cleanup.
func (p *Proxy) Close() {
	_ = p.listener.Close()
	p.mu.Lock()
	// Marking the proxy closed inside the same critical section that snapshots
	// the connections is what makes the snapshot complete: an accept that
	// already returned from Accept either registered before this lock (and is
	// in live) or observes closed below and closes the connection itself.
	first := !p.closed
	p.closed = true
	if first {
		close(p.done)
	}
	live := make([]net.Conn, 0, len(p.conns))
	for conn := range p.conns {
		live = append(live, conn)
	}
	p.mu.Unlock()
	for _, conn := range live {
		_ = conn.Close()
	}
	p.wg.Wait()
}

func (p *Proxy) accept() {
	defer p.wg.Done()
	for {
		conn, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		stop := p.cut || p.closed
		if !stop {
			p.conns[conn] = struct{}{}
		}
		p.mu.Unlock()
		if stop {
			_ = conn.Close()
			continue
		}
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.handle(conn)
		}()
	}
}

func (p *Proxy) handle(client net.Conn) {
	defer p.forget(client)
	upstream, err := (&net.Dialer{Timeout: 2 * time.Second}).DialContext(context.Background(), "tcp", p.upstream)
	if err != nil {
		// The client only sees its connection close, so without this line the
		// real cause (upstream down, wrong address, dial timeout) is lost.
		p.tb.Logf("natstest: proxy dial upstream %q: %v", p.upstream, err)
		_ = client.Close()
		return
	}
	p.mu.Lock()
	stop := p.cut || p.closed
	if !stop {
		p.conns[upstream] = struct{}{}
	}
	p.mu.Unlock()
	if stop {
		_ = client.Close()
		_ = upstream.Close()
		return
	}
	defer p.forget(upstream)

	// Both directions close both ends when they stop, so neither goroutine can
	// block on a read that will never return.
	done := make(chan struct{})
	go func() {
		p.pipe(upstream, client)
		_ = client.Close()
		_ = upstream.Close()
		close(done)
	}()
	p.pipe(client, upstream)
	_ = client.Close()
	_ = upstream.Close()
	<-done
}

func (p *Proxy) forget(conn net.Conn) {
	p.mu.Lock()
	delete(p.conns, conn)
	p.mu.Unlock()
}

func (p *Proxy) pipe(dst, src net.Conn) {
	buffer := make([]byte, 32<<10)
	for {
		n, err := src.Read(buffer)
		if n > 0 {
			p.mu.Lock()
			delay := p.delay
			p.mu.Unlock()
			if delay > 0 {
				// Wait out the injected delay, but let Close interrupt it: a
				// sleeping forward would otherwise hold the whole teardown for
				// up to one delay per pipe.
				timer := time.NewTimer(delay)
				select {
				case <-timer.C:
				case <-p.done:
					timer.Stop()
					return
				}
			}
			// io.Writer may accept less than len(chunk) with no error; loop so
			// a short write does not silently drop the rest of the chunk.
			chunk := buffer[:n]
			for len(chunk) > 0 {
				written, writeErr := dst.Write(chunk)
				if writeErr != nil {
					return
				}
				chunk = chunk[written:]
			}
		}
		if err != nil {
			return
		}
	}
}
