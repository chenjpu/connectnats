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

// Package natstest starts in-process NATS servers for tests.
package natstest

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/chenjpu/connectnats/internal/testgate"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

// liveMu guards live, the set of in-process servers that have not shut down
// yet. A server that outlives its test keeps its loopback listener open, and a
// long Windows run can then run out of ephemeral ports for unrelated tests.
// The TestMain gate below turns that silent leak into a package failure.
var (
	liveMu sync.Mutex
	live   = make(map[*server.Server]string)
)

// readyTimeout bounds how long RunServer waits for the server to accept
// connections. A local in-process server is ready in milliseconds, so this is
// only a guard against a hung CI machine.
const readyTimeout = 10 * time.Second

// RunServer starts a NATS server on a random loopback port and returns a
// connected client. Everything is torn down when the test finishes.
func RunServer(tb testing.TB) (*nats.Conn, *server.Server) {
	tb.Helper()
	return RunServerWithOptions(tb, nil)
}

// RunServerWithOptions is RunServer with a hook that adjusts the server options
// before it starts, for tests that need a non-default limit. The hook runs after
// the loopback defaults, so it may override them.
func RunServerWithOptions(tb testing.TB, configure func(*server.Options)) (*nats.Conn, *server.Server) {
	tb.Helper()
	opts := &server.Options{
		Host:   "127.0.0.1",
		Port:   -1, // let the OS pick a free port
		NoLog:  true,
		NoSigs: true,
	}
	if configure != nil {
		configure(opts)
	}
	srv, err := server.NewServer(opts)
	if err != nil {
		tb.Fatalf("natstest: new server: %v", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(readyTimeout) {
		srv.Shutdown()
		tb.Fatalf("natstest: server did not become ready within %v", readyTimeout)
	}
	track(srv)
	tb.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
		untrack(srv)
	})

	conn, err := nats.Connect(srv.ClientURL())
	if err != nil {
		tb.Fatalf("natstest: connect: %v", err)
	}
	tb.Cleanup(conn.Close)
	return conn, srv
}

// track records a running server. The goroutine removes it as soon as the
// server actually stops, so LiveServers stays truthful even when a test shuts
// a server down in the middle of the test instead of waiting for cleanup.
func track(srv *server.Server) {
	addr := ""
	if listener := srv.Addr(); listener != nil {
		addr = listener.String()
	}
	liveMu.Lock()
	live[srv] = addr
	liveMu.Unlock()
	go func() {
		srv.WaitForShutdown()
		untrack(srv)
	}()
}

// untrack removes a server exactly once. Both the cleanup and the watcher call
// it, and a map delete is idempotent.
func untrack(srv *server.Server) {
	liveMu.Lock()
	delete(live, srv)
	liveMu.Unlock()
}

// LiveServers returns the listen addresses of in-process NATS servers that are
// still running, sorted for stable output. It is the state CheckClean inspects.
func LiveServers() []string {
	liveMu.Lock()
	addrs := make([]string, 0, len(live))
	for _, addr := range live {
		addrs = append(addrs, addr)
	}
	liveMu.Unlock()
	sort.Strings(addrs)
	return addrs
}

// CheckClean fails when an in-process NATS server outlived the tests. Each
// server binds a loopback port, so a leak survives until the test binary exits
// and, on a machine that runs the suite repeatedly, can exhaust the ephemeral
// port range for every other process.
//
// Cleanups remove servers synchronously, so this needs no grace period after
// testing.M.Run returns.
func CheckClean() error {
	addrs := LiveServers()
	if len(addrs) == 0 {
		return nil
	}
	return fmt.Errorf(
		"natstest: %d in-process NATS server(s) still running after the tests: %s\n"+
			"every natstest.RunServer server must be shut down before the test binary exits",
		len(addrs),
		strings.Join(addrs, ", "),
	)
}

// Main runs a package's tests and fails the package if an in-process NATS
// server is still running or the binary retained OS resources afterwards.
// Packages that also check goroutine leaks should keep their own TestMain and
// call CheckClean and testgate directly.
func Main(m *testing.M) {
	baseline := testgate.Take()
	code := m.Run()
	if code == 0 {
		if err := CheckClean(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			code = 1
		}
		if err := baseline.Check(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			code = 1
		}
	}
	os.Exit(code)
}
