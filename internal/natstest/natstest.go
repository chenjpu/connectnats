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
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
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
	tb.Cleanup(func() {
		srv.Shutdown()
		srv.WaitForShutdown()
	})

	conn, err := nats.Connect(srv.ClientURL())
	if err != nil {
		tb.Fatalf("natstest: connect: %v", err)
	}
	tb.Cleanup(conn.Close)
	return conn, srv
}
