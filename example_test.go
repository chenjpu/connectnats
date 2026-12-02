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

package connectnats_test

import (
	"context"
	"log"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	"github.com/nats-io/nats.go"
)

// The examples below assume a NATS server at nats.DefaultURL. They have no
// output comment, so "go test" compiles but does not execute them.

// ExampleNewTransport builds the client half: wrap an existing NATS connection
// in a Transport, then pass connect.NewClient to generated code.
func ExampleNewTransport() {
	conn, err := nats.Connect(nats.DefaultURL)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	transport, err := connectnats.NewTransport(
		conn,
		connectnats.WithWindow(16),
		connectnats.WithKeepalive(30*time.Second, 90*time.Second),
	)
	if err != nil {
		log.Print(err)
		return
	}
	client := connect.NewClient(transport)
	_ = client // pingv1connect.NewPingServiceClient(client)
}

// ExampleMount builds the server half: register handlers on a connect.Server,
// then mount it on a NATS connection. Every instance sharing the same queue
// group load-balances opens of the same procedure.
func ExampleMount() {
	conn, err := nats.Connect(nats.DefaultURL)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	server := connect.NewServer()
	// pingv1connect.RegisterPingServiceHandler(server, pingServer{})
	service, err := connectnats.Mount(conn, server, connectnats.WithQueueGroup("ping"))
	if err != nil {
		log.Print(err)
		return
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = service.Shutdown(ctx)
	}()
}

// ExampleWithMetrics wires the optional stream callbacks. The zero Metrics
// value disables them, so the transport stays silent by default.
func ExampleWithMetrics() {
	metrics := connectnats.Metrics{
		StreamStarted: func(info connectnats.StreamMetrics) {
			_ = info // count active streams by pairing with StreamEnded
		},
		StreamEnded: func(info connectnats.StreamMetrics, err *connect.Error) {
			_ = info
			_ = err // nil is a clean end; connect.CodeOf(err) buckets failures
		},
		CreditBlocked: func(info connectnats.StreamMetrics) {
			_ = info // Send had to wait for the peer's receive window
		},
	}
	_ = connectnats.WithMetrics(metrics)
}
