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

// Command client calls the example PingService over NATS.
//
// It needs a running NATS server. Point NATS_URL at it, or rely on the default
// nats://127.0.0.1:4222. Run the server command first.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connectnats"
	v1 "connectrpc.com/connectnats/example/ping/v1"
	"connectrpc.com/connectnats/example/ping/v1/pingv1connect"
	"github.com/nats-io/nats.go"
)

// clientLoggingInterceptor logs each call before the stream is opened.
func clientLoggingInterceptor(next connect.ClientFunc) connect.ClientFunc {
	return func(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
		log.Printf("calling %s", spec.Procedure)
		return next(ctx, spec)
	}
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	url := os.Getenv("NATS_URL")
	if url == "" {
		url = nats.DefaultURL
	}
	conn, err := nats.Connect(url)
	if err != nil {
		return fmt.Errorf("connect to NATS at %s: %w", url, err)
	}
	defer conn.Close()

	// The transport owns only the subscriptions it creates. Close ends the calls
	// in flight and releases them; it leaves conn open for other users.
	transport, err := connectnats.NewTransport(conn)
	if err != nil {
		return fmt.Errorf("new transport: %w", err)
	}
	defer func() { _ = transport.Close() }()

	ctx := context.Background()
	client := pingv1connect.NewPingServiceClient(
		connect.NewClient(transport, clientLoggingInterceptor),
	)

	// Unary.
	ping, err := client.Ping(ctx, &v1.PingRequest{Number: 42, Text: "hello"})
	if err != nil {
		return fmt.Errorf("ping: %w", err)
	}
	log.Printf("Ping: number=%d text=%q", ping.Number, ping.Text)

	// Server-streaming: Receive reports io.EOF after the last message.
	countUp, err := client.CountUp(ctx, &v1.CountUpRequest{Number: 3})
	if err != nil {
		return fmt.Errorf("count-up: %w", err)
	}
	for {
		msg, err := countUp.Receive()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("count-up receive: %w", err)
		}
		log.Printf("CountUp: %d", msg.Number)
	}
	_ = countUp.Close()

	// Client-streaming: send everything, close the request direction, and read
	// the single response.
	sum, err := client.Sum(ctx)
	if err != nil {
		return fmt.Errorf("sum: %w", err)
	}
	for i := int64(1); i <= 3; i++ {
		if err := sum.Send(&v1.SumRequest{Number: i}); err != nil {
			return fmt.Errorf("sum send: %w", err)
		}
	}
	sumResponse, err := sum.CloseAndReceive()
	if err != nil {
		return fmt.Errorf("sum close-and-receive: %w", err)
	}
	log.Printf("Sum: %d", sumResponse.Sum)

	// Bidirectional (experimental): every Send is answered while both
	// directions stay open. CloseSend ends the request direction.
	cumSum, err := client.CumSum(ctx)
	if err != nil {
		return fmt.Errorf("cum-sum: %w", err)
	}
	for i := int64(1); i <= 3; i++ {
		if err := cumSum.Send(&v1.CumSumRequest{Number: i}); err != nil {
			return fmt.Errorf("cum-sum send: %w", err)
		}
		msg, err := cumSum.Receive()
		if err != nil {
			return fmt.Errorf("cum-sum receive: %w", err)
		}
		log.Printf("CumSum: sent %d, running total %d", i, msg.Sum)
	}
	if err := cumSum.CloseSend(); err != nil {
		return fmt.Errorf("cum-sum close-send: %w", err)
	}
	if _, err := cumSum.Receive(); err != nil && !errors.Is(err, io.EOF) {
		return fmt.Errorf("cum-sum: want io.EOF after close-send: %w", err)
	}
	_ = cumSum.Close()
	return nil
}
