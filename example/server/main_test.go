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

package main

import (
	"context"
	"errors"
	"io"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	v1 "github.com/chenjpu/connectnats/example/ping/v1"
	"github.com/chenjpu/connectnats/example/ping/v1/pingv1connect"
	"github.com/chenjpu/connectnats/internal/natstest"
)

// TestMain fails the package if a test leaves an in-process NATS server
// running. A leaked listener keeps its port until the test binary exits.
func TestMain(m *testing.M) {
	natstest.Main(m)
}

// TestPingServiceOverNATS runs the example's server handler and client against
// an in-process NATS server, so every RPC goes through the real wire protocol
// without an external process.
func TestPingServiceOverNATS(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)

	server := connect.NewServer()
	pingv1connect.RegisterPingServiceHandler(server, pingServer{})
	service, err := connectnats.Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := connectnats.NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	client := pingv1connect.NewPingServiceClient(connect.NewClient(transport))
	ctx := context.Background()

	t.Run("Ping", func(t *testing.T) {
		t.Parallel()
		res, err := client.Ping(ctx, &v1.PingRequest{Number: 42, Text: "hello"})
		if err != nil {
			t.Fatalf("Ping: %v", err)
		}
		if res.Number != 42 || res.Text != "hello" {
			t.Errorf("Ping = %d/%q, want 42/%q", res.Number, res.Text, "hello")
		}
	})

	t.Run("CountUp", func(t *testing.T) {
		t.Parallel()
		stream, err := client.CountUp(ctx, &v1.CountUpRequest{Number: 3})
		if err != nil {
			t.Fatalf("CountUp: %v", err)
		}
		var got []int64
		for {
			msg, err := stream.Receive()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("CountUp.Receive: %v", err)
			}
			got = append(got, msg.Number)
		}
		if len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 3 {
			t.Errorf("CountUp = %v, want [1 2 3]", got)
		}
		_ = stream.Close()
	})

	t.Run("Sum", func(t *testing.T) {
		t.Parallel()
		stream, err := client.Sum(ctx)
		if err != nil {
			t.Fatalf("Sum: %v", err)
		}
		for i := int64(1); i <= 3; i++ {
			if err := stream.Send(&v1.SumRequest{Number: i}); err != nil {
				t.Fatalf("Sum.Send: %v", err)
			}
		}
		res, err := stream.CloseAndReceive()
		if err != nil {
			t.Fatalf("Sum.CloseAndReceive: %v", err)
		}
		if res.Sum != 6 {
			t.Errorf("Sum = %d, want 6", res.Sum)
		}
	})

	t.Run("CumSum", func(t *testing.T) {
		t.Parallel()
		stream, err := client.CumSum(ctx)
		if err != nil {
			t.Fatalf("CumSum: %v", err)
		}
		want := []int64{1, 3, 6}
		for i, wantSum := range want {
			if err := stream.Send(&v1.CumSumRequest{Number: int64(i + 1)}); err != nil {
				t.Fatalf("CumSum.Send: %v", err)
			}
			msg, err := stream.Receive()
			if err != nil {
				t.Fatalf("CumSum.Receive: %v", err)
			}
			if msg.Sum != wantSum {
				t.Errorf("CumSum after %d = %d, want %d", i+1, msg.Sum, wantSum)
			}
		}
		if err := stream.CloseSend(); err != nil {
			t.Fatalf("CumSum.CloseSend: %v", err)
		}
		if _, err := stream.Receive(); !errors.Is(err, io.EOF) {
			t.Errorf("CumSum after close-send = %v, want io.EOF", err)
		}
		_ = stream.Close()
	})
}
