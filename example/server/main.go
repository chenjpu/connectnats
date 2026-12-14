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

// Command server serves the example PingService over NATS.
//
// It needs a running NATS server. Point NATS_URL at it, or rely on the default
// nats://127.0.0.1:4222.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	v1 "github.com/chenjpu/connectnats/example/ping/v1"
	"github.com/chenjpu/connectnats/example/ping/v1/pingv1connect"
	"github.com/nats-io/nats.go"
)

// maxCountUpMessages bounds one CountUp call. The request number is client
// input, so without a cap one call can hold a goroutine and the NATS link for
// an arbitrarily long time; counting to MaxInt64 would also overflow int64 and
// never terminate.
const maxCountUpMessages = 1000

// pingServer implements pingv1connect.PingServiceHandler. Embedding
// UnimplementedPingServiceHandler keeps it forward compatible: a method added
// to the schema returns CodeUnimplemented instead of breaking the build.
type pingServer struct {
	pingv1connect.UnimplementedPingServiceHandler
}

// Ping is unary: one request, one response.
func (pingServer) Ping(_ context.Context, req *v1.PingRequest) (*v1.PingResponse, error) {
	return &v1.PingResponse{Number: req.Number, Text: req.Text}, nil
}

// Sum is client-streaming: it reads until the client closes the request
// direction, which Receive reports as io.EOF.
func (pingServer) Sum(_ context.Context, stream pingv1connect.PingServiceSumServerStream) (*v1.SumResponse, error) {
	var total int64
	for {
		req, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			return &v1.SumResponse{Sum: total}, nil
		}
		if err != nil {
			return nil, err
		}
		total += req.Number
	}
}

// CountUp is server-streaming: it sends one message per number and returns.
func (pingServer) CountUp(_ context.Context, req *v1.CountUpRequest, stream pingv1connect.PingServiceCountUpServerStream) error {
	n := req.GetNumber()
	if n < 0 || n > maxCountUpMessages {
		return connect.NewError(connect.CodeInvalidArgument,
			fmt.Sprintf("number must be between 0 and %d", maxCountUpMessages))
	}
	for i := int64(1); i <= n; i++ {
		if err := stream.Send(&v1.CountUpResponse{Number: i}); err != nil {
			return err
		}
	}
	return nil
}

// CumSum is bidirectional: each request produces one response while both
// directions stay open. Receive returns io.EOF once the client half-closes.
func (pingServer) CumSum(_ context.Context, stream pingv1connect.PingServiceCumSumServerStream) error {
	var total int64
	for {
		req, err := stream.Receive()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		total += req.Number
		if err := stream.Send(&v1.CumSumResponse{Sum: total}); err != nil {
			return err
		}
	}
}

// serverLoggingInterceptor logs failed RPCs. Interceptors are plain functions
// in connect-go v2, so the same ones work over NATS and over HTTP.
func serverLoggingInterceptor(next connect.ServerFunc) connect.ServerFunc {
	return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
		err := next(ctx, spec, stream)
		if err != nil {
			log.Printf("rpc failed: procedure=%s code=%s error=%v", spec.Procedure, connect.CodeOf(err), err)
		}
		return err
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
	// The nats.go defaults (60 retries two seconds apart) turn an outage longer
	// than about two minutes into a permanently closed connection: the service
	// subscriptions, the cancel subtree and the request inbox pool are gone, and
	// run would keep waiting for a signal while serving nothing. Retry forever
	// instead, log async errors, and turn the one close nats.go will not retry
	// into an exit the operator can see.
	closed := make(chan struct{}, 1)
	conn, err := nats.Connect(url,
		nats.MaxReconnects(-1),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			log.Printf("nats: %v", err)
		}),
		nats.ClosedHandler(func(*nats.Conn) {
			select {
			case closed <- struct{}{}:
			default:
			}
		}),
	)
	if err != nil {
		return fmt.Errorf("connect to NATS at %s: %w", redactURL(url), err)
	}
	defer conn.Close()

	server := connect.NewServer(serverLoggingInterceptor)
	pingv1connect.RegisterPingServiceHandler(server, pingServer{})
	// Mount creates the service subscriptions. Every instance of this command
	// joins the same queue group, so NATS spreads calls over them: open frames
	// are load balanced, while each call stays on the instance that accepted it.
	//
	// WithMicroDiscovery publishes the service on the NATS micro control
	// subjects, so `nats micro ls` lists it as
	// "connectnats-example-ping-v1-PingService" without any per-service naming
	// configuration. The adapter is opt-in because it adds one $SRV.>
	// subscription and requires publish permission for the reply inbox.
	service, err := connectnats.Mount(conn, server,
		connectnats.WithQueueGroup("ping"),
		connectnats.WithMicroDiscovery(connectnats.MicroConfig{Version: "1.0.0"}),
	)
	if err != nil {
		return fmt.Errorf("mount %s: %w", pingv1connect.PingServiceName, err)
	}
	log.Printf(
		"serving %s on %s with %d NATS subscriptions",
		pingv1connect.PingServiceName,
		redactURL(url),
		service.SubscriptionCount(),
	)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	select {
	case <-ctx.Done():
	case <-closed:
		return errors.New("NATS connection closed; the service is no longer receiving calls")
	}

	// Shutdown stops accepting calls, ends the ones in flight with
	// CodeUnavailable, and removes the service subscriptions. It does not close
	// conn: the connection may be shared, so the process releases it.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := service.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	return nil
}

// redactURL drops the userinfo, so a NATS_URL like nats://user:pass@host never
// reaches a log line or a returned error.
func redactURL(raw string) string {
	at := strings.LastIndex(raw, "@")
	if at < 0 {
		return raw
	}
	if schemeEnd := strings.Index(raw, "://"); schemeEnd >= 0 && schemeEnd < at {
		return raw[:schemeEnd+3] + raw[at+1:]
	}
	return raw[at+1:]
}
