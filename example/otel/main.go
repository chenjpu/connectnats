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

// Command otel serves PingService over NATS with OpenTelemetry tracing on both
// sides, calls it, and prints the spans it produced.
//
// It needs a running NATS server. Point NATS_URL at it, or rely on the default
// nats://127.0.0.1:4222. Wire-up rules and limits are in docs/observability.md.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"strings"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/otelconnect"
	"github.com/chenjpu/connectnats"
	v1 "github.com/chenjpu/connectnats/example/ping/v1"
	"github.com/chenjpu/connectnats/example/ping/v1/pingv1connect"
	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// maxCountUpMessages bounds one CountUp call. The request number is client
// input, so without a cap one call can hold a goroutine and the NATS link for
// an arbitrarily long time; counting to MaxInt64 would also overflow int64 and
// never terminate.
const maxCountUpMessages = 1000

// pingServer serves two of the four RPC shapes. The rest stay unimplemented so
// the example stays focused on instrumentation.
type pingServer struct {
	pingv1connect.UnimplementedPingServiceHandler
}

func (pingServer) Ping(_ context.Context, req *v1.PingRequest) (*v1.PingResponse, error) {
	return &v1.PingResponse{Number: req.GetNumber(), Text: req.GetText()}, nil
}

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

// natsSpanAttributes runs inside the OpenTelemetry interceptor, so the RPC span
// already exists. It records the NATS facts that the RPC semantic conventions
// cannot know: the method subject, the queue group that received the call, and
// the stream identifier this transport assigned.
//
// Interceptors run in argument order, so this must come after the otelconnect
// interceptor in connect.NewServer.
func natsSpanAttributes(next connect.ServerFunc) connect.ServerFunc {
	return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
		info, ok := connect.CallInfoForServerContext(ctx)
		if ok {
			if transport, ok := info.TransportInfo.(*connectnats.ServerInfo); ok {
				trace.SpanFromContext(ctx).SetAttributes(
					attribute.String("nats.subject", transport.Subject),
					attribute.String("nats.stream_id", transport.StreamID),
					attribute.String("nats.queue_group", transport.QueueGroup),
				)
			}
		}
		return next(ctx, spec, stream)
	}
}

// spanPrinter writes each finished span as one line, followed by its attributes
// and links. A production program exports to an OTLP collector instead.
type spanPrinter struct {
	out io.Writer
}

func (p spanPrinter) ExportSpans(_ context.Context, spans []sdktrace.ReadOnlySpan) error {
	for _, span := range spans {
		parent := "-"
		if span.Parent().IsValid() {
			parent = span.Parent().SpanID().String()
		}
		if _, err := fmt.Fprintf(
			p.out, "%s %-6s %-46s trace=%s span=%s parent=%s\n",
			span.StartTime().Format("15:04:05.000"),
			span.SpanKind(),
			span.Name(),
			span.SpanContext().TraceID(),
			span.SpanContext().SpanID(),
			parent,
		); err != nil {
			return err
		}
		if _, err := fmt.Fprintf(p.out, "       attrs %s\n", span.Attributes()); err != nil {
			return err
		}
		for _, link := range span.Links() {
			if _, err := fmt.Fprintf(p.out, "       link  span=%s\n", link.SpanContext.SpanID()); err != nil {
				return err
			}
		}
	}
	return nil
}

func (spanPrinter) Shutdown(context.Context) error { return nil }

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

	// One provider for both sides so client and server spans share a process.
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(
		sdktrace.NewSimpleSpanProcessor(spanPrinter{out: os.Stdout}),
	))
	defer func() { _ = provider.Shutdown(context.Background()) }()

	serverConn, err := nats.Connect(url)
	if err != nil {
		return fmt.Errorf("connect to NATS at %s: %w", redactURL(url), err)
	}
	defer serverConn.Close()
	clientConn, err := nats.Connect(url)
	if err != nil {
		return fmt.Errorf("connect client to NATS at %s: %w", redactURL(url), err)
	}
	defer clientConn.Close()

	serverInterceptor, err := otelconnect.NewServerInterceptor(
		otelconnect.WithTracerProvider(provider),
		otelconnect.WithPropagator(propagation.TraceContext{}),
		// Without this, an inbound remote span is untrusted: the server span
		// starts a new trace and only links to the caller, so one RPC appears
		// as two traces. This is the v2 default, not a NATS-specific quirk.
		otelconnect.WithTrustRemote(),
	)
	if err != nil {
		return fmt.Errorf("server interceptor: %w", err)
	}

	server := connect.NewServer(serverInterceptor, natsSpanAttributes)
	pingv1connect.RegisterPingServiceHandler(server, pingServer{})
	service, err := connectnats.Mount(serverConn, server)
	if err != nil {
		return fmt.Errorf("mount: %w", err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := service.Shutdown(ctx); err != nil {
			log.Printf("shutdown: %v", err)
		}
	}()

	clientInterceptor, err := otelconnect.NewClientInterceptor(
		otelconnect.WithTracerProvider(provider),
		otelconnect.WithPropagator(propagation.TraceContext{}),
	)
	if err != nil {
		return fmt.Errorf("client interceptor: %w", err)
	}
	transport, err := connectnats.NewTransport(clientConn)
	if err != nil {
		return fmt.Errorf("transport: %w", err)
	}
	defer func() { _ = transport.Close() }()
	client := pingv1connect.NewPingServiceClient(
		connect.NewClient(transport, clientInterceptor),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	ping, err := client.Ping(ctx, &v1.PingRequest{Number: 42, Text: "otel"})
	if err != nil {
		return fmt.Errorf("ping: %w", err)
	}
	if _, err := fmt.Fprintf(os.Stdout, "Ping: number=%d text=%q\n", ping.GetNumber(), ping.GetText()); err != nil {
		return err
	}

	up, err := client.CountUp(ctx, &v1.CountUpRequest{Number: 3})
	if err != nil {
		return fmt.Errorf("count up: %w", err)
	}
	for {
		msg, err := up.Receive()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("count up receive: %w", err)
		}
		if _, err := fmt.Fprintf(os.Stdout, "CountUp: %d\n", msg.GetNumber()); err != nil {
			return err
		}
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
