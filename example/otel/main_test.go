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
	"slices"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/otelconnect"
	"github.com/chenjpu/connectnats"
	v1 "github.com/chenjpu/connectnats/example/ping/v1"
	"github.com/chenjpu/connectnats/example/ping/v1/pingv1connect"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// TestMain fails the package if a test leaves an in-process NATS server
// running. A leaked listener keeps its port until the test binary exits.
func TestMain(m *testing.M) {
	natstest.Main(m)
}

// traceResult is what one instrumented unary call produced.
type traceResult struct {
	client  sdktrace.ReadOnlySpan
	server  sdktrace.ReadOnlySpan
	metrics []string // instrument names the SDK recorded at least once
}

// runOnce makes one instrumented unary call over a real NATS connection and
// copies out everything the OpenTelemetry SDK recorded.
func runOnce(t *testing.T, trustRemote bool) traceResult {
	t.Helper()
	serverConn, srv := natstest.RunServer(t)
	clientConn, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatalf("connect client to NATS: %v", err)
	}
	t.Cleanup(clientConn.Close)

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = meter.Shutdown(context.Background()) })

	serverOptions := []otelconnect.Option{
		otelconnect.WithTracerProvider(provider),
		otelconnect.WithMeterProvider(meter),
		otelconnect.WithPropagator(propagation.TraceContext{}),
	}
	if trustRemote {
		serverOptions = append(serverOptions, otelconnect.WithTrustRemote())
	}
	serverInterceptor, err := otelconnect.NewServerInterceptor(serverOptions...)
	if err != nil {
		t.Fatalf("server interceptor: %v", err)
	}
	clientInterceptor, err := otelconnect.NewClientInterceptor(
		otelconnect.WithTracerProvider(provider),
		otelconnect.WithMeterProvider(meter),
		otelconnect.WithPropagator(propagation.TraceContext{}),
	)
	if err != nil {
		t.Fatalf("client interceptor: %v", err)
	}

	server := connect.NewServer(serverInterceptor, natsSpanAttributes)
	pingv1connect.RegisterPingServiceHandler(server, pingServer{})
	service, err := connectnats.Mount(serverConn, server)
	if err != nil {
		t.Fatalf("mount: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = service.Shutdown(ctx)
	})
	transport, err := connectnats.NewTransport(clientConn)
	if err != nil {
		t.Fatalf("transport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	client := pingv1connect.NewPingServiceClient(
		connect.NewClient(transport, clientInterceptor),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := client.Ping(ctx, &v1.PingRequest{Number: 7, Text: "otel"}); err != nil {
		t.Fatalf("ping: %v", err)
	}

	var result traceResult
	deadline := time.Now().Add(5 * time.Second)
	for {
		for _, span := range recorder.Ended() {
			switch span.SpanKind() {
			case trace.SpanKindClient:
				result.client = span
			case trace.SpanKindServer:
				result.server = span
			}
		}
		if result.client != nil && result.server != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("spans not both ended: client=%v server=%v", result.client, result.server)
		}
		time.Sleep(5 * time.Millisecond)
	}

	var resource metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &resource); err != nil {
		t.Fatalf("collect metrics: %v", err)
	}
	for _, scope := range resource.ScopeMetrics {
		for _, metric := range scope.Metrics {
			result.metrics = append(result.metrics, metric.Name)
		}
	}
	return result
}

// TestTrustedRemoteJoinsTheTrace pins the wiring this example recommends: with
// WithTrustRemote on the server, both spans share a trace and the call appears
// once, with the NATS subject and queue group attached to the server span.
func TestTrustedRemoteJoinsTheTrace(t *testing.T) {
	got := runOnce(t, true)

	if got.server.SpanContext().TraceID() != got.client.SpanContext().TraceID() {
		t.Fatalf("trace ids differ: client %s, server %s",
			got.client.SpanContext().TraceID(), got.server.SpanContext().TraceID())
	}
	if got.server.Parent().SpanID() != got.client.SpanContext().SpanID() {
		t.Fatalf("server parent %s is not the client span %s",
			got.server.Parent().SpanID(), got.client.SpanContext().SpanID())
	}

	subject, ok := attributeValue(got.server.Attributes(), "nats.subject")
	if !ok {
		t.Fatalf("server span has no nats.subject; attributes=%v", got.server.Attributes())
	}
	procedure := strings.TrimLeft(got.server.Name(), "/")
	if want := "connect.rpc." + strings.ReplaceAll(procedure, "/", "."); subject != want {
		t.Fatalf("nats.subject = %q, want %q", subject, want)
	}
	if group, ok := attributeValue(got.server.Attributes(), "nats.queue_group"); !ok || group == "" {
		t.Fatalf("server span has no nats.queue_group; attributes=%v", got.server.Attributes())
	}
	if streamID, ok := attributeValue(got.server.Attributes(), "nats.stream_id"); !ok || streamID == "" {
		t.Fatalf("server span has no nats.stream_id; attributes=%v", got.server.Attributes())
	}

	for _, want := range []string{"rpc.client.call.duration", "rpc.server.call.duration"} {
		if !slices.Contains(got.metrics, want) {
			t.Fatalf("metric %s not recorded; got %v", want, got.metrics)
		}
	}
}

// TestUntrustedRemoteIsLinked pins the otelconnect v2 default that this example
// opts out of: without WithTrustRemote the server span starts a new trace and
// links to the caller instead of parenting under it.
func TestUntrustedRemoteIsLinked(t *testing.T) {
	got := runOnce(t, false)

	if got.server.SpanContext().TraceID() == got.client.SpanContext().TraceID() {
		t.Fatalf("expected two traces without WithTrustRemote, both are %s",
			got.client.SpanContext().TraceID())
	}
	links := got.server.Links()
	if len(links) != 1 {
		t.Fatalf("server span links = %d, want 1", len(links))
	}
	if links[0].SpanContext.SpanID() != got.client.SpanContext().SpanID() {
		t.Fatalf("link points at %s, want the client span %s",
			links[0].SpanContext.SpanID(), got.client.SpanContext().SpanID())
	}
}

func attributeValue(attrs []attribute.KeyValue, key string) (string, bool) {
	for _, attr := range attrs {
		if string(attr.Key) == key {
			return attr.Value.AsString(), true
		}
	}
	return "", false
}
