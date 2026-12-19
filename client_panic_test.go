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

package connectnats

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectgzip"
	"connectrpc.com/connect/v2/connectproto"
	"github.com/chenjpu/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// clientPanicCodec delegates to the binary proto codec and can panic in the
// two codec hooks the client calls with user data.
type clientPanicCodec struct {
	connect.Codec
	marshalPanic   atomic.Bool
	unmarshalPanic atomic.Bool
	panicValue     any
}

func (c *clientPanicCodec) MarshalWrite(ctx context.Context, dst io.Writer, msg any) error {
	if c.marshalPanic.Load() {
		panic(c.panicValue)
	}
	return c.Codec.MarshalWrite(ctx, dst, msg)
}

func (c *clientPanicCodec) UnmarshalRead(ctx context.Context, src io.Reader, msg any) error {
	if c.unmarshalPanic.Load() {
		panic(c.panicValue)
	}
	return c.Codec.UnmarshalRead(ctx, src, msg)
}

// clientPanicDecompressor delegates Compress to gzip and can panic in
// Decompress, which is the response-side compressor hook.
type clientPanicDecompressor struct {
	connect.Compressor
	decompressPanic atomic.Bool
	panicValue      any
}

func (c *clientPanicDecompressor) Decompress(r io.Reader) (io.ReadCloser, error) {
	if c.decompressPanic.Load() {
		panic(c.panicValue)
	}
	return c.Compressor.Decompress(r)
}

type clientPanicEnd struct {
	info    StreamMetrics
	outcome *connect.Error
}

// clientPanicMetrics records the StreamEnded callbacks of one client panic test.
type clientPanicMetrics struct {
	mu   sync.Mutex
	ends []clientPanicEnd
}

func (m *clientPanicMetrics) metrics() Metrics {
	return Metrics{
		StreamEnded: func(info StreamMetrics, outcome *connect.Error) {
			m.mu.Lock()
			m.ends = append(m.ends, clientPanicEnd{info: info, outcome: outcome})
			m.mu.Unlock()
		},
	}
}

func (m *clientPanicMetrics) onlyEnd(t *testing.T) clientPanicEnd {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.ends) != 1 {
		t.Fatalf("StreamEnded calls = %d, want 1", len(m.ends))
	}
	return m.ends[0]
}

// startClientPanicTest mounts server with serverOptions and returns a
// Transport built with clientOptions from an independent newOptions call.
func startClientPanicTest(
	t *testing.T,
	server *connect.Server,
	serverOptions, clientOptions []Option,
) *Transport {
	t.Helper()
	conn, _ := natstest.RunServer(t)
	service, err := Mount(conn, server, serverOptions...)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })
	transport, err := NewTransport(conn, clientOptions...)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	return transport
}

func newClientPanicEchoServer(spec connect.Spec) *connect.Server {
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: spec,
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
		},
	})
	return server
}

// newClientPanicHoldServer sends one response and keeps the call open until
// the client cancels it. It lets a Receive test panic while the stream is still
// active rather than racing a clean server end that already released it.
func newClientPanicHoldServer(spec connect.Spec) *connect.Server {
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: spec,
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			if err := stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value}); err != nil {
				return err
			}
			<-ctx.Done()
			return ctx.Err()
		},
	})
	return server
}

// capturePanic runs call and requires it to panic with want, returning the
// recovered value so the test can also check identity.
func capturePanic(t *testing.T, want any, call func()) any {
	t.Helper()
	var recovered any
	func() {
		defer func() { recovered = recover() }()
		call()
	}()
	if recovered != want {
		t.Fatalf("panic = %v, want %v", recovered, want)
	}
	return recovered
}

// assertClientPanicCleanup checks the invariant shared by every client hook
// panic: the call is released synchronously, the transport holds no route or
// slot, and Metrics saw one Internal end without a protocol error.
func assertClientPanicCleanup(t *testing.T, transport *Transport, m *clientPanicMetrics) {
	t.Helper()
	transport.mu.Lock()
	streams, pending := len(transport.streams), transport.pending
	transport.mu.Unlock()
	if streams != 0 || pending != 0 {
		t.Errorf("after the panic: %d streams, %d pending, want 0 and 0", streams, pending)
	}
	if got := transport.routeCount(); got != 0 {
		t.Errorf("after the panic: %d routes, want 0", got)
	}
	if err := transport.reserve(); err != nil {
		t.Errorf("concurrency slot after the panic: %v", err)
	} else {
		transport.abandon()
	}
	end := m.onlyEnd(t)
	if end.outcome == nil || end.outcome.Code() != connect.CodeInternal {
		t.Errorf("StreamEnded outcome = %v, want internal", end.outcome)
	} else if end.outcome.Message() != "panic in client codec" {
		t.Errorf("StreamEnded message = %q, want the fixed client panic message", end.outcome.Message())
	}
	if end.info.ProtocolErrors != 0 {
		t.Errorf("ProtocolErrors = %d, want 0", end.info.ProtocolErrors)
	}
}

func assertClientPanicCallTerminal(t *testing.T, call connect.ClientStream) {
	t.Helper()
	if err := call.Close(); err != nil {
		t.Errorf("Close after panic: %v", err)
	}
}

func TestClientStreamSendCodecPanicReleasesTheStream(t *testing.T) {
	t.Parallel()
	sentinel := &struct{ name string }{name: "marshal panic"}
	codec := &clientPanicCodec{Codec: connectproto.NewBinaryCodec(), panicValue: sentinel}
	codec.marshalPanic.Store(true)
	recorder := &clientPanicMetrics{}
	transport := startClientPanicTest(
		t,
		newClientPanicEchoServer(serverStreamSpec()),
		nil,
		[]Option{
			WithMaxConcurrentCalls(1),
			WithCodecs(codec),
			WithMetrics(recorder.metrics()),
		},
	)
	stream, err := transport.NewClientStream(context.Background(), serverStreamSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}

	capturePanic(t, sentinel, func() {
		_ = stream.Send(&wrapperspb.StringValue{Value: "boom"})
	})
	assertClientPanicCleanup(t, transport, recorder)
	if err := stream.Send(&wrapperspb.StringValue{Value: "again"}); connect.CodeOf(err) != connect.CodeInternal {
		t.Fatalf("Send after panic = %v, want internal", err)
	}
	var got wrapperspb.StringValue
	if err := stream.Receive(&got); connect.CodeOf(err) != connect.CodeInternal {
		t.Fatalf("Receive after panic = %v, want internal", err)
	}
	assertClientPanicCallTerminal(t, stream)
	codec.marshalPanic.Store(false)
	// A fresh call on the same transport still works with the only slot reused.
	next, err := transport.NewClientStream(context.Background(), serverStreamSpec())
	if err != nil {
		t.Fatalf("NewClientStream after panic: %v", err)
	}
	if err := next.Send(&wrapperspb.StringValue{Value: "ok"}); err != nil {
		t.Fatalf("Send on the next call: %v", err)
	}
	if err := next.Receive(&got); err != nil {
		t.Fatalf("Receive on the next call: %v", err)
	}
	if got.Value != "pong:ok" {
		t.Errorf("next response = %q, want pong:ok", got.Value)
	}
	if err := next.Close(); err != nil {
		t.Errorf("Close on the next call: %v", err)
	}
}

func TestClientStreamReceiveCodecPanicReleasesTheStream(t *testing.T) {
	t.Parallel()
	sentinel := &struct{ name string }{name: "unmarshal panic"}
	codec := &clientPanicCodec{Codec: connectproto.NewBinaryCodec(), panicValue: sentinel}
	codec.unmarshalPanic.Store(true)
	recorder := &clientPanicMetrics{}
	transport := startClientPanicTest(
		t,
		newClientPanicHoldServer(serverStreamSpec()),
		nil,
		[]Option{
			WithMaxConcurrentCalls(1),
			WithCodecs(codec),
			WithMetrics(recorder.metrics()),
		},
	)
	stream, err := transport.NewClientStream(context.Background(), serverStreamSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	if err := stream.Send(&wrapperspb.StringValue{Value: "boom"}); err != nil {
		t.Fatalf("Send: %v", err)
	}

	var got wrapperspb.StringValue
	capturePanic(t, sentinel, func() {
		_ = stream.Receive(&got)
	})
	assertClientPanicCleanup(t, transport, recorder)
	if err := stream.Send(&wrapperspb.StringValue{Value: "again"}); connect.CodeOf(err) != connect.CodeInternal {
		t.Fatalf("Send after panic = %v, want internal", err)
	}
	assertClientPanicCallTerminal(t, stream)
	codec.unmarshalPanic.Store(false)
	next, err := transport.NewClientStream(context.Background(), serverStreamSpec())
	if err != nil {
		t.Fatalf("NewClientStream after panic: %v", err)
	}
	if err := next.Send(&wrapperspb.StringValue{Value: "ok"}); err != nil {
		t.Fatalf("Send on the next call: %v", err)
	}
	if err := next.Receive(&got); err != nil {
		t.Fatalf("Receive on the next call: %v", err)
	}
	if got.Value != "pong:ok" {
		t.Errorf("next response = %q, want pong:ok", got.Value)
	}
	if err := next.Close(); err != nil {
		t.Errorf("Close on the next call: %v", err)
	}
}

func TestClientStreamingReceiveCodecPanicKeepsStickyError(t *testing.T) {
	t.Parallel()
	sentinel := &struct{ name string }{name: "client-streaming unmarshal panic"}
	codec := &clientPanicCodec{Codec: connectproto.NewBinaryCodec(), panicValue: sentinel}
	codec.unmarshalPanic.Store(true)
	recorder := &clientPanicMetrics{}
	transport := startClientPanicTest(
		t,
		newClientPanicHoldServer(clientStreamSpec()),
		nil,
		[]Option{
			WithMaxConcurrentCalls(1),
			WithCodecs(codec),
			WithMetrics(recorder.metrics()),
		},
	)
	stream, err := transport.NewClientStream(context.Background(), clientStreamSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	if err := stream.Send(&wrapperspb.StringValue{Value: "boom"}); err != nil {
		t.Fatalf("Send: %v", err)
	}

	var got wrapperspb.StringValue
	capturePanic(t, sentinel, func() {
		_ = stream.Receive(&got)
	})
	assertClientPanicCleanup(t, transport, recorder)
	// Keep the codec armed: the sticky error must come from singleErr, not from
	// decoding another message and panicking again.
	first := stream.Receive(&got)
	if connect.CodeOf(first) != connect.CodeInternal {
		t.Fatalf("Receive after panic = %v, want internal", first)
	}
	var connectErr *connect.Error
	if !errors.As(first, &connectErr) || connectErr.Message() != "panic in client codec" {
		t.Errorf("Receive after panic = %v, want the fixed client panic message", first)
	}
	second := stream.Receive(&got)
	if !errors.Is(second, first) {
		t.Fatalf("second Receive after panic = %v, want the sticky %v", second, first)
	}
	if err := stream.Send(&wrapperspb.StringValue{Value: "again"}); connect.CodeOf(err) != connect.CodeInternal {
		t.Fatalf("Send after panic = %v, want internal", err)
	}
	assertClientPanicCallTerminal(t, stream)
}

func TestClientStreamReceiveCompressorPanicReleasesTheStream(t *testing.T) {
	t.Parallel()
	sentinel := &struct{ name string }{name: "decompress panic"}
	compressor := &clientPanicDecompressor{
		Compressor: connectgzip.New(),
		panicValue: sentinel,
	}
	compressor.decompressPanic.Store(true)
	recorder := &clientPanicMetrics{}
	transport := startClientPanicTest(
		t,
		newClientPanicHoldServer(serverStreamSpec()),
		[]Option{WithCompressMinBytes(1)},
		[]Option{
			WithMaxConcurrentCalls(1),
			WithCompressors(compressor),
			WithSendCompression("gzip"),
			WithCompressMinBytes(1),
			WithMetrics(recorder.metrics()),
		},
	)
	stream, err := transport.NewClientStream(context.Background(), serverStreamSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	if err := stream.Send(&wrapperspb.StringValue{Value: "boom"}); err != nil {
		t.Fatalf("Send: %v", err)
	}

	var got wrapperspb.StringValue
	capturePanic(t, sentinel, func() {
		_ = stream.Receive(&got)
	})
	assertClientPanicCleanup(t, transport, recorder)
	if err := stream.Receive(&got); connect.CodeOf(err) != connect.CodeInternal {
		t.Fatalf("Receive after panic = %v, want internal", err)
	}
	assertClientPanicCallTerminal(t, stream)
}

func TestUnarySendCodecPanicReleasesTheCall(t *testing.T) {
	t.Parallel()
	sentinel := &struct{ name string }{name: "unary marshal panic"}
	codec := &clientPanicCodec{Codec: connectproto.NewBinaryCodec(), panicValue: sentinel}
	codec.marshalPanic.Store(true)
	recorder := &clientPanicMetrics{}
	transport := startClientPanicTest(
		t,
		newClientPanicEchoServer(testSpec()),
		nil,
		[]Option{
			WithMaxConcurrentCalls(1),
			WithCodecs(codec),
			WithMetrics(recorder.metrics()),
		},
	)
	call, err := transport.NewClientStream(context.Background(), testSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}

	capturePanic(t, sentinel, func() {
		_ = call.Send(&wrapperspb.StringValue{Value: "boom"})
	})
	assertClientPanicCleanup(t, transport, recorder)
	var got wrapperspb.StringValue
	if err := call.Receive(&got); connect.CodeOf(err) != connect.CodeInternal {
		t.Fatalf("Receive after panic = %v, want internal", err)
	}
	assertClientPanicCallTerminal(t, call)
	codec.marshalPanic.Store(false)
	next, err := transport.NewClientStream(context.Background(), testSpec())
	if err != nil {
		t.Fatalf("NewClientStream after panic: %v", err)
	}
	if err := next.Send(&wrapperspb.StringValue{Value: "ok"}); err != nil {
		t.Fatalf("Send on the next call: %v", err)
	}
	if err := next.Receive(&got); err != nil {
		t.Fatalf("Receive on the next call: %v", err)
	}
	if got.Value != "pong:ok" {
		t.Errorf("next response = %q, want pong:ok", got.Value)
	}
	assertClientPanicCallTerminal(t, next)
}

func TestUnaryReceiveCodecPanicReleasesTheCall(t *testing.T) {
	t.Parallel()
	sentinel := &struct{ name string }{name: "unary unmarshal panic"}
	codec := &clientPanicCodec{Codec: connectproto.NewBinaryCodec(), panicValue: sentinel}
	codec.unmarshalPanic.Store(true)
	recorder := &clientPanicMetrics{}
	transport := startClientPanicTest(
		t,
		newClientPanicEchoServer(testSpec()),
		nil,
		[]Option{
			WithMaxConcurrentCalls(1),
			WithCodecs(codec),
			WithMetrics(recorder.metrics()),
		},
	)
	call, err := transport.NewClientStream(context.Background(), testSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	if err := call.Send(&wrapperspb.StringValue{Value: "boom"}); err != nil {
		t.Fatalf("Send: %v", err)
	}

	var got wrapperspb.StringValue
	capturePanic(t, sentinel, func() {
		_ = call.Receive(&got)
	})
	assertClientPanicCleanup(t, transport, recorder)
	assertClientPanicCallTerminal(t, call)
	codec.unmarshalPanic.Store(false)
	next, err := transport.NewClientStream(context.Background(), testSpec())
	if err != nil {
		t.Fatalf("NewClientStream after panic: %v", err)
	}
	if err := next.Send(&wrapperspb.StringValue{Value: "ok"}); err != nil {
		t.Fatalf("Send on the next call: %v", err)
	}
	if err := next.Receive(&got); err != nil {
		t.Fatalf("Receive on the next call: %v", err)
	}
	if got.Value != "pong:ok" {
		t.Errorf("next response = %q, want pong:ok", got.Value)
	}
	assertClientPanicCallTerminal(t, next)
}
