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
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// panickingLogHandler is an slog.Handler whose Handle always panics. The
// library invokes the logger from NATS callbacks, stream goroutines, and
// cleanup paths, so an uncontained panic would escape directly into one of
// those paths.
type panickingLogHandler struct {
	calls atomic.Int64
}

func (h *panickingLogHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *panickingLogHandler) Handle(context.Context, slog.Record) error {
	h.calls.Add(1)
	panic("logger handler panicked")
}

func (h *panickingLogHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *panickingLogHandler) WithGroup(string) slog.Handler { return h }

func serverPanicSpec(streamType connect.StreamType) connect.Spec {
	switch streamType {
	case connect.StreamTypeUnary:
		return testSpec()
	case connect.StreamTypeClient:
		return clientStreamSpec()
	case connect.StreamTypeServer:
		return serverStreamSpec()
	default:
		return bidiSpec()
	}
}

func newServerPanicRPC(streamType connect.StreamType) *connect.Server {
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverPanicSpec(streamType),
		Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			panic("boom")
		},
	})
	return server
}

// callServerPanic issues one call whose handler panics and returns the error
// the caller observes.
func callServerPanic(ctx context.Context, client *connect.Client, streamType connect.StreamType) error {
	spec := serverPanicSpec(streamType)
	switch streamType {
	case connect.StreamTypeUnary:
		var res wrapperspb.StringValue
		return client.CallUnary(ctx, spec, &wrapperspb.StringValue{Value: "hi"}, &res)
	case connect.StreamTypeServer:
		stream, err := client.CallServerStream(ctx, spec, &wrapperspb.StringValue{Value: "hi"})
		if err != nil {
			return err
		}
		defer func() { _ = stream.Close() }()
		var res wrapperspb.StringValue
		return stream.Receive(&res)
	default:
		stream, err := client.CallClientStream(ctx, spec)
		if err != nil {
			return err
		}
		defer func() { _ = stream.Close() }()
		if err := stream.Send(&wrapperspb.StringValue{Value: "hi"}); err != nil {
			return err
		}
		var res wrapperspb.StringValue
		return stream.Receive(&res)
	}
}

// serverKeepaliveDrained reports whether the service's keepalive loop has
// stopped and holds no active entry.
func serverKeepaliveDrained(service *Service) bool {
	loop := service.keepalive
	if loop == nil {
		return true
	}
	loop.mu.Lock()
	defer loop.mu.Unlock()
	if loop.running {
		return false
	}
	for _, entry := range loop.entries {
		if entry.active {
			return false
		}
	}
	return true
}

// runServerPanicCase runs one server handler panic and checks that the caller
// still receives the fixed Internal error and that the service released every
// per-call resource. A non-nil logs asserts the normal panic record was written;
// a non-nil panicHandler asserts the panicking logger Handler was invoked.
func runServerPanicCase(
	t *testing.T,
	streamType connect.StreamType,
	logger *slog.Logger,
	logs *syncBuffer,
	panicHandler *panickingLogHandler,
) {
	t.Helper()
	serverConn, srv := natstest.RunServer(t)
	options := []Option{
		WithMaxConcurrentCalls(1),
		// Suppress the startup unbounded-call warning so the only log record
		// this test intentionally triggers is the handler panic.
		WithMaxCallDuration(time.Minute),
	}
	if logger != nil {
		options = append(options, WithLogger(logger))
	}
	service, err := Mount(serverConn, newServerPanicRPC(streamType), options...)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := service.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	baselineSubs := service.SubscriptionCount()

	clientConn, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	t.Cleanup(clientConn.Close)
	transport, err := NewTransport(clientConn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	client := connect.NewClient(transport)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	callErr := callServerPanic(ctx, client, streamType)
	connectErr, ok := errors.AsType[*connect.Error](callErr)
	if !ok {
		t.Fatalf("call error = %v (%T), want *connect.Error", callErr, callErr)
	}
	if got := connectErr.Code(); got != connect.CodeInternal {
		t.Fatalf("call error code = %v, want internal", got)
	}
	if got := connectErr.Message(); got != "panic in server" {
		t.Fatalf("call error message = %q, want panic in server", got)
	}
	if panicHandler != nil && panicHandler.calls.Load() == 0 {
		t.Fatal("panicking logger handler was never invoked")
	}
	if logs != nil {
		requireLogged(t, logs.String(),
			"level=ERROR",
			`msg="`+msgHandlerPanic+`"`,
			"procedure="+serverPanicSpec(streamType).Procedure,
			"panic=boom",
		)
	}

	eventually(t, 5*time.Second, "the server registries, keepalive loop, and concurrency slot to drain", func() bool {
		service.mu.Lock()
		live := len(service.streams) + service.unaryLive
		service.mu.Unlock()
		return live == 0 &&
			service.cancelRouteCount() == 0 &&
			syncMapLen(&service.poolRoutes) == 0 &&
			serverKeepaliveDrained(service) &&
			len(service.sem) == 0
	})
	if !service.acquire() {
		t.Fatal("concurrency slot was not released after the handler panic")
	}
	service.release()
	if got := service.SubscriptionCount(); got != baselineSubs {
		t.Errorf("subscriptions after the call = %d, want baseline %d", got, baselineSubs)
	}

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutdownCancel()
	if err := service.Shutdown(shutdownCtx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if got := service.SubscriptionCount(); got != 0 {
		t.Errorf("subscriptions after Shutdown = %d, want 0", got)
	}
}

// TestServerHandlerPanicCleansUpAllStreamTypes extends the unary panic check to
// every stream type and asserts that the stream's route, keepalive entry,
// call context, and concurrency slot are all released.
func TestServerHandlerPanicCleansUpAllStreamTypes(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		name       string
		streamType connect.StreamType
	}{
		{name: "unary", streamType: connect.StreamTypeUnary},
		{name: "client_stream", streamType: connect.StreamTypeClient},
		{name: "server_stream", streamType: connect.StreamTypeServer},
		{name: "bidi", streamType: connect.StreamTypeBidi},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			logs := &syncBuffer{}
			logger := slog.New(slog.NewTextHandler(logs, nil))
			runServerPanicCase(t, testCase.streamType, logger, logs, nil)
		})
	}
}

// TestLoggerHandlerPanicDoesNotSkipServerCleanup makes the logger itself panic
// on the handler-panic recovery path. The panic must be contained at the
// logging boundary so the call still ends with the fixed Internal error and
// run's unconditional cleanup releases the stream instead of leaking it.
func TestLoggerHandlerPanicDoesNotSkipServerCleanup(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		name       string
		streamType connect.StreamType
	}{
		{name: "unary", streamType: connect.StreamTypeUnary},
		{name: "client_stream", streamType: connect.StreamTypeClient},
		{name: "server_stream", streamType: connect.StreamTypeServer},
		{name: "bidi", streamType: connect.StreamTypeBidi},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			handler := &panickingLogHandler{}
			runServerPanicCase(t, testCase.streamType, slog.New(handler), nil, handler)
		})
	}
}

// TestLogHelpersContainHandlerPanic pins both logging levels at the boundary: a
// panicking slog.Handler is dropped instead of escaping into a NATS callback or
// cleanup path.
func TestLogHelpersContainHandlerPanic(t *testing.T) {
	t.Parallel()
	handler := &panickingLogHandler{}
	opts := &options{logger: slog.New(handler)}
	opts.logProtocolError("stream", testPingProcedure, testOpenSubject,
		errorf(connect.CodeInvalidArgument, "bad open frame"))
	opts.logPanic("stream", testPingProcedure, testOpenSubject, "boom", []byte("stack"))
	if got := handler.calls.Load(); got != 2 {
		t.Fatalf("logger handler calls = %d, want 2", got)
	}
}
