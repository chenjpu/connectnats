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
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// syncBuffer collects log output, which the transport writes from NATS and
// handler goroutines, so the test can read it while the service still runs.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// requireLogged fails unless every fragment appears in the log output.
func requireLogged(t *testing.T, logs string, fragments ...string) {
	t.Helper()
	for _, fragment := range fragments {
		if !strings.Contains(logs, fragment) {
			t.Errorf("log output does not contain %q:\n%s", fragment, logs)
		}
	}
}

// TestLoggerRecordsRejectedRequest checks that a single-message request failing
// validation produces one warn record with the stream, procedure, subject, and
// code the task requires, and that the client still receives a status.
func TestLoggerRecordsRejectedRequest(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := Mount(conn, server, WithLogger(logger))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawUnaryCall(t, conn, testPingProcedure)
	// Trigger the protocol error with a missing required header.
	call.sendString("hi", func(h nats.Header) { delete(h, headerCodec) })
	natstest.RequireCode(t, call.expectError(), connect.CodeInvalidArgument)

	requireLogged(t, logs.String(),
		"level=WARN",
		`msg="`+msgProtocolError+`"`,
		"stream="+call.streamID,
		"procedure="+testPingProcedure,
		"subject="+testOpenSubject,
		"code=invalid_argument",
	)
}

// TestLoggerRecordsDroppedStatus checks the silent-reply path: an invalid reply
// inbox has no safe subject to answer on, so no status is sent, but the drop is
// logged instead of vanishing.
func TestLoggerRecordsDroppedStatus(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := Mount(conn, server, WithLogger(logger))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.publish(
		call.subject,
		"$SYS.>",
		call.headers(),
		marshalString(t, &wrapperspb.StringValue{Value: "hi"}),
	)
	call.expectSilence()
	eventually(t, 5*time.Second, "the dropped status to be logged", func() bool {
		return strings.Contains(logs.String(), msgDroppedStatus)
	})
	requireLogged(t, logs.String(), `msg="`+msgDroppedStatus+`"`, "subject=$SYS.>")
}

// TestLoggerRecordsHandlerPanic checks that a handler panic is logged with the
// three identity fields and the stack, while the client still gets a scrubbed
// Internal status.
func TestLoggerRecordsHandlerPanic(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			panic("boom")
		},
	})
	service, err := Mount(conn, server, WithLogger(logger))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.sendString("hi", nil)
	natstest.RequireCode(t, call.expectError(), connect.CodeInternal)

	requireLogged(t, logs.String(),
		"level=ERROR",
		`msg="`+msgHandlerPanic+`"`,
		"stream="+call.streamID,
		"procedure="+testPingProcedure,
		"subject="+testOpenSubject,
		"panic=boom",
		"stack=",
	)
}

// TestPanicLogIsBounded pins the size bound on a panic record: a handler that
// panics with a request-derived string, or after deep recursion, must not turn
// one call into a multi-megabyte log line.
func TestPanicLogIsBounded(t *testing.T) {
	t.Parallel()
	logs := &syncBuffer{}
	opts := &options{logger: slog.New(slog.NewTextHandler(logs, nil))}
	opts.logPanic(
		"stream",
		testPingProcedure,
		"subject",
		strings.Repeat("x", 4<<20),
		[]byte(strings.Repeat("y", 256<<10)),
	)
	const wantAtMost = 32 << 10
	if got := len(logs.String()); got > wantAtMost {
		t.Fatalf("panic record is %d bytes, want at most %d", got, wantAtMost)
	}
	requireLogged(t, logs.String(),
		`msg="`+msgHandlerPanic+`"`,
		"panic="+strings.Repeat("x", 64),
		logTruncationMark,
	)
}

// TestLoggerRecordsClientProtocolError checks the client half: a frame that is
// not Connect framing at all aborts the call with Internal and is logged with
// the stream, procedure, and subject the client knows.
func TestLoggerRecordsClientProtocolError(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	transport, err := NewTransport(conn, WithLogger(logger))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	// Keep the open subject subscribed so NATS does not answer the client with
	// a no-responders status before the garbage frame is processed.
	sub, err := conn.SubscribeSync(testOpenSubject)
	if err != nil {
		t.Fatalf("subscribe open subject: %v", err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })

	stream, err := connect.NewClient(transport).CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	state, ok := stream.(*clientStream)
	if !ok {
		t.Fatalf("stream type = %T, want *clientStream", stream)
	}
	if err := conn.PublishMsg(&nats.Msg{
		Subject: state.respInbox,
		Data:    []byte("not a frame"),
	}); err != nil {
		t.Fatalf("publish garbage: %v", err)
	}
	var msg wrapperspb.StringValue
	err = stream.Receive(&msg)
	natstest.RequireCode(t, err, connect.CodeInternal)
	eventually(t, 5*time.Second, "the client protocol error to be logged", func() bool {
		return strings.Contains(logs.String(), msgProtocolError)
	})
	requireLogged(t, logs.String(),
		"level=WARN",
		"stream="+state.streamID,
		"procedure="+testBidiProcedure,
		"subject="+state.subject,
		"code=internal",
	)
}

// TestUnaryRejectsWildcardReplyInbox is E-3: the success path now runs the same
// inbox validation as the reject path. A wildcard reply is dropped with a
// protocol log instead of reaching the handler and failing silently at publish.
func TestUnaryRejectsWildcardReplyInbox(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := Mount(conn, server, WithLogger(logger))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.publish(
		call.subject,
		defaultInboxPrefix+".a.*.resp",
		call.headers(),
		marshalString(t, &wrapperspb.StringValue{Value: "hi"}),
	)
	call.expectSilence()
	eventually(t, 5*time.Second, "the wildcard reply to be logged", func() bool {
		return strings.Contains(logs.String(), msgProtocolError)
	})
	requireLogged(t, logs.String(),
		`msg="`+msgProtocolError+`"`,
		"subject="+testOpenSubject,
		"code=internal",
	)
}

// TestCallbackPanicIsContained is E-4 on the server: a StreamStarted panic used
// to escape the NATS callback goroutine and kill the process. It is now logged,
// counted, and the call still completes.
func TestCallbackPanicIsContained(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := Mount(conn, server,
		WithLogger(logger),
		WithMetrics(Metrics{
			StreamStarted: func(StreamMetrics) { panic("metrics callback panicked") },
		}),
	)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawUnaryCall(t, conn, testPingProcedure)
	call.sendString("hi", nil)
	response := call.expectSuccess()
	if got := string(response.data); !strings.Contains(got, "pong:hi") {
		t.Fatalf("response = %q, want pong:hi", got)
	}
	eventually(t, 5*time.Second, "the callback panic to be logged", func() bool {
		return strings.Contains(logs.String(), msgCallbackPanic)
	})
	requireLogged(t, logs.String(),
		`msg="`+msgCallbackPanic+`"`,
		"callback=metrics.StreamStarted",
		"panic=\"metrics callback panicked\"",
		"stack=",
	)
	if got := service.opts.callbackPanics.Load(); got != 1 {
		t.Fatalf("callbackPanics = %d, want 1", got)
	}
}

// TestCallbackPanicInStreamEndedIsContained is E-4 on a library goroutine: the
// client's StreamEnded runs from cleanup, so without recovery it would take the
// process down (or skip the rest of cleanup) instead of finishing the call.
func TestCallbackPanicInStreamEndedIsContained(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn, WithMetrics(Metrics{
		StreamEnded: func(StreamMetrics, *connect.Error) { panic("ended callback panicked") },
	}))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() {
		closed := make(chan struct{})
		go func() { _ = transport.Close(); close(closed) }()
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Error("Close did not return after a contained callback panic")
		}
	})

	var response wrapperspb.StringValue
	if err := connect.NewClient(transport).CallUnary(
		context.Background(),
		testSpec(),
		&wrapperspb.StringValue{Value: "hi"},
		&response,
	); err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	if response.Value != "pong:hi" {
		t.Fatalf("response = %q, want pong:hi", response.Value)
	}
	eventually(t, 5*time.Second, "the StreamEnded panic to be counted", func() bool {
		return transport.opts.callbackPanics.Load() == 1
	})
}

// TestProtocolErrorLogIsBounded stops a rejected frame from turning into an
// arbitrarily large log line: the procedure in an open frame can be as large as
// max_payload, and the error message quotes it a second time.
func TestProtocolErrorLogIsBounded(t *testing.T) {
	t.Parallel()
	logs := &syncBuffer{}
	opts := &options{logger: slog.New(slog.NewTextHandler(logs, nil))}
	procedure := strings.Repeat("P", 1<<20)
	opts.logProtocolError(
		strings.Repeat("s", 4096),
		procedure,
		strings.Repeat("u", 4096),
		errorf(connect.CodeInternal, "bad open frame: %q", procedure),
	)

	out := logs.String()
	if len(out) > 4096 {
		t.Fatalf("protocol error record = %d bytes, want at most 4096", len(out))
	}
	requireLogged(t, out,
		"level=WARN",
		`msg="`+msgProtocolError+`"`,
		"code=internal",
		strings.Repeat("P", 32),
		logTruncationMark,
	)
	if strings.Contains(out, strings.Repeat("P", 1<<10)) {
		t.Fatal("the untruncated procedure reached the log")
	}
}

// TestTruncateLogValueBudget pins the helper's own contract: a truncated field
// never exceeds its limit, including a limit too small to hold the mark, and the
// byte-slice form behaves like the string form without a full copy.
// TestLogHelpersIgnoreNilOptionsAndLogger pins the guard in both helpers: a
// nil options value or an options without a logger is a silent no-op, never a
// nil dereference on a cleanup path.
func TestLogHelpersIgnoreNilOptionsAndLogger(t *testing.T) {
	t.Parallel()
	var nilOptions *options
	nilOptions.logWarn("ignored")
	nilOptions.logError("ignored")
	withoutLogger := &options{}
	withoutLogger.logWarn("ignored")
	withoutLogger.logError("ignored")
}

func TestTruncateLogValueBudget(t *testing.T) {
	t.Parallel()
	for _, limit := range []int{0, 1, 2, 3, 4, 8} {
		got := truncateLogValue("abcdefgh", limit)
		if len(got) > limit {
			t.Errorf("truncateLogValue(limit=%d) = %q (%d bytes), want at most %d", limit, got, len(got), limit)
		}
	}
	if got := truncateLogValue("abcdefgh", 5); got != "ab"+logTruncationMark {
		t.Errorf("truncateLogValue(limit=5) = %q, want %q", got, "ab"+logTruncationMark)
	}
	stack := []byte("abcdefgh")
	if got := truncateLogValue(stack, 5); got != "ab"+logTruncationMark {
		t.Errorf("truncateLogValue([]byte, limit=5) = %q, want %q", got, "ab"+logTruncationMark)
	}
}
