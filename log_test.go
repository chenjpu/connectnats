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
	"connectrpc.com/connectnats/internal/natstest"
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

// TestLoggerRecordsRejectedOpen checks that an open frame failing validation
// produces one warn record with the stream, procedure, subject, and code the
// task requires, and that the client still receives the end frame.
func TestLoggerRecordsRejectedOpen(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := legacyMount(conn, server, WithLogger(logger))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testPingProcedure, "unary")
	headers := call.openHeaders(true)
	// Version 2 ignores a client-supplied request subject, so trigger the
	// protocol error with a missing required header instead.
	delete(headers, headerCodec)
	call.openOn(
		call.subject,
		call.respInbox,
		headers,
		marshalString(t, &wrapperspb.StringValue{Value: "hi"}),
	)
	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeInvalidArgument)

	requireLogged(t, logs.String(),
		"level=WARN",
		`msg="`+msgProtocolError+`"`,
		"stream=raw",
		"procedure="+testPingProcedure,
		"subject="+testOpenSubject,
		"code=invalid_argument",
	)
}

// TestLoggerRecordsDroppedEnd checks the silent-reply path: an invalid reply
// inbox has no safe subject to answer on, so no end frame is sent, but the
// drop is logged instead of vanishing.
func TestLoggerRecordsDroppedEnd(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := legacyMount(conn, server, WithLogger(logger))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testPingProcedure, "unary")
	call.openOn(
		call.subject,
		"$SYS.>",
		call.openHeaders(true),
		marshalString(t, &wrapperspb.StringValue{Value: "hi"}),
	)
	call.expectSilence()
	eventually(t, 5*time.Second, "the dropped end frame to be logged", func() bool {
		return strings.Contains(logs.String(), msgDroppedEnd)
	})
	requireLogged(t, logs.String(), `msg="`+msgDroppedEnd+`"`, "subject=$SYS.>")
}

// TestLoggerRecordsHandlerPanic checks that a handler panic is logged with the
// three identity fields and the stack, while the client still gets a scrubbed
// Internal end frame.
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
	service, err := legacyMount(conn, server, WithLogger(logger))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testPingProcedure, "unary")
	call.open(&wrapperspb.StringValue{Value: "hi"}, nil)
	call.expect(frameReady)
	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeInternal)

	requireLogged(t, logs.String(),
		"level=ERROR",
		`msg="`+msgHandlerPanic+`"`,
		"stream=raw",
		"procedure="+testPingProcedure,
		"subject="+testOpenSubject,
		"panic=boom",
		"stack=",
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
	transport, err := legacyNewTransport(conn, WithLogger(logger))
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
