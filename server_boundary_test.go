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
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestLateFrameAfterEndIsDropped is E-6: once the end frame is published or
// termination is claimed, a queued frame must not touch the receive window or
// the pending counts of a call nothing will read again.
func TestLateFrameAfterEndIsDropped(t *testing.T) {
	t.Parallel()
	stream := &serverStream{opts: &options{}, endSent: true}
	before := stream.recv.dequeued
	header := map[string][]string{
		headerFrame: {frameMsg.String()},
		headerSeq:   {"1"},
	}
	msg := &nats.Msg{Header: nats.Header(header), Data: []byte("late")}
	if stream.handleInbound(msg) {
		t.Fatal("a late frame kept the reader alive")
	}
	if got := stream.lateFrames.Load(); got != 1 {
		t.Fatalf("lateFrames = %d, want 1", got)
	}
	if stream.recv.dequeued != before {
		t.Fatalf("a late frame moved the receive window: %d -> %d", before, stream.recv.dequeued)
	}
	if stream.recv.queuedLocked() != 0 || stream.recv.bytes != 0 {
		t.Fatalf("a late frame was buffered: %d messages, %d bytes", stream.recv.queuedLocked(), stream.recv.bytes)
	}
}

// TestFinalizeClaimsTerminalState is the late-termination half of the same
// boundary: once finalize has decided the stream is over, even a failed end
// publish (endSent false, terminating nil) must keep every later termination
// and inbound path out. Otherwise a late abort, timeout, or keepalive could
// publish another end and add to publishFailures after StreamEnded already
// reported the count.
func TestFinalizeClaimsTerminalState(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	stream := &serverStream{
		conn:           conn,
		opts:           &options{},
		service:        &Service{},
		info:           &connect.CallInfo{},
		streamID:       "finalize-claims-terminal",
		spec:           connect.Spec{Procedure: testPingProcedure},
		respInbox:      "",
		headersFlushed: true,
		queue:          newFrameQueue(1),
		ctx:            context.Background(),
		cancel:         func() {},
	}
	stream.cond = sync.NewCond(&stream.mu)
	stream.finalize(nil)
	if got := stream.publishFailures.Load(); got != 1 {
		t.Fatalf("publishFailures after finalize = %d, want 1", got)
	}
	if got := stream.metricsEndInfo().PublishFailures; got != 1 {
		t.Fatalf("metricsEndInfo PublishFailures = %d, want 1", got)
	}

	stream.timeout()
	stream.abortWith(errorf(connect.CodeUnavailable, "server is shutting down"))
	stream.keepaliveIdleExpired()
	stream.keepaliveExpired()
	stream.terminate(errorf(connect.CodeInternal, "late protocol error"))
	stream.peerCanceled()

	if got := stream.publishFailures.Load(); got != 1 {
		t.Fatalf("late termination changed publishFailures to %d, want 1", got)
	}
	if got := stream.metricsEndInfo().PublishFailures; got != 1 {
		t.Fatalf("late termination changed StreamEnded PublishFailures to %d, want 1", got)
	}
	if got := stream.protocolErrors; got != 0 {
		t.Fatalf("late protocol failure counted as a protocol error: %d", got)
	}
	if stream.endSent || stream.terminating != nil || !stream.finished {
		t.Fatalf("late termination changed terminal state: endSent=%v terminating=%v finished=%v",
			stream.endSent, stream.terminating, stream.finished)
	}

	header := map[string][]string{
		headerFrame: {frameMsg.String()},
		headerSeq:   {"1"},
	}
	before := stream.lateFrames.Load()
	if stream.handleInbound(&nats.Msg{Header: nats.Header(header), Data: []byte("late")}) {
		t.Fatal("a frame after finalize kept the reader alive")
	}
	if got := stream.lateFrames.Load(); got != before+1 {
		t.Fatalf("lateFrames = %d, want %d", got, before+1)
	}
}

// TestEndPublishFailureIsLoggedAndCounted is E-6's second half: a terminal frame
// that cannot be published is no longer silent. The call still ends; the
// warning and the counter explain why the peer saw no end frame.
func TestEndPublishFailureIsLoggedAndCounted(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	logs := &syncBuffer{}
	stream := &serverStream{
		conn:     conn,
		opts:     &options{logger: slog.New(slog.NewTextHandler(logs, nil))},
		service:  &Service{},
		info:     &connect.CallInfo{},
		streamID: "late-end",
		spec:     connect.Spec{Procedure: testPingProcedure},
		// An empty publish subject is rejected by nats.go before it reaches the
		// server, which makes the failure deterministic in this unit test.
		respInbox:      "",
		headersFlushed: true,
		ctx:            context.Background(),
		cancel:         func() {},
	}
	stream.finalize(nil)

	if got := stream.publishFailures.Load(); got != 1 {
		t.Fatalf("publishFailures = %d, want 1", got)
	}
	requireLogged(t, logs.String(),
		"level=WARN",
		`msg="`+msgPublishFailure+`"`,
		"stream=late-end",
		"procedure="+testPingProcedure,
		"frame=end",
		"error=",
	)
	if strings.Contains(logs.String(), "frame=headers") {
		t.Fatalf("headers were flushed, so no headers failure should be logged:\n%s", logs.String())
	}
}

// TestEndPublishRetriesWithoutTrailerOnMaxPayload shrinks the server's maximum
// payload so the trailer-bearing end frame is rejected on payload plus header
// size. The retry must still deliver the original code in a code-only payload.
func TestEndPublishRetriesWithoutTrailerOnMaxPayload(t *testing.T) {
	t.Parallel()
	const maxPayload = 512
	conn, _ := natstest.RunServerWithOptions(t, func(options *server.Options) {
		options.MaxPayload = maxPayload
	})
	const inbox = "test.end.retry"
	sub, err := conn.SubscribeSync(inbox)
	if err != nil {
		t.Fatalf("SubscribeSync: %v", err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })

	final := connect.NewError(connect.CodeNotFound, "boom")
	// Size the trailer so the payload alone fits under the limit while payload
	// plus the serialized frame header does not.
	empty := &connect.Header{}
	empty.Set("X-Fat", "")
	emptyPayload, err := encodeEndStream(final, empty, 0)
	if err != nil {
		t.Fatalf("encode empty trailer: %v", err)
	}
	trailer := &connect.Header{}
	trailer.Set("X-Fat", strings.Repeat("t", maxPayload-8-len(emptyPayload)))

	stream := &serverStream{
		conn:      conn,
		opts:      &options{},
		service:   &Service{},
		info:      &connect.CallInfo{},
		streamID:  "end-retry",
		spec:      connect.Spec{Procedure: testPingProcedure},
		respInbox: inbox,
		ctx:       context.Background(),
		cancel:    func() {},
	}
	if err := stream.publishEndLocked(final, trailer); err != nil {
		t.Fatalf("publishEndLocked: %v", err)
	}

	msg, err := sub.NextMsg(2 * time.Second)
	if err != nil {
		t.Fatalf("no end frame after the retry: %v", err)
	}
	decoded, gotTrailer, err := decodeEndStream(msg.Data)
	if err != nil {
		t.Fatalf("decode end frame: %v", err)
	}
	if decoded == nil || decoded.Code() != connect.CodeNotFound {
		t.Fatalf("decoded = %v, want NotFound", decoded)
	}
	if gotTrailer.Len() != 0 {
		t.Fatalf("oversized trailer survived: %v", gotTrailer.All())
	}
}

// TestRejectDegradesToCodeOnlyOnMaxPayload covers the pre-stream rejection
// path: the message names the procedure and the subject, so payload plus header
// can exceed max_payload even though the payload alone fits. The retry must
// still deliver the code, which is what the caller branches on.
func TestRejectDegradesToCodeOnlyOnMaxPayload(t *testing.T) {
	t.Parallel()
	const maxPayload = 512
	conn, _ := natstest.RunServerWithOptions(t, func(options *server.Options) {
		options.MaxPayload = maxPayload
	})
	const inbox = defaultInboxPrefix + ".pool.stream.resp"
	sub, err := conn.SubscribeSync(inbox)
	if err != nil {
		t.Fatalf("SubscribeSync: %v", err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	logs := &syncBuffer{}
	service := &Service{
		conn: conn,
		opts: &options{
			inboxPrefix: defaultInboxPrefix,
			logger:      slog.New(slog.NewTextHandler(logs, nil)),
		},
	}
	// Size the message so the payload fills the limit exactly; the serialized
	// frame header is what pushes the publish over.
	empty, err := encodeEndStream(errorf(connect.CodeResourceExhausted, ""), nil, 0)
	if err != nil {
		t.Fatalf("encodeEndStream: %v", err)
	}
	one, err := encodeEndStream(errorf(connect.CodeResourceExhausted, "x"), nil, 0)
	if err != nil {
		t.Fatalf("encodeEndStream: %v", err)
	}
	messageField := len(one) - len(empty) - 1
	message := strings.Repeat("m", maxPayload-len(empty)-messageField)
	final := errorf(connect.CodeResourceExhausted, "%s", message)
	payload, err := encodeEndStream(final, nil, maxPayload)
	if err != nil {
		t.Fatalf("encodeEndStream: %v", err)
	}
	if len(payload) != maxPayload {
		t.Fatalf("payload = %d bytes, want %d", len(payload), maxPayload)
	}

	service.reject("reject-retry", testPingProcedure, inbox, final)

	msg, err := sub.NextMsg(2 * time.Second)
	if err != nil {
		t.Fatalf("rejection did not arrive: %v", err)
	}
	decoded, _, err := decodeEndStream(msg.Data)
	if err != nil {
		t.Fatalf("decode rejection: %v", err)
	}
	if decoded == nil || decoded.Code() != connect.CodeResourceExhausted {
		t.Fatalf("decoded = %v, want resource_exhausted", decoded)
	}
	if decoded.Message() != "" {
		t.Fatalf("message = %q, want the code-only retry", decoded.Message())
	}
	if strings.Contains(logs.String(), msgPublishFailure) {
		t.Fatalf("the retry succeeded, so no publish failure may be logged:\n%s", logs.String())
	}
}

// TestRejectPublishFailureIsLogged covers the case the retry cannot save: the
// peer gets no end frame, so the warning is the only record that the call was
// rejected at all.
func TestRejectPublishFailureIsLogged(t *testing.T) {
	t.Parallel()
	// A payload limit this small rejects the code-only retry too.
	conn, _ := natstest.RunServerWithOptions(t, func(options *server.Options) {
		options.MaxPayload = 8
	})
	logs := &syncBuffer{}
	service := &Service{
		conn: conn,
		opts: &options{
			inboxPrefix: defaultInboxPrefix,
			logger:      slog.New(slog.NewTextHandler(logs, nil)),
		},
	}
	service.reject("reject-failed", testPingProcedure,
		defaultInboxPrefix+".pool.stream.resp", errorf(connect.CodeResourceExhausted, "over budget"))

	requireLogged(t, logs.String(),
		"level=WARN",
		`msg="`+msgPublishFailure+`"`,
		"stream=reject-failed",
		"procedure="+testPingProcedure,
		"frame=end",
		"error=",
	)
}

// TestIdleEndPublishFailureIsLoggedAndCounted covers the idle-timeout path: its
// end frame is a terminal control frame too, so a failed publish must be logged
// and counted exactly like the finalize path's (ADR-038 rule 6).
// TestServerStreamReceiveSingleRequestEdges covers the remaining cardinality
// branches of the single-request mode: an already-checked direction reports
// io.EOF, an ended request with zero messages reports Unimplemented, and a
// second read that fails for a reason other than EOF surfaces that error
// instead of being misread as a normal single-message end.
func TestServerStreamReceiveSingleRequestEdges(t *testing.T) {
	t.Parallel()
	newStream := func(t *testing.T, payload []byte) *serverStream {
		t.Helper()
		opts, err := newOptions(nil)
		if err != nil {
			t.Fatalf("newOptions: %v", err)
		}
		conn, _ := natstest.RunServer(t)
		service := &Service{conn: conn, opts: opts}
		req := &openRequest{
			streamID:   "single-request",
			codec:      opts.sendCodec,
			window:     opts.window,
			hasMessage: payload != nil,
			payload:    payload,
		}
		return newServerStream(service, req, serverStreamSpec(), true,
			encodingIdentity, encodingIdentity, testServerStreamProcedure, "resp", "route", "req")
	}

	t.Run("zero messages then checked", func(t *testing.T) {
		stream := newStream(t, nil)
		// The client ended the request without a message.
		stream.rxEOF = true
		var res wrapperspb.StringValue
		if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeUnimplemented {
			t.Fatalf("zero-message Receive = %v, want unimplemented", err)
		}
		if err := stream.Receive(&res); !errors.Is(err, io.EOF) {
			t.Fatalf("repeated Receive = %v, want io.EOF", err)
		}
	})

	t.Run("second read error", func(t *testing.T) {
		payload, err := proto.Marshal(&wrapperspb.StringValue{Value: "hi"})
		if err != nil {
			t.Fatalf("proto.Marshal: %v", err)
		}
		stream := newStream(t, payload)
		// A single-request open marks the direction ended after its embedded
		// message. Clear that and cancel the call so the second receiveOne
		// wakes on the context instead of returning EOF.
		stream.rxEOF = false
		stream.cancel()
		var res wrapperspb.StringValue
		if err := stream.Receive(&res); !errors.Is(err, context.Canceled) {
			t.Fatalf("Receive = %v, want context.Canceled", err)
		}
	})
}

func TestIdleEndPublishFailureIsLoggedAndCounted(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	logs := &syncBuffer{}
	stream := &serverStream{
		conn: conn,
		opts: &options{
			logger:            slog.New(slog.NewTextHandler(logs, nil)),
			streamIdleTimeout: time.Second,
		},
		service:  &Service{},
		info:     &connect.CallInfo{},
		streamID: "idle-end",
		spec:     connect.Spec{Procedure: testPingProcedure},
		// An empty publish subject makes the failure deterministic, as above.
		respInbox:      "",
		headersFlushed: true,
		ctx:            context.Background(),
		cancel:         func() {},
	}
	stream.cond = sync.NewCond(&stream.mu)
	stream.keepaliveIdleExpired()

	if got := stream.publishFailures.Load(); got != 1 {
		t.Fatalf("publishFailures = %d, want 1", got)
	}
	requireLogged(t, logs.String(),
		"level=WARN",
		`msg="`+msgPublishFailure+`"`,
		"stream=idle-end",
		"procedure="+testPingProcedure,
		"frame=end",
		"error=",
	)
}
