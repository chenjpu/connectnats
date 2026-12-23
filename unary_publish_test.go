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
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// newUnaryCallForTest builds the minimum state publishStatus and finish need.
// The caller owns respInbox: an empty subject makes the publish fail
// deterministically, a real one lets the status reach a subscriber.
func newUnaryCallForTest(t *testing.T, respInbox string, logs *syncBuffer) *serverUnaryCall {
	t.Helper()
	conn, _ := natstest.RunServer(t)
	return &serverUnaryCall{
		conn:      conn,
		opts:      &options{logger: slog.New(slog.NewTextHandler(logs, nil))},
		info:      &connect.CallInfo{},
		streamID:  "unary-status",
		spec:      connect.Spec{Procedure: testPingProcedure},
		respInbox: respInbox,
		ctx:       context.Background(),
		cancel:    func() {},
	}
}

// TestUnaryStatusPublishFailureIsLoggedAndCounted is the single-message twin of
// TestEndPublishFailureIsLoggedAndCounted: a status the peer never received must
// be logged and counted, and StreamEnded must not report the call as a clean
// completion.
// TestUnaryFinishSendPublishesPendingAbort drives the failed-Send path where a
// concurrent abortWith deferred its status. finishSend must claim the abort,
// publish the pending status, count and log the failed publish, and still
// return Send's original error.
func TestUnaryFinishSendPublishesPendingAbort(t *testing.T) {
	t.Parallel()
	logs := &syncBuffer{}
	call := newUnaryCallForTest(t, "", logs)
	pending := connect.NewError(connect.CodeUnavailable, "shutting down")
	cause := errors.New("publish failed")
	call.mu.Lock()
	call.sending = true
	call.abortPending = pending
	call.mu.Unlock()

	if got := call.finishSend(cause); !errors.Is(got, cause) {
		t.Fatalf("finishSend = %v, want the original publish error", got)
	}
	if outcome := call.outcome(); outcome != pending {
		t.Fatalf("outcome = %v, want the pending status %v", outcome, pending)
	}
	if got := call.publishFailures.Load(); got != 1 {
		t.Fatalf("publishFailures = %d, want 1", got)
	}
	requireLogged(t, logs.String(),
		"level=WARN",
		`msg="`+msgPublishFailure+`"`,
		"stream=unary-status",
		"procedure="+testPingProcedure,
		"frame=status",
		"error=",
	)
}

func TestUnaryStatusPublishFailureIsLoggedAndCounted(t *testing.T) {
	t.Parallel()
	logs := &syncBuffer{}
	call := newUnaryCallForTest(t, "", logs)

	call.finish(errorf(connect.CodeInvalidArgument, "handler failed"))

	if got := call.publishFailures.Load(); got != 1 {
		t.Fatalf("publishFailures = %d, want 1", got)
	}
	if outcome := call.outcome(); outcome == nil {
		t.Fatal("outcome = nil, want the handler's terminal error")
	}
	requireLogged(t, logs.String(),
		"level=WARN",
		`msg="`+msgPublishFailure+`"`,
		"stream=unary-status",
		"procedure="+testPingProcedure,
		"frame=status",
		"error=",
	)
}

// TestUnaryTrailerNameFailureKeepsStatus checks the trailer half: an invalid
// trailer name must not withhold the status, and the drop must be logged. The
// status still reaches the peer, so the publish counter stays zero.
func TestUnaryTrailerNameFailureKeepsStatus(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	logs := &syncBuffer{}
	const inbox = "test.unary.status"
	sub, err := conn.SubscribeSync(inbox)
	if err != nil {
		t.Fatalf("SubscribeSync: %v", err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })

	call := &serverUnaryCall{
		conn:      conn,
		opts:      &options{logger: slog.New(slog.NewTextHandler(logs, nil))},
		info:      &connect.CallInfo{},
		streamID:  "unary-trailer",
		spec:      connect.Spec{Procedure: testPingProcedure},
		respInbox: inbox,
		ctx:       context.Background(),
		cancel:    func() {},
	}
	// A space is not a valid RFC 7230 token, so writeTrailers drops the name
	// before it reaches the wire.
	call.info.ResponseTrailer().SetValues("not a header", []string{"value"})

	call.finish(errorf(connect.CodeInvalidArgument, "handler failed"))

	msg, err := sub.NextMsg(2 * time.Second)
	if err != nil {
		t.Fatalf("status was withheld: %v", err)
	}
	if got := msg.Header.Get(headerErrorCode); got != connect.CodeInvalidArgument.String() {
		t.Fatalf("%s = %q, want %q", headerErrorCode, got, connect.CodeInvalidArgument.String())
	}
	if got := call.publishFailures.Load(); got != 0 {
		t.Fatalf("publishFailures = %d, want 0: the status itself was published", got)
	}
	requireLogged(t, logs.String(),
		"level=WARN",
		`msg="`+msgDroppedMetadata+`"`,
		"kind=trailer",
		`name="not a header"`,
	)
}

// TestUnaryResponseMetadataIsDropped pins the drop policy for the success path
// too: an entry the wire cannot carry is skipped with a warning instead of
// failing the response, and everything representable still travels. The two
// directions agree now, so a handler naming mistake never reaches the caller as
// InvalidArgument.
func TestUnaryResponseMetadataIsDropped(t *testing.T) {
	t.Parallel()
	logs := &syncBuffer{}
	call := &serverUnaryCall{
		opts:     &options{logger: slog.New(slog.NewTextHandler(logs, nil))},
		info:     &connect.CallInfo{},
		streamID: "unary-metadata",
		spec:     connect.Spec{Procedure: testPingProcedure},
	}
	call.info.ResponseHeader().SetValues("x-good", []string{"one"})
	call.info.ResponseHeader().SetValues("bad name", []string{"v"})
	call.info.ResponseHeader().SetValues("x-crlf", []string{"a\r\nb"})
	call.info.ResponseTrailer().SetValues("x-trailer", []string{"two"})
	call.info.ResponseTrailer().SetValues("bad trailer", []string{"v"})

	header := map[string][]string{}
	call.writeTrailers(header)

	if got := header[headerResponsePrefix+"X-Good"]; len(got) != 1 || got[0] != "one" {
		t.Fatalf("%sX-Good = %v, want [one]", headerResponsePrefix, got)
	}
	if _, ok := header[headerResponsePrefix+"X-Crlf"]; ok {
		t.Fatalf("%sX-Crlf was written despite CR/LF", headerResponsePrefix)
	}
	if got := header[headerTrailerPrefix+"X-Trailer"]; len(got) != 1 || got[0] != "two" {
		t.Fatalf("%sX-Trailer = %v, want [two]", headerTrailerPrefix, got)
	}
	if _, ok := header[headerTrailerPrefix+"Bad Trailer"]; ok {
		t.Fatalf("%sBad Trailer was written despite the invalid name", headerTrailerPrefix)
	}
	for _, kind := range []string{"kind=header", "kind=trailer"} {
		requireLogged(t, logs.String(), `msg="`+msgDroppedMetadata+`"`, kind)
	}
}

// TestUnaryStatusRetriesWithoutMetadataOnMaxPayload shrinks the maximum payload
// so the trailer-bearing status is rejected, then checks that the code still
// reaches the peer and the trailer is gone.
func TestUnaryStatusRetriesWithoutMetadataOnMaxPayload(t *testing.T) {
	t.Parallel()
	const maxPayload = 512
	conn, _ := natstest.RunServerWithOptions(t, func(options *server.Options) {
		options.MaxPayload = maxPayload
	})
	const inbox = "test.unary.status.retry"
	sub, err := conn.SubscribeSync(inbox)
	if err != nil {
		t.Fatalf("SubscribeSync: %v", err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })

	call := &serverUnaryCall{
		conn:      conn,
		opts:      &options{},
		info:      &connect.CallInfo{},
		streamID:  "unary-status-retry",
		spec:      connect.Spec{Procedure: testPingProcedure},
		respInbox: inbox,
		ctx:       context.Background(),
		cancel:    func() {},
	}
	call.info.ResponseTrailer().Set("X-Fat", strings.Repeat("t", maxPayload))

	if err := call.writeStatus(errorf(connect.CodeNotFound, "boom")); err != nil {
		t.Fatalf("writeStatus: %v", err)
	}
	msg, err := sub.NextMsg(2 * time.Second)
	if err != nil {
		t.Fatalf("status did not arrive: %v", err)
	}
	if got := msg.Header.Get(headerErrorCode); got != connect.CodeNotFound.String() {
		t.Fatalf("%s = %q, want %q", headerErrorCode, got, connect.CodeNotFound.String())
	}
	if got := msg.Header.Get(headerTrailerPrefix + "X-Fat"); got != "" {
		t.Fatalf("oversized trailer survived: %q", got)
	}
	decoded, _, err := decodeEndStream(msg.Data)
	if err != nil {
		t.Fatalf("decode status body: %v", err)
	}
	if decoded == nil || decoded.Code() != connect.CodeNotFound {
		t.Fatalf("decoded = %v, want NotFound", decoded)
	}
}

// TestUnarySecondResponseIsCounted pins the conservative duplicate-response
// policy: the first response wins, a second one is counted, and nothing aborts.
func TestUnarySecondResponseIsCounted(t *testing.T) {
	t.Parallel()
	call := &unaryCall{}
	call.wake = make(chan struct{})

	first := &nats.Msg{Data: []byte("one")}
	call.deliver(first)
	call.deliver(&nats.Msg{Data: []byte("two")})

	if got := call.duplicateResponses.Load(); got != 1 {
		t.Fatalf("duplicateResponses = %d, want 1", got)
	}
	if call.inbound != first {
		t.Fatal("the second response replaced the first")
	}
	if !call.received {
		t.Fatal("the first response was not recorded")
	}
}

// blockingMarshalCodec stalls one MarshalWrite call until release is closed. It
// stages the window between PublishMsg returning and Send marking sent, which is
// otherwise too short to hit on purpose: the codec is the last thing that runs
// before the request is published.
type blockingMarshalCodec struct {
	started chan struct{}
	release chan struct{}
}

func (c *blockingMarshalCodec) Name() string { return "blocking" }

func (c *blockingMarshalCodec) MarshalWrite(_ context.Context, dst io.Writer, _ any) error {
	close(c.started)
	<-c.release
	_, err := dst.Write([]byte{0})
	return err
}

func (c *blockingMarshalCodec) UnmarshalRead(context.Context, io.Reader, any) error {
	return errors.New("blockingMarshalCodec does not decode")
}

// TestUnaryCancelSurvivesCloseDuringSend covers the window between PublishMsg
// returning and Send recording sent. A Close in that window has nothing to
// cancel yet, so it must leave the token alone; Send publishes the request and
// then sends the cancel. Before the fix the token was consumed by the early
// Close and no later path could send it, so the handler kept running.
func TestUnaryCancelSurvivesCloseDuringSend(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	const (
		subject  = "test.unary.cancel.window"
		service  = "acme.ping.v1.PingService"
		streamID = "cancel-window"
	)
	requestSub, err := conn.SubscribeSync(subject)
	if err != nil {
		t.Fatalf("subscribe request: %v", err)
	}
	t.Cleanup(func() { _ = requestSub.Unsubscribe() })
	cancelSub, err := conn.SubscribeSync(cancelCallSubject(transport.opts.subjectPrefix, service, streamID))
	if err != nil {
		t.Fatalf("subscribe cancel: %v", err)
	}
	t.Cleanup(func() { _ = cancelSub.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	codec := &blockingMarshalCodec{started: make(chan struct{}), release: make(chan struct{})}
	call := &unaryCall{
		t:               transport,
		opts:            transport.opts,
		conn:            conn,
		streamID:        streamID,
		subject:         subject,
		service:         service,
		procedureHeader: []string{testPingProcedure},
		respInbox:       transport.poolPrefix + streamID + "." + inboxResponseSuffix,
		ctx:             context.Background(),
		codec:           codec,
		requestCoding:   encodingIdentity,
		wake:            make(chan struct{}),
	}
	if err := transport.reserve(); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if err := transport.attach(call); err != nil {
		t.Fatalf("attach: %v", err)
	}

	sendErr := make(chan error, 1)
	go func() { sendErr <- call.Send(&wrapperspb.StringValue{Value: "hi"}) }()
	select {
	case <-codec.started:
	case <-time.After(5 * time.Second):
		t.Fatal("Send never reached the codec")
	}

	// The request is still in the encoder, so Close has nothing to cancel.
	if err := call.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	call.mu.Lock()
	consumed := call.cancelSent
	call.mu.Unlock()
	if consumed {
		t.Fatal("Close consumed the cancel token before the request was published")
	}
	if msg, err := cancelSub.NextMsg(testQuietTimeout); err == nil {
		t.Fatalf("cancel was published before the request: %v", msg.Header)
	}

	close(codec.release)
	select {
	case err := <-sendErr:
		if err != nil {
			t.Fatalf("Send: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Send did not return after the codec was released")
	}
	if _, err := requestSub.NextMsg(2 * time.Second); err != nil {
		t.Fatalf("request never reached the wire: %v", err)
	}
	msg, err := cancelSub.NextMsg(2 * time.Second)
	if err != nil {
		t.Fatalf("cancel was lost: %v", err)
	}
	if len(msg.Data) != 0 {
		t.Fatalf("cancel payload = %q, want empty", msg.Data)
	}
}

// TestUnarySendRejectsAFinishedCall pins the Send entry checks the frame path
// also has: a released call reports io.EOF, a canceled context reports canceled
// before the marshal, and a second request is still a programming error.
func TestUnarySendRejectsAFinishedCall(t *testing.T) {
	t.Parallel()
	msg := &wrapperspb.StringValue{}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	canceled := &unaryCall{ctx: ctx, wake: make(chan struct{})}
	if err := canceled.Send(msg); connect.CodeOf(err) != connect.CodeCanceled {
		t.Fatalf("Send on a canceled call = %v, want canceled", err)
	}
	finished := &unaryCall{ctx: context.Background(), wake: make(chan struct{}), terminal: true}
	if err := finished.Send(msg); !errors.Is(err, io.EOF) {
		t.Fatalf("Send on a released call = %v, want io.EOF", err)
	}
	sent := &unaryCall{ctx: context.Background(), wake: make(chan struct{}), sent: true}
	if err := sent.Send(msg); connect.CodeOf(err) != connect.CodeInternal {
		t.Fatalf("second Send = %v, want internal", err)
	}
}

// blockingSendCodec holds MarshalWrite until the test releases it, so a second
// Send can be issued while the first is between its single-use check and its
// publish.
type blockingSendCodec struct {
	entered   sync.Once
	enteredCh chan struct{}
	releaseCh chan struct{}
}

func newBlockingSendCodec() *blockingSendCodec {
	return &blockingSendCodec{enteredCh: make(chan struct{}), releaseCh: make(chan struct{})}
}

func (c *blockingSendCodec) Name() string { return "blocking" }

func (c *blockingSendCodec) MarshalWrite(context.Context, io.Writer, any) error {
	c.entered.Do(func() { close(c.enteredCh) })
	<-c.releaseCh
	return nil
}

func (c *blockingSendCodec) UnmarshalRead(context.Context, io.Reader, any) error { return nil }

// TestUnaryConcurrentSendIsRejected pins the single-use guard: a second Send
// that overlaps the first must fail without publishing a second request, even
// though sent is not set until the first publish succeeds.
func TestUnaryConcurrentSendIsRejected(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	codec := newBlockingSendCodec()
	transport, err := NewTransport(conn, WithCodecs(codec))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	call, err := newUnaryCall(context.Background(), transport, testSpec())
	if err != nil {
		t.Fatalf("newUnaryCall: %v", err)
	}
	t.Cleanup(func() { _ = call.Close() })

	first := make(chan error, 1)
	go func() { first <- call.Send(&wrapperspb.StringValue{Value: "one"}) }()
	select {
	case <-codec.enteredCh:
	case <-time.After(5 * time.Second):
		t.Fatal("first Send never reached the codec")
	}
	if err := call.Send(&wrapperspb.StringValue{Value: "two"}); connect.CodeOf(err) != connect.CodeInternal {
		t.Fatalf("concurrent Send = %v, want internal", err)
	}
	close(codec.releaseCh)
	if err := <-first; err != nil {
		t.Fatalf("first Send: %v", err)
	}
}

// TestMapPublishError pins the translation of NATS publish failures into
// connect codes, messages, and causes.
func TestMapPublishError(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		err     error
		code    connect.Code
		message string
	}{
		{
			name:    "max payload",
			err:     nats.ErrMaxPayload,
			code:    connect.CodeResourceExhausted,
			message: "message exceeds the NATS maximum payload",
		},
		{
			name:    "headers unsupported",
			err:     nats.ErrHeadersNotSupported,
			code:    connect.CodeUnimplemented,
			message: "the NATS server does not support headers",
		},
		{
			name:    "connection closed",
			err:     nats.ErrConnectionClosed,
			code:    connect.CodeUnavailable,
			message: "NATS connection closed",
		},
		{
			name:    "connection draining",
			err:     nats.ErrConnectionDraining,
			code:    connect.CodeUnavailable,
			message: "NATS connection closed",
		},
		{
			name:    "other",
			err:     errors.New("boom"),
			code:    connect.CodeUnavailable,
			message: "publish message: boom",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			got := mapPublishError(testCase.err)
			if got == nil {
				t.Fatal("mapPublishError returned nil")
			}
			var connectErr *connect.Error
			if !errors.As(got, &connectErr) {
				t.Fatalf("mapped error %T is not a *connect.Error", got)
			}
			if connectErr.Code() != testCase.code {
				t.Fatalf("code = %v, want %v", connectErr.Code(), testCase.code)
			}
			if connectErr.Message() != testCase.message {
				t.Fatalf("message = %q, want %q", connectErr.Message(), testCase.message)
			}
			if !errors.Is(got, testCase.err) {
				t.Fatalf("mapped error does not preserve cause %v", testCase.err)
			}
		})
	}
}
