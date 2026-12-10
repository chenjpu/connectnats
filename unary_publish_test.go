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
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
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
	call.cond = sync.NewCond(&call.mu)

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
