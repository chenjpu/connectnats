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
	"github.com/nats-io/nats.go"
)

// TestLateFrameAfterEndIsDropped is E-6: once the end frame is published or
// termination is claimed, a queued frame must not touch the receive window or
// the pending counts of a call nothing will read again.
func TestLateFrameAfterEndIsDropped(t *testing.T) {
	t.Parallel()
	stream := &serverStream{opts: &options{}, endSent: true}
	before := stream.recv.dequeued
	header := map[string][]string{
		headerFrame: {string(frameMsg)},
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
	if len(stream.recv.pending) != 0 || stream.recv.bytes != 0 {
		t.Fatalf("a late frame was buffered: %d messages, %d bytes", len(stream.recv.pending), stream.recv.bytes)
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

// TestIdleEndPublishFailureIsLoggedAndCounted covers the idle-timeout path: its
// end frame is a terminal control frame too, so a failed publish must be logged
// and counted exactly like the finalize path's (ADR-038 rule 6).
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
