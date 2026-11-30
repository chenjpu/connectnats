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
	"context"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"connectrpc.com/connectnats/internal/natstest"
)

// TestServerRejectsInjectedRequestInbox is M7-T5: the request inbox comes from
// the peer, and the server subscribes to it, so every malformed value has to be
// rejected before a subscription exists. Each case keeps the reply inbox valid,
// so the failure can be reported as an end frame with Internal.
func TestServerRejectsInjectedRequestInbox(t *testing.T) {
	t.Parallel()
	serverConn, srv := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := Mount(serverConn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	clientConn, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	t.Cleanup(clientConn.Close)

	baseline := serverConn.NumSubscriptions()
	if baseline < 1 {
		t.Fatalf("subscriptions after Mount = %d, want at least one", baseline)
	}

	cases := []struct {
		name  string
		inbox string
	}{
		{"wildcard greater-than", "_INBOX.>"},
		{"wildcard star", "_INBOX.nuid.*.req"},
		{"system subject", "$SYS.>"},
		{"wrong prefix", "_OTHER.nuid.raw.req"},
		{"too few tokens", "_INBOX.nuid"},
		{"empty token", "_INBOX.nuid..req"},
		{"wrong direction", "_INBOX.nuid.raw.resp"},
		{"trailing dot", "_INBOX.nuid.raw.req."},
	}
	for _, testCase := range cases {
		call := newRawCall(t, clientConn, testPingProcedure, "unary")
		headers := call.openHeaders(true)
		setHeader(headers, headerRequestSubject, testCase.inbox)
		call.openOn(
			call.subject,
			call.respInbox,
			headers,
			marshalString(t, &wrapperspb.StringValue{Value: "hi"}),
		)
		// The reply inbox is valid, so the server can and must explain itself.
		endErr, _ := call.expectEnd()
		natstest.RequireCode(t, endErr, connect.CodeInternal)
		if !strings.Contains(endErr.Message(), "inbox") {
			t.Errorf("%s: end message = %q, want it to mention the inbox", testCase.name, endErr.Message())
		}
		if got := serverConn.NumSubscriptions(); got != baseline {
			t.Fatalf(
				"%s: subscriptions = %d, want %d: the server must not subscribe to a rejected inbox",
				testCase.name,
				got,
				baseline,
			)
		}
	}

	// None of the attempts left the service broken.
	call := newRawCall(t, clientConn, testPingProcedure, "unary")
	call.open(&wrapperspb.StringValue{Value: "hi"}, nil)
	call.expect(frameReady)
	call.expect(frameMsg)
	if endErr, _ := call.expectEnd(); endErr != nil {
		t.Fatalf("valid call after the injection attempts: %v", endErr)
	}
}

// TestServerInjectedReplyInboxIsSilent checks the publish direction: a reply
// inbox outside the namespace is dropped without a response, because there is no
// safe subject to answer on, and no request-inbox subscription is created.
func TestServerInjectedReplyInboxIsSilent(t *testing.T) {
	t.Parallel()
	serverConn, srv := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := Mount(serverConn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	clientConn, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	t.Cleanup(clientConn.Close)

	baseline := serverConn.NumSubscriptions()
	call := newRawCall(t, clientConn, testPingProcedure, "unary")
	headers := call.openHeaders(true)
	// A reply in the system account would let the server publish into it.
	call.openOn(
		call.subject,
		"$SYS.>",
		headers,
		marshalString(t, &wrapperspb.StringValue{Value: "hi"}),
	)
	call.expectSilence()
	if got := serverConn.NumSubscriptions(); got != baseline {
		t.Fatalf(
			"subscriptions = %d, want %d: a rejected open must not start a stream",
			got,
			baseline,
		)
	}
}
