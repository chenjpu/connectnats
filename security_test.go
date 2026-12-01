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
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestServerIgnoresInjectedRequestInbox is M7-T5 under version 2: the request
// inbox is server-owned, so a hostile Connect-Request-Subject must have no
// effect at all. The call completes normally on the subject from ready, and the
// server never subscribes to the injected one.
func TestServerIgnoresInjectedRequestInbox(t *testing.T) {
	t.Parallel()
	serverConn, srv := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := legacyMount(serverConn, server)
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
		ready := call.expect(frameReady)
		if got := headerValue(ready, headerRequestSubject); got == testCase.inbox || got == "" {
			t.Fatalf("%s: ready request subject = %q, want a server-assigned subject", testCase.name, got)
		}
		call.expect(frameMsg)
		if endErr, _ := call.expectEnd(); endErr != nil {
			t.Fatalf("%s: call failed: %v", testCase.name, endErr)
		}
		if got := serverConn.NumSubscriptions(); got != baseline {
			t.Fatalf(
				"%s: subscriptions = %d, want %d: a call must not add a subscription",
				testCase.name,
				got,
				baseline,
			)
		}
	}
}

// TestServerInjectedReplyInboxIsSilent checks the publish direction: a reply
// inbox outside the namespace is dropped without a response, because there is no
// safe subject to answer on and no stream (thus no route) is created.
func TestServerInjectedReplyInboxIsSilent(t *testing.T) {
	t.Parallel()
	serverConn, srv := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := legacyMount(serverConn, server)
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
