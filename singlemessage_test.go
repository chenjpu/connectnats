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
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nuid"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// rawUnaryCall drives one single-message unary RPC without the client
// transport: it publishes the request itself and owns the inbox for the one
// response. Tests use it to observe server behaviour at the wire level.
type rawUnaryCall struct {
	t         *testing.T
	conn      *nats.Conn
	procedure string
	subject   string
	respInbox string
	streamID  string
	sub       *nats.Subscription
}

func newRawUnaryCall(t *testing.T, conn *nats.Conn, procedure string) *rawUnaryCall {
	t.Helper()
	return newRawUnaryCallWithStreamID(t, conn, procedure, nuid.Next())
}

// newRawUnaryCallWithStreamID is newRawUnaryCall with a caller-chosen stream ID.
// Two calls may share the ID while using different transport tokens, which is
// what a collision test needs.
func newRawUnaryCallWithStreamID(t *testing.T, conn *nats.Conn, procedure, streamID string) *rawUnaryCall {
	t.Helper()
	subject, err := subjectForProcedure(testSubjectPrefix, procedure)
	if err != nil {
		t.Fatalf("subjectForProcedure: %v", err)
	}
	// The response inbox shape is part of the contract: the server derives the
	// call's stream ID from the second token after the inbox prefix.
	respInbox := defaultInboxPrefix + "." + nuid.Next() + "." + streamID + "." + inboxResponseSuffix
	sub, err := conn.SubscribeSync(respInbox)
	if err != nil {
		t.Fatalf("subscribe response inbox: %v", err)
	}
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush subscription: %v", err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	return &rawUnaryCall{
		t:         t,
		conn:      conn,
		procedure: procedure,
		subject:   subject,
		respInbox: respInbox,
		streamID:  streamID,
		sub:       sub,
	}
}

// headers returns the minimum header set a single-message unary request must
// carry. Tests may add to it, or build their own and call publish directly.
func (c *rawUnaryCall) headers() nats.Header {
	header := nats.Header{}
	setHeaderInt(header, headerProtocolVersion, protocolVersion)
	setHeader(header, headerProcedure, c.procedure)
	setHeader(header, headerCodec, connect.CodecNameProto)
	return header
}

// sendString publishes a string request, letting mutate adjust the header.
func (c *rawUnaryCall) sendString(value string, mutate func(nats.Header)) {
	c.t.Helper()
	header := c.headers()
	if mutate != nil {
		mutate(header)
	}
	c.publish(c.subject, c.respInbox, header, marshalString(c.t, &wrapperspb.StringValue{Value: value}))
}

// publish sends one message and flushes it. Tests that need a broken header,
// an unusual reply subject, or a raw payload call this directly.
func (c *rawUnaryCall) publish(subject, reply string, header nats.Header, payload []byte) {
	c.t.Helper()
	if err := c.conn.PublishMsg(&nats.Msg{
		Subject: subject,
		Reply:   reply,
		Header:  header,
		Data:    payload,
	}); err != nil {
		c.t.Fatalf("publish %q: %v", subject, err)
	}
	if err := c.conn.Flush(); err != nil {
		c.t.Fatalf("Flush: %v", err)
	}
}

// rawUnaryResponse is the single message the server publishes back. status is
// non-empty when NATS reported a status instead of a reply, such as the 503 a
// publish gets when nothing is subscribed to its subject.
type rawUnaryResponse struct {
	header map[string][]string
	data   []byte
	status string
}

func (c *rawUnaryCall) next() *rawUnaryResponse {
	c.t.Helper()
	msg, err := c.sub.NextMsg(5 * time.Second)
	if errors.Is(err, nats.ErrNoResponders) {
		return &rawUnaryResponse{status: "503"}
	}
	if err != nil {
		c.t.Fatalf("next response: %v", err)
	}
	header, err := canonicalizeHeaders(msg.Header)
	if err != nil {
		c.t.Fatalf("canonicalize headers: %v", err)
	}
	if status, ok, _ := headerSingle(header, "Status"); ok {
		return &rawUnaryResponse{header: header, status: status}
	}
	return &rawUnaryResponse{header: header, data: msg.Data}
}

// expectSuccess waits for the response message and fails if it is an error
// response or a NATS status.
func (c *rawUnaryCall) expectSuccess() *rawUnaryResponse {
	c.t.Helper()
	response := c.next()
	if response.status != "" {
		c.t.Fatalf("want a response message, got NATS status %s", response.status)
	}
	if code := singleHeaderValue(response.header, headerErrorCode); code != "" {
		c.t.Fatalf(
			"want a response message, got error %s: %s",
			code,
			singleHeaderValue(response.header, headerErrorMessage),
		)
	}
	return response
}

// expectError waits for the status response and decodes its error, including
// details.
func (c *rawUnaryCall) expectError() *connect.Error {
	c.t.Helper()
	response := c.next()
	if response.status != "" {
		c.t.Fatalf("want an error response, got NATS status %s", response.status)
	}
	if code := singleHeaderValue(response.header, headerErrorCode); code == "" {
		c.t.Fatalf("want an error response, got a message with %d bytes", len(response.data))
	}
	remote, _, err := decodeEndStream(response.data)
	if err != nil {
		c.t.Fatalf("decode error response: %v", err)
	}
	if remote == nil {
		c.t.Fatal("error response carried no error body")
	}
	return remote
}

// expectSilence asserts that no second message arrives.
func (c *rawUnaryCall) expectSilence() {
	c.t.Helper()
	msg, err := c.sub.NextMsg(testQuietTimeout)
	if err == nil {
		c.t.Fatalf("unexpected response %v with payload %q", msg.Header, msg.Data)
	}
	if !errors.Is(err, nats.ErrTimeout) {
		c.t.Fatalf("waiting for silence: %v", err)
	}
}

// TestUnaryResponseScalarHeadersAreStrict pins the fail-closed reading of the
// single response's scalar headers: a repeated or non-boolean value is a
// protocol error, never a reason to fall back to decoding the body as a
// successful message. Before the fix a repeated Connect-Error-Code read as
// absent, so an empty body unmarshaled into an empty successful response.
func TestUnaryResponseScalarHeadersAreStrict(t *testing.T) {
	t.Parallel()
	codec := connectproto.NewBinaryCodec()
	cases := []struct {
		name   string
		header nats.Header
	}{
		{"duplicate error code", nats.Header{headerErrorCode: {"not_found", "not_found"}}},
		{
			"duplicate error message",
			nats.Header{headerErrorCode: {"not_found"}, headerErrorMessage: {"a", "b"}},
		},
		{"duplicate response encoding", nats.Header{headerContentEncoding: {"identity", "identity"}}},
		{"non-boolean compressed flag", nats.Header{headerCompressed: {"true"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			call := &unaryCall{opts: &options{}, codec: codec}
			response := &nats.Msg{Header: tc.header}
			err := call.decodeResponse(response, &wrapperspb.StringValue{})
			if code := connect.CodeOf(err); code != connect.CodeInternal {
				t.Fatalf("decodeResponse = %v, want internal", err)
			}
		})
	}
}

// TestUnaryResponseScalarHeadersAcceptSingles is the control for the strict
// cases: one error code still reaches the caller as that code, and one
// compression flag still selects the decode path.
func TestUnaryResponseScalarHeadersAcceptSingles(t *testing.T) {
	t.Parallel()
	codec := connectproto.NewBinaryCodec()
	call := &unaryCall{opts: &options{}, codec: codec}
	err := call.decodeResponse(
		&nats.Msg{Header: nats.Header{headerErrorCode: {"not_found"}, headerErrorMessage: {"missing"}}},
		&wrapperspb.StringValue{},
	)
	if code := connect.CodeOf(err); code != connect.CodeNotFound {
		t.Fatalf("decodeResponse = %v (code %v), want not_found", err, code)
	}
	if err := call.decodeResponse(
		&nats.Msg{Header: nats.Header{headerCompressed: {"0"}}},
		&wrapperspb.StringValue{},
	); err != nil {
		t.Fatalf("uncompressed response = %v, want success", err)
	}
}

// TestUnaryDuplicateErrorCodeIsAProtocolError drives the same duplicate through
// a real call: a peer that repeats Connect-Error-Code must fail the call with
// Internal instead of handing the caller an empty success.
func TestUnaryDuplicateErrorCodeIsAProtocolError(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	subject, err := subjectForProcedure(testSubjectPrefix, testPingProcedure)
	if err != nil {
		t.Fatalf("subjectForProcedure: %v", err)
	}
	sub, err := conn.SubscribeSync(subject)
	if err != nil {
		t.Fatalf("subscribe request: %v", err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	go func() {
		request, err := sub.NextMsg(5 * time.Second)
		if err != nil {
			return
		}
		_ = conn.PublishMsg(&nats.Msg{
			Subject: request.Reply,
			Header: nats.Header{
				headerErrorCode: {"not_found", "not_found"},
			},
		})
	}()
	var res wrapperspb.StringValue
	err = connect.NewClient(transport).CallUnary(
		context.Background(),
		testSpec(),
		&wrapperspb.StringValue{Value: "hi"},
		&res,
	)
	natstest.RequireCode(t, err, connect.CodeInternal)
}

// TestUnaryRequestCompressedFlagIsStrict pins the request-side counterpart of
// TestUnaryResponseScalarHeadersAreStrict. Connect-Compressed selects whether
// the request body is decompressed, so a repeated or non-boolean value is a
// protocol error. Reading a repeat as absent used to hand a compressed body to
// the protobuf decoder (reported as InvalidArgument) or accept an uncompressed
// body falsely marked as compressed.
func TestUnaryRequestCompressedFlagIsStrict(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	service := mountEcho(t, conn)
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	for _, testCase := range []struct {
		name   string
		values []string
	}{
		{"duplicate", []string{"1", "1"}},
		{"non-boolean", []string{"true"}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			call := newRawUnaryCall(t, conn, testPingProcedure)
			call.sendString("hello", func(h nats.Header) {
				h[headerCompressed] = testCase.values
			})
			natstest.RequireCode(t, call.expectError(), connect.CodeInternal)
			call.expectSilence()
		})
	}
}
