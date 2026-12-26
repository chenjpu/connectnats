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
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// rawUnaryReply answers one unary request with an arbitrary status response.
// It is shared by the tests below to drive the client decoder with wire shapes
// a third-party server may send.
func rawUnaryReply(t *testing.T, reply func(request *nats.Msg) *nats.Msg) *connect.Client {
	t.Helper()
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
		response := reply(request)
		response.Subject = request.Reply
		_ = conn.PublishMsg(response)
	}()
	return connect.NewClient(transport)
}

// TestUnaryErrorBodyMetadataIsDecoded pins the protocol rule that a unary
// error body is an end-stream payload whose metadata maps to ResponseTrailer.
func TestUnaryErrorBodyMetadataIsDecoded(t *testing.T) {
	t.Parallel()
	client := rawUnaryReply(t, func(*nats.Msg) *nats.Msg {
		return &nats.Msg{
			Header: nats.Header{headerErrorCode: {"internal"}, headerErrorMessage: {"boom"}},
			Data:   []byte(`{"error":{"code":"internal","message":"boom"},"metadata":{"X-Body":["v"]}}`),
		}
	})
	ctx, info := connect.NewClientContext(context.Background())
	var res wrapperspb.StringValue
	err := client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res)
	natstest.RequireCode(t, err, connect.CodeInternal)
	if got := info.ResponseTrailer().Get("X-Body"); got != "v" {
		t.Fatalf("ResponseTrailer X-Body = %q, want %q", got, "v")
	}
}

// TestUnaryErrorBodyBadMetadataIsInvalidArgument pins the other half of §7.3:
// malformed trailer metadata in the error body must surface as InvalidArgument
// instead of being ignored in favour of the header status.
func TestUnaryErrorBodyBadMetadataIsInvalidArgument(t *testing.T) {
	t.Parallel()
	client := rawUnaryReply(t, func(*nats.Msg) *nats.Msg {
		return &nats.Msg{
			Header: nats.Header{headerErrorCode: {"internal"}, headerErrorMessage: {"boom"}},
			Data:   []byte(`{"error":{"code":"internal","message":"boom"},"metadata":{"X-Bad":["a\rb"]}}`),
		}
	})
	var res wrapperspb.StringValue
	err := client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res)
	natstest.RequireCode(t, err, connect.CodeInvalidArgument)
}
