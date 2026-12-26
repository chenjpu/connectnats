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

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestUnaryEmptyJSONRequestIsInvalidArgument pins codec validation for a
// zero-length request body. The JSON codec rejects an empty payload, so the
// server must return InvalidArgument instead of skipping UnmarshalRead and
// handing the handler a zero-valued message.
func TestUnaryEmptyJSONRequestIsInvalidArgument(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
		},
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawUnaryCall(t, conn, testPingProcedure)
	header := call.headers()
	setHeader(header, headerCodec, connect.CodecNameJSON)
	call.publish(call.subject, call.respInbox, header, nil)
	natstest.RequireCode(t, call.expectError(), connect.CodeInvalidArgument)
}

// TestStreamEmptyJSONMessageIsInvalidArgument is the framed half: a msg frame
// with a zero-length payload under the JSON codec must fail Receive with
// InvalidArgument, not skip the codec and deliver an empty message.
func TestStreamEmptyJSONMessageIsInvalidArgument(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: clientStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
		},
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, clientStreamSpec().Procedure, "client")
	call.open(nil, func(headers map[string][]string) {
		setHeader(headers, headerCodec, connect.CodecNameJSON)
	})
	call.expect(frameReady)
	call.sentSeq = 1
	call.publish(call.reqInbox, "", map[string][]string{
		headerFrame: {frameMsg.String()},
		headerSeq:   {"1"},
	}, nil)
	if err := conn.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	endErr, _ := call.expectEnd()
	natstest.RequireCode(t, endErr, connect.CodeInvalidArgument)
}
