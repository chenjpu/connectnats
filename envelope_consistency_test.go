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
	"fmt"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
)

// TestEnvelopeValidationMatchesBothForms pins the request headers that the
// single-message form and the framed form must reject the same way. The two
// shapes carry the same envelope (codec, content coding, accept list, timeout)
// but validate it in different files; this test feeds the same header map to
// both entry points and compares the code and the message the client sees.
//
// Window, has-message, and the payload compression flag are frame shape, not
// envelope, so they are intentionally absent here.
func TestEnvelopeValidationMatchesBothForms(t *testing.T) {
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	cases := []struct {
		name        string
		mutate      func(map[string][]string)
		code        connect.Code
		wantMessage string // empty means compare the two forms only
		wantPrefix  string
	}{
		{
			name:        "missing codec",
			mutate:      func(h map[string][]string) { delete(h, headerCodec) },
			code:        connect.CodeInvalidArgument,
			wantMessage: "missing required header Connect-Codec",
		},
		{
			name:       "unknown codec",
			mutate:     func(h map[string][]string) { h[headerCodec] = []string{"thrift"} },
			code:       connect.CodeUnimplemented,
			wantPrefix: `unknown codec "thrift"`,
		},
		{
			name: "duplicate codec",
			mutate: func(h map[string][]string) {
				h[headerCodec] = append(h[headerCodec], "json")
			},
			code:        connect.CodeInternal,
			wantMessage: `header "Connect-Codec" must appear at most once, got 2 values`,
		},
		{
			name:       "unknown content coding",
			mutate:     func(h map[string][]string) { h[headerContentEncoding] = []string{"snappy"} },
			code:       connect.CodeUnimplemented,
			wantPrefix: `unknown compression "snappy"`,
		},
		{
			name: "duplicate content coding",
			mutate: func(h map[string][]string) {
				h[headerContentEncoding] = []string{"gzip", "gzip"}
			},
			code:        connect.CodeInternal,
			wantMessage: `header "Connect-Content-Encoding" must appear at most once, got 2 values`,
		},
		{
			name: "duplicate timeout",
			mutate: func(h map[string][]string) {
				h[headerTimeoutMs] = []string{"1000", "1000"}
			},
			code:        connect.CodeInternal,
			wantMessage: `header "Connect-Timeout-Ms" must appear at most once, got 2 values`,
		},
		{
			name: "accept list element with whitespace",
			mutate: func(h map[string][]string) {
				h[headerAcceptEncoding] = []string{"gzip, br o"}
			},
			code:        connect.CodeInternal,
			wantMessage: `header "Connect-Accept-Encoding": element "br o" contains whitespace`,
		},
		{
			name:        "timeout with a sign",
			mutate:      func(h map[string][]string) { h[headerTimeoutMs] = []string{"+1"} },
			code:        connect.CodeInvalidArgument,
			wantMessage: "Connect-Timeout-Ms must be a decimal integer",
		},
		{
			name:        "negative timeout",
			mutate:      func(h map[string][]string) { h[headerTimeoutMs] = []string{"-1"} },
			code:        connect.CodeInvalidArgument,
			wantMessage: "Connect-Timeout-Ms must be a decimal integer",
		},
		{
			name:        "timeout with a leading zero",
			mutate:      func(h map[string][]string) { h[headerTimeoutMs] = []string{"01"} },
			code:        connect.CodeInvalidArgument,
			wantMessage: "Connect-Timeout-Ms must be a decimal integer",
		},
		{
			name: "timeout out of int64",
			mutate: func(h map[string][]string) {
				h[headerTimeoutMs] = []string{"9223372036854775808"}
			},
			code:        connect.CodeInvalidArgument,
			wantMessage: "Connect-Timeout-Ms must be a decimal integer",
		},
		{
			name: "timeout above the implementation limit",
			mutate: func(h map[string][]string) {
				h[headerTimeoutMs] = []string{fmt.Sprint(maxTimeoutMillis + 1)}
			},
			code:        connect.CodeInvalidArgument,
			wantMessage: fmt.Sprintf("Connect-Timeout-Ms %d exceeds the implementation limit %d", maxTimeoutMillis+1, maxTimeoutMillis),
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			framed := newRawCall(t, conn, testPingProcedure, "bidi")
			framed.open(nil, testCase.mutate)
			frameErr, _ := framed.expectEnd()

			unary := newRawUnaryCall(t, conn, testPingProcedure)
			unary.sendString("x", func(h nats.Header) { testCase.mutate(h) })
			unaryErr := unary.expectError()

			if frameErr == nil || unaryErr == nil {
				t.Fatalf("framed=%v unary=%v, want both to fail", frameErr, unaryErr)
			}
			if frameErr.Code() != testCase.code {
				t.Errorf("framed code = %v, want %v (message %q)", frameErr.Code(), testCase.code, frameErr.Message())
			}
			if unaryErr.Code() != testCase.code {
				t.Errorf("unary code = %v, want %v (message %q)", unaryErr.Code(), testCase.code, unaryErr.Message())
			}
			if frameErr.Message() != unaryErr.Message() {
				t.Errorf("messages differ:\n framed: %s\n unary:  %s", frameErr.Message(), unaryErr.Message())
			}
			if testCase.wantMessage != "" && frameErr.Message() != testCase.wantMessage {
				t.Errorf("message = %q, want %q", frameErr.Message(), testCase.wantMessage)
			}
			if testCase.wantPrefix != "" && !strings.HasPrefix(frameErr.Message(), testCase.wantPrefix) {
				t.Errorf("message = %q, want prefix %q", frameErr.Message(), testCase.wantPrefix)
			}
		})
	}
}
