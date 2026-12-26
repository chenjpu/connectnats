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
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectproto"
	"github.com/chenjpu/connectnats/internal/natstest"
)

// namedCodec delegates to a real codec while choosing the advertised name.
type namedCodec struct {
	connect.Codec
	name string
}

func (c namedCodec) Name() string { return c.name }

// TestEncodingOptionNamesAreValidated pins F-004/F-005 (ADR-101): codec names
// travel as Connect-Codec tokens and identity is reserved for "no compression".
// Invalid names must fail in construction instead of making later calls fail
// with Internal/Unimplemented or silently violating the identity contract.
func TestEncodingOptionNamesAreValidated(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	rpcServer := connect.NewServer()
	rpcServer.Register(echoMethod(testPingProcedure, "pong:"))

	tests := []struct {
		name string
		opt  Option
		want string
	}{
		{name: "codec name with space", opt: WithCodecs(namedCodec{connectproto.NewJSONCodec(), "bad name"}), want: "codec 0 name"},
		{name: "codec name with comma", opt: WithCodecs(namedCodec{connectproto.NewJSONCodec(), "bad,name"}), want: "codec 0 name"},
		{name: "codec name with CRLF", opt: WithCodecs(namedCodec{connectproto.NewJSONCodec(), "bad\r\nname"}), want: "codec 0 name"},
		{name: "empty codec name", opt: WithCodecs(namedCodec{connectproto.NewJSONCodec(), ""}), want: "codec 0 name"},
		{name: "reserved identity compressor", opt: WithCompressors(namedCompressor{name: "identity"}), want: "reserved for no compression"},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			if _, err := newOptions([]Option{testCase.opt}); err == nil || !strings.Contains(err.Error(), testCase.want) {
				t.Fatalf("newOptions error = %v, want it to contain %q", err, testCase.want)
			}
			if service, err := Mount(conn, rpcServer, testCase.opt); err == nil {
				_ = service.Shutdown(context.Background())
				t.Fatal("Mount accepted an invalid encoding option")
			} else if !strings.Contains(err.Error(), testCase.want) {
				t.Fatalf("Mount error = %v, want it to contain %q", err, testCase.want)
			}
			if transport, err := NewTransport(conn, testCase.opt); err == nil {
				_ = transport.Close()
				t.Fatal("NewTransport accepted an invalid encoding option")
			} else if !strings.Contains(err.Error(), testCase.want) {
				t.Fatalf("NewTransport error = %v, want it to contain %q", err, testCase.want)
			}
		})
	}
}
