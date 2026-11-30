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
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"connectrpc.com/connectnats/internal/natstest"
)

func TestNegotiateCompression(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name     string
		sent     string
		accept   []string
		request  string
		response string
		code     connect.Code
		wantErr  bool
	}{
		{
			name:     "plain request, no preference",
			request:  encodingIdentity,
			response: encodingIdentity,
		},
		{
			name:     "plain request, supported preference",
			accept:   []string{"br", "gzip"},
			request:  encodingIdentity,
			response: "gzip",
		},
		{
			name:     "plain request, unsupported preference degrades",
			accept:   []string{"snappy"},
			request:  encodingIdentity,
			response: encodingIdentity,
		},
		{
			name:     "compressed request mirrors to the response",
			sent:     "gzip",
			accept:   []string{"br"},
			request:  "gzip",
			response: "gzip",
		},
		{
			name:    "unsupported request encoding",
			sent:    "snappy",
			wantErr: true,
			code:    connect.CodeUnimplemented,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			request, response, err := negotiateCompression(testCase.sent, testCase.accept, []string{"gzip"})
			if testCase.wantErr {
				requireCode(t, err, testCase.code)
				return
			}
			if err != nil {
				t.Fatalf("unexpected error %v", err)
			}
			if request != testCase.request || response != testCase.response {
				t.Fatalf(
					"negotiateCompression = %q, %q; want %q, %q",
					request,
					response,
					testCase.request,
					testCase.response,
				)
			}
		})
	}
}

// TestCompressionOnlyWrapsMessages checks the frame-level rule end to end: once
// gzip is negotiated, only frames that carry a message may be compressed. ready,
// headers, and end stay plain, so a peer can route and report without knowing
// the negotiated coding.
func TestCompressionOnlyWrapsMessages(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			info, ok := connect.CallInfoForServerContext(ctx)
			if !ok {
				return connect.NewError(connect.CodeInternal, "missing CallInfo")
			}
			info.ResponseHeader().Set("X-Plain", "headers")
			info.ResponseTrailer().Set("X-Trailer", "plain")
			if err := stream.SendHeaders(); err != nil {
				return err
			}
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: strings.Repeat(req.Value, 8)})
		},
	})
	service, err := Mount(conn, server, WithCompressMinBytes(1))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testBidiProcedure, "bidi")
	headers := call.openHeaders(false)
	setHeader(headers, headerContentEncoding, "gzip")
	setHeaderList(headers, headerAcceptEncoding, []string{"gzip"})
	call.openOn(call.subject, call.respInbox, headers, nil)

	ready := call.expect(frameReady)
	if got := headerValue(ready, headerCompressed); got != "" {
		t.Errorf("ready %s = %q, want plain", headerCompressed, got)
	}

	responseHeaders := call.expect(frameHeaders)
	if got := headerValue(responseHeaders, headerCompressed); got != "" {
		t.Errorf("headers frame %s = %q, want plain", headerCompressed, got)
	}
	if got := headerValue(responseHeaders, headerResponsePrefix+"X-Plain"); got != "headers" {
		t.Errorf("headers frame metadata = %q, want headers", got)
	}

	call.send(&wrapperspb.StringValue{Value: "ab"})
	message := call.expect(frameMsg)
	if got := headerValue(message, headerCompressed); got != "1" {
		t.Fatalf("msg %s = %q, want 1", headerCompressed, got)
	}
	reader, err := gzip.NewReader(bytes.NewReader(message.payload))
	if err != nil {
		t.Fatalf("decompress msg: %v", err)
	}
	decoded, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read decompressed msg: %v", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("close decompressor: %v", err)
	}
	if got := unmarshalString(t, decoded); got != strings.Repeat("ab", 8) {
		t.Errorf("response = %q", got)
	}

	end := call.expect(frameEnd)
	if got := headerValue(end, headerCompressed); got != "" {
		t.Errorf("end frame %s = %q, want plain", headerCompressed, got)
	}
	if !bytes.HasPrefix(end.payload, []byte("{")) {
		t.Error("end payload is not plain JSON")
	}
	endErr, trailer, err := decodeEndStream(end.payload)
	if err != nil {
		t.Fatalf("decode end stream: %v", err)
	}
	if endErr != nil {
		t.Fatalf("end error = %v", endErr)
	}
	if got := trailer.Get("X-Trailer"); got != "plain" {
		t.Errorf("trailer X-Trailer = %q, want plain", got)
	}
}

// TestCompressMinBytesThreshold checks the threshold on both sides: messages
// below compressMinBytes travel uncompressed even though gzip was negotiated,
// and messages above it are compressed.
func TestCompressMinBytesThreshold(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	transport := startService(
		t,
		server,
		WithSendCompression("gzip"),
		WithCompressMinBytes(64),
	)
	client := connect.NewClient(transport)

	smallCtx, smallInfo := connect.NewClientContext(context.Background())
	var small wrapperspb.StringValue
	if err := client.CallUnary(
		smallCtx,
		testSpec(),
		&wrapperspb.StringValue{Value: "hi"},
		&small,
	); err != nil {
		t.Fatalf("small CallUnary: %v", err)
	}
	if smallInfo.RequestEncoding != "gzip" || smallInfo.ResponseEncoding != "gzip" {
		t.Fatalf(
			"encodings = %q/%q, want gzip/gzip even when a message skips compression",
			smallInfo.RequestEncoding,
			smallInfo.ResponseEncoding,
		)
	}
	if smallInfo.SendStats.CompressedSize != 0 {
		t.Errorf("small request compressed size = %d, want 0 (below the threshold)", smallInfo.SendStats.CompressedSize)
	}
	if smallInfo.ReceiveStats.CompressedSize != 0 {
		t.Errorf("small response compressed size = %d, want 0 (below the threshold)", smallInfo.ReceiveStats.CompressedSize)
	}

	largeCtx, largeInfo := connect.NewClientContext(context.Background())
	var large wrapperspb.StringValue
	if err := client.CallUnary(
		largeCtx,
		testSpec(),
		&wrapperspb.StringValue{Value: strings.Repeat("x", 4096)},
		&large,
	); err != nil {
		t.Fatalf("large CallUnary: %v", err)
	}
	if largeInfo.SendStats.CompressedSize == 0 {
		t.Error("large request was not compressed")
	}
	if largeInfo.ReceiveStats.CompressedSize == 0 {
		t.Error("large response was not compressed")
	}
}
