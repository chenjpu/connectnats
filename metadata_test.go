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
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestMetadataRoundTrip(t *testing.T) {
	t.Parallel()
	source := &connect.Header{}
	source.Add("X-Trace-Id", "abc")
	source.Add("X-Trace-Id", "def")
	source.Set("X-Single", "one")
	source.Set("X-Blob-Bin", connect.EncodeBinaryHeader([]byte{0xff, 0x00}))

	headers := map[string][]string{}
	if err := encodeMetadata(source, headerRequestPrefix, headers); err != nil {
		t.Fatal(err)
	}
	if _, ok := headers[headerRequestPrefix+"X-Trace-Id"]; !ok {
		t.Fatalf("encodeMetadata = %v, want a prefixed X-Trace-Id", headers)
	}

	destination := &connect.Header{}
	if err := decodeMetadata(headers, headerRequestPrefix, headerResponsePrefix, destination); err != nil {
		t.Fatal(err)
	}
	if got := destination.Values("X-Trace-Id"); len(got) != 2 || got[0] != "abc" || got[1] != "def" {
		t.Fatalf("X-Trace-Id = %v, want [abc def]", got)
	}
	if got := destination.Get("X-Single"); got != "one" {
		t.Fatalf("X-Single = %q, want one", got)
	}
	if got := destination.Get("X-Blob-Bin"); got != connect.EncodeBinaryHeader([]byte{0xff, 0x00}) {
		t.Fatalf("X-Blob-Bin = %q", got)
	}
}

func TestMetadataCanonicalizesKeys(t *testing.T) {
	t.Parallel()
	destination := &connect.Header{}
	if err := decodeMetadata(map[string][]string{
		"Connect-Req-x-trace-id": {"abc"},
	}, headerRequestPrefix, headerResponsePrefix, destination); err != nil {
		t.Fatal(err)
	}
	if got := destination.Get("X-Trace-Id"); got != "abc" {
		t.Fatalf("X-Trace-Id = %q, want abc", got)
	}
}

func TestMetadataWrongDirection(t *testing.T) {
	t.Parallel()
	err := decodeMetadata(map[string][]string{
		headerResponsePrefix + "X-Trace-Id": {"abc"},
	}, headerRequestPrefix, headerResponsePrefix, &connect.Header{})
	requireCode(t, err, connect.CodeInternal)
}

func TestMetadataDropsUnparsableNames(t *testing.T) {
	t.Parallel()
	destination := &connect.Header{}
	err := decodeMetadata(map[string][]string{
		"Connect-Req-Bad Name": {"abc"},
		"Connect-Req-Good":     {"ok"},
	}, headerRequestPrefix, headerResponsePrefix, destination)
	if err != nil {
		t.Fatalf("an unparsable metadata name must not fail the call: %v", err)
	}
	if destination.Len() != 1 || destination.Get("Good") != "ok" {
		t.Fatalf("metadata = %v, want only Good", destination.All())
	}
}

func TestMetadataRejectsCRLF(t *testing.T) {
	t.Parallel()
	err := decodeMetadata(map[string][]string{
		headerRequestPrefix + "X-Evil": {"a\r\nInjected: b"},
	}, headerRequestPrefix, headerResponsePrefix, &connect.Header{})
	requireCode(t, err, connect.CodeInvalidArgument)

	evil := &connect.Header{}
	evil.Set("X-Evil", "a\nb")
	err = encodeMetadata(evil, headerRequestPrefix, map[string][]string{})
	requireCode(t, err, connect.CodeInvalidArgument)
}

// newMetadataClientStream builds an unopened client stream whose CallInfo the
// test owns, so it can assert what the peer's metadata did to the map.
func newMetadataClientStream(t *testing.T, opts ...Option) (*clientStream, *connect.CallInfo, *nats.Conn) {
	t.Helper()
	conn, _ := natstest.RunServer(t)
	transport, err := NewTransport(conn, opts...)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	ctx, info := connect.NewClientContext(context.Background())
	raw, err := transport.NewClientStream(ctx, bidiSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	stream, ok := raw.(*clientStream)
	if !ok {
		t.Fatalf("stream type = %T, want *clientStream", raw)
	}
	t.Cleanup(func() { _ = stream.Close() })
	return stream, info, conn
}

// TestClientSealsResponseMetadataAfterFirstMessage pins the hand-off: connect
// lets the caller read ResponseHeader once the response arrives, so metadata
// that shows up after the first message cannot be merged into the same map. It
// is a protocol error, not a race the caller has to survive.
func TestClientSealsResponseMetadataAfterFirstMessage(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name        string
		inject      func(t *testing.T, conn *nats.Conn, inbox string)
		wantMessage string
	}{
		{
			name: "headers frame",
			inject: func(t *testing.T, conn *nats.Conn, inbox string) {
				t.Helper()
				publishMatrixReady(t, conn, inbox)
				publishMatrixFrame(t, conn, inbox, frameMsg, func(headers map[string][]string) {
					setHeaderInt(headers, headerSeq, 1)
				}, marshalString(t, &wrapperspb.StringValue{Value: "first"}))
				publishMatrixFrame(t, conn, inbox, frameHeaders, func(headers map[string][]string) {
					setHeader(headers, headerResponsePrefix+"Late", "x")
				}, nil)
			},
			wantMessage: "headers frame after the first message",
		},
		{
			name: "msg frame",
			inject: func(t *testing.T, conn *nats.Conn, inbox string) {
				t.Helper()
				publishMatrixReady(t, conn, inbox)
				publishMatrixFrame(t, conn, inbox, frameMsg, func(headers map[string][]string) {
					setHeaderInt(headers, headerSeq, 1)
				}, marshalString(t, &wrapperspb.StringValue{Value: "first"}))
				publishMatrixFrame(t, conn, inbox, frameMsg, func(headers map[string][]string) {
					setHeaderInt(headers, headerSeq, 2)
					setHeader(headers, headerResponsePrefix+"Late", "x")
				}, marshalString(t, &wrapperspb.StringValue{Value: "second"}))
			},
			wantMessage: "response metadata after the first message",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			stream, info, conn := newMetadataClientStream(t)
			testCase.inject(t, conn, stream.respInbox)

			var msg wrapperspb.StringValue
			var err error
			for range 3 {
				if err = stream.Receive(&msg); err != nil {
					break
				}
			}
			natstest.RequireCode(t, err, connect.CodeInternal)
			if !strings.Contains(err.Error(), testCase.wantMessage) {
				t.Errorf("error = %v, want message containing %q", err, testCase.wantMessage)
			}
			if got := info.ResponseHeader().Get("Late"); got != "" {
				t.Errorf("late metadata reached CallInfo: Late = %q", got)
			}
		})
	}
}

// TestClientBoundsResponseMetadata pins the second half: headers frames cost no
// credit and carry no stream bytes, so without a running total one peer could
// grow the response header map for as long as the call lasts.
func TestClientBoundsResponseMetadata(t *testing.T) {
	t.Parallel()
	const headerBudget = 300
	stream, _, conn := newMetadataClientStream(t, WithHeaderMaxBytes(headerBudget))
	publishMatrixReady(t, conn, stream.respInbox)
	filler := strings.Repeat("v", 100)
	for range 3 {
		publishMatrixFrame(t, conn, stream.respInbox, frameHeaders, func(headers map[string][]string) {
			setHeader(headers, headerResponsePrefix+"Blob", filler)
		}, nil)
	}

	var msg wrapperspb.StringValue
	err := stream.Receive(&msg)
	natstest.RequireCode(t, err, connect.CodeResourceExhausted)
	if !strings.Contains(err.Error(), "response metadata") {
		t.Errorf("error = %v, want a response-metadata message", err)
	}
}

// TestEndStreamDropsInvalidTrailerKeys keeps the frame path aligned with the
// unary one: a trailer name that is not a header token is dropped, while an
// invalid value is still a protocol error.
func TestEndStreamDropsInvalidTrailerKeys(t *testing.T) {
	t.Parallel()
	endErr, trailer, err := decodeEndStream([]byte(
		`{"metadata":{"Bad Key":["x"],"X-Good":["v"]}}`,
	))
	if err != nil {
		t.Fatalf("decodeEndStream: %v", err)
	}
	if endErr != nil {
		t.Fatalf("end error = %v, want nil", endErr)
	}
	if got := trailer.Get("X-Good"); got != "v" {
		t.Errorf("X-Good = %q, want v", got)
	}
	keys := 0
	for key := range trailer.All() {
		keys++
		if key != "X-Good" {
			t.Errorf("trailer kept %q, want only X-Good", key)
		}
	}
	if keys != 1 {
		t.Fatalf("trailer has %d keys, want 1", keys)
	}

	if _, _, err := decodeEndStream([]byte(`{"metadata":{"X-Good":["a\rb"]}}`)); err == nil {
		t.Fatal("a CR in a trailer value was accepted")
	}
}
