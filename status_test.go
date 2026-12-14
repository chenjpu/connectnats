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
	"encoding/json"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
)

func TestEncodeEndStreamClean(t *testing.T) {
	t.Parallel()
	payload, err := encodeEndStream(nil, &connect.Header{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(payload) != 0 {
		t.Fatalf("encodeEndStream(nil) = %q, want empty payload", payload)
	}
	decoded, trailer, err := decodeEndStream(payload)
	if err != nil || decoded != nil {
		t.Fatalf("decodeEndStream(empty) = %v, %v; want nil, nil", decoded, err)
	}
	if trailer != nil && trailer.Len() != 0 {
		t.Fatalf("decodeEndStream(empty) trailer = %v, want empty", trailer.All())
	}
}

func TestEndStreamRoundTrip(t *testing.T) {
	t.Parallel()
	original := connect.NewError(connect.CodeNotFound, "user 42")
	original = original.WithDetail(&connect.ErrorDetail{
		Type:  "google.rpc.RetryInfo",
		Value: []byte{0x0a, 0x02, 0x02, 0x3c},
		Debug: []byte(`{"attempt":1}`),
	})
	trailer := &connect.Header{}
	trailer.Add("X-Trace-Id", "abc123")
	trailer.Add("X-Trace-Id", "def456")
	trailer.Add("X-Blob-Bin", connect.EncodeBinaryHeader([]byte{1, 2, 3}))

	payload, err := encodeEndStream(original, trailer, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !json.Valid(payload) {
		t.Fatalf("encodeEndStream produced invalid JSON: %q", payload)
	}
	if !strings.Contains(string(payload), `"code":"not_found"`) {
		t.Fatalf("encodeEndStream = %s, want a not_found code token", payload)
	}
	if !strings.Contains(string(payload), `"debug":{"attempt":1}`) {
		t.Fatalf("encodeEndStream = %s, want debug as a JSON value", payload)
	}

	decoded, gotTrailer, err := decodeEndStream(payload)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Code() != connect.CodeNotFound || decoded.Message() != "user 42" {
		t.Fatalf("decoded = %v, %q; want not_found, user 42", decoded.Code(), decoded.Message())
	}
	if !decoded.IsRemote() {
		t.Fatal("decoded error is not marked remote")
	}
	details := decoded.Details()
	if len(details) != 1 {
		t.Fatalf("decoded details = %v, want one", details)
	}
	if details[0].Type != "google.rpc.RetryInfo" {
		t.Errorf("detail type = %q", details[0].Type)
	}
	if got := details[0].Value; len(got) != 4 || got[0] != 0x0a {
		t.Errorf("detail value = %v", got)
	}
	if string(details[0].Debug) != `{"attempt":1}` {
		t.Errorf("detail debug = %s", details[0].Debug)
	}
	if got := gotTrailer.Values("X-Trace-Id"); len(got) != 2 || got[0] != "abc123" || got[1] != "def456" {
		t.Errorf("trailer X-Trace-Id = %v", got)
	}
	if got := gotTrailer.Get("X-Blob-Bin"); got != connect.EncodeBinaryHeader([]byte{1, 2, 3}) {
		t.Errorf("trailer X-Blob-Bin = %q", got)
	}
}

func TestEndStreamUnknownCode(t *testing.T) {
	t.Parallel()
	payload := []byte(`{"error":{"code":"code_99","message":"future","details":[{"type":"t","value":"AQI"}]}}`)
	decoded, _, err := decodeEndStream(payload)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Code() != connect.CodeUnknown {
		t.Fatalf("code = %v, want unknown", decoded.Code())
	}
	if decoded.Message() != "future" {
		t.Fatalf("message = %q, want %q", decoded.Message(), "future")
	}
	if len(decoded.Details()) != 1 {
		t.Fatalf("details = %v, want one", decoded.Details())
	}
}

func TestEndStreamUnknownFields(t *testing.T) {
	t.Parallel()
	payload := []byte(`{"error":{"code":"internal","message":"m","future":true},"metadata":{"X-A":["1"]},"trailer":{}}`)
	decoded, trailer, err := decodeEndStream(payload)
	if err != nil {
		t.Fatalf("unknown fields must be ignored, got %v", err)
	}
	if decoded.Code() != connect.CodeInternal {
		t.Fatalf("code = %v, want internal", decoded.Code())
	}
	if got := trailer.Get("X-A"); got != "1" {
		t.Fatalf("trailer X-A = %q, want 1", got)
	}
}

func TestEndStreamMalformed(t *testing.T) {
	t.Parallel()
	_, _, err := decodeEndStream([]byte(`{"error":`))
	requireCode(t, err, connect.CodeInternal)

	_, _, err = decodeEndStream([]byte(`{"error":{"code":"internal","details":[{"type":"t","value":"!!"}]}}`))
	requireCode(t, err, connect.CodeInternal)

	_, _, err = decodeEndStream([]byte(`{"metadata":{"X-A":["bad\r\nvalue"]}}`))
	requireCode(t, err, connect.CodeInvalidArgument)
}

// TestEndStreamDuplicateCanonicalTrailerKey pins the fail-closed handling of a
// payload that spells one trailer name twice: keeping whichever JSON key was
// visited last would make the decoded trailer depend on map iteration order.
func TestEndStreamDuplicateCanonicalTrailerKey(t *testing.T) {
	t.Parallel()
	_, _, err := decodeEndStream([]byte(`{"metadata":{"X-A":["1"],"x-a":["2"]}}`))
	requireCode(t, err, connect.CodeInternal)
}

func TestEncodeEndStreamLimit(t *testing.T) {
	t.Parallel()
	original := connect.NewError(connect.CodeNotFound, strings.Repeat("m", 200))
	original = original.WithDetail(&connect.ErrorDetail{
		Type:  "google.rpc.RetryInfo",
		Value: make([]byte, 64),
	})
	trailer := &connect.Header{}
	trailer.Set("X-Fat", strings.Repeat("t", 200))

	full, err := encodeEndStream(original, trailer, 0)
	if err != nil {
		t.Fatal(err)
	}

	// Step one: drop details, keep message and metadata.
	stepOne, err := encodeEndStream(original, trailer, len(full)-1)
	if err != nil {
		t.Fatal(err)
	}
	decoded, gotTrailer, err := decodeEndStream(stepOne)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded.Details()) != 0 {
		t.Fatalf("details survived the first degradation: %v", decoded.Details())
	}
	if gotTrailer.Get("X-Fat") == "" {
		t.Fatal("metadata was dropped too early")
	}

	// Step two: keep the original code, drop the message and the trailer. The
	// caller branches on the code, so it must never become resource_exhausted
	// merely because the message was long.
	stepTwo, err := encodeEndStream(original, trailer, 40)
	if err != nil {
		t.Fatal(err)
	}
	decoded, gotTrailer, err = decodeEndStream(stepTwo)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Code() != connect.CodeNotFound {
		t.Fatalf("code = %v, want not_found", decoded.Code())
	}
	if decoded.Message() != "" {
		t.Fatalf("message = %q, want empty", decoded.Message())
	}
	if gotTrailer.Len() != 0 {
		t.Fatalf("trailer = %v, want empty", gotTrailer.All())
	}
}

// TestEncodeEndStreamDropsUnrepresentableTrailer pins the drop policy for the
// end payload: a trailer entry the JSON metadata form cannot carry is removed
// instead of making the peer reject the whole frame. decodeEndStream fails with
// InvalidArgument on a CR/LF value, so keeping one would replace the handler's
// code and message with a decoding error and lose every other trailer too.
func TestEncodeEndStreamDropsUnrepresentableTrailer(t *testing.T) {
	t.Parallel()
	trailer := &connect.Header{}
	trailer.Set("X-Good", "one")
	trailer.SetValues("X-Crlf", []string{"a\r\nb"})
	trailer.SetValues("Bad Name", []string{"v"})

	payload, err := encodeEndStream(connect.NewError(connect.CodeNotFound, "gone"), trailer, 0)
	if err != nil {
		t.Fatalf("encodeEndStream: %v", err)
	}
	decoded, gotTrailer, err := decodeEndStream(payload)
	if err != nil {
		t.Fatalf("decodeEndStream: %v", err)
	}
	if decoded == nil || decoded.Code() != connect.CodeNotFound || decoded.Message() != "gone" {
		t.Fatalf("decoded = %v, want not_found %q", decoded, "gone")
	}
	if got := gotTrailer.Values("X-Good"); len(got) != 1 || got[0] != "one" {
		t.Fatalf("X-Good = %v, want [one]", got)
	}
	if gotTrailer.Has("X-Crlf") || gotTrailer.Has("Bad Name") || gotTrailer.Len() != 1 {
		t.Fatalf("unrepresentable trailer entries survived: %v", gotTrailer.All())
	}
}

func TestEncodeEndStreamDegradesOversizedTrailerToSuccess(t *testing.T) {
	t.Parallel()
	trailer := &connect.Header{}
	trailer.Set("X-Fat", strings.Repeat("t", 200))
	payload, err := encodeEndStream(nil, trailer, 40)
	if err != nil {
		t.Fatal(err)
	}
	if len(payload) != 0 {
		t.Fatalf("payload = %s, want empty success", payload)
	}
}

func TestEncodeEndStreamInvalidDebugOmitted(t *testing.T) {
	t.Parallel()
	original := connect.NewError(connect.CodeInternal, "boom")
	original = original.WithDetail(&connect.ErrorDetail{
		Type:  "t",
		Value: []byte{1},
		Debug: []byte(`not json`),
	})
	payload, err := encodeEndStream(original, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(payload), "debug") {
		t.Fatalf("invalid debug survived: %s", payload)
	}
	decoded, _, err := decodeEndStream(payload)
	if err != nil {
		t.Fatal(err)
	}
	if len(decoded.Details()) != 1 {
		t.Fatalf("details = %v, want one", decoded.Details())
	}
}
