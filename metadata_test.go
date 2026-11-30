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
	"testing"

	"connectrpc.com/connect/v2"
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
