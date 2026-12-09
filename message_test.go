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
	"bytes"
	"strings"
	"testing"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectgzip"
	"github.com/chenjpu/connectnats/internal/natstest"
)

// gzipFrames compresses data the way the wire path does, so the tests below can
// build a frame that is small on the wire but large once decoded.
func gzipFrames(t *testing.T, data []byte) []byte {
	t.Helper()
	var buffer bytes.Buffer
	writer, err := connectgzip.New().Compress(&buffer)
	if err != nil {
		t.Fatalf("open compressor: %v", err)
	}
	if _, err := writer.Write(data); err != nil {
		t.Fatalf("compress: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close compressor: %v", err)
	}
	return buffer.Bytes()
}

// TestDecompressMessageBounds pins the receive-side size rule on the one
// function every path shares. The limit applies to the decoded size, so a
// compressed frame that is tiny on the wire is rejected when it expands past
// WithReadMaxBytes; a frame exactly at the limit is accepted, because the rule
// is "larger than", not "at least". Without this test the bound is only a
// comment: the end-to-end size tests all use uncompressed payloads.
func TestDecompressMessageBounds(t *testing.T) {
	t.Parallel()
	const limit = 1024
	expandable := bytes.Repeat([]byte("x"), 64<<10)

	tests := []struct {
		name         string
		message      streamMessage
		decompressor connect.Compressor
		limit        int
		wantErr      bool
		wantCode     connect.Code
		wantText     string
		wantSize     int
	}{
		{
			name:         "compressed payload expands past the limit",
			message:      streamMessage{raw: gzipFrames(t, expandable), compressed: true},
			decompressor: connectgzip.New(),
			limit:        limit,
			wantErr:      true,
			wantCode:     connect.CodeResourceExhausted,
			wantText:     "larger than configured max",
		},
		{
			name:         "compressed payload exactly at the limit",
			message:      streamMessage{raw: gzipFrames(t, expandable[:limit]), compressed: true},
			decompressor: connectgzip.New(),
			limit:        limit,
			wantSize:     limit,
		},
		{
			name:         "uncompressed payload past the limit",
			message:      streamMessage{raw: expandable[:limit+1]},
			decompressor: connectgzip.New(),
			limit:        limit,
			wantErr:      true,
			wantCode:     connect.CodeResourceExhausted,
			wantText:     "larger than configured max",
		},
		{
			name:         "disabled limit accepts the expansion",
			message:      streamMessage{raw: gzipFrames(t, expandable), compressed: true},
			decompressor: connectgzip.New(),
			limit:        0,
			wantSize:     len(expandable),
		},
		{
			name:     "compressed frame without a decompressor",
			message:  streamMessage{raw: []byte("x"), compressed: true},
			limit:    limit,
			wantErr:  true,
			wantCode: connect.CodeInternal,
			wantText: "no decompressor",
		},
		{
			name:         "corrupt compressed payload",
			message:      streamMessage{raw: []byte("not gzip"), compressed: true},
			decompressor: connectgzip.New(),
			limit:        limit,
			wantErr:      true,
			wantCode:     connect.CodeInternal,
			wantText:     "decompress",
		},
		{
			name:     "already decoded is returned as is",
			message:  streamMessage{data: []byte("done"), size: 4, decoded: true},
			limit:    limit,
			wantSize: 4,
		},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			got, err := decompressMessage(testCase.message, testCase.decompressor, "gzip", testCase.limit)
			if !testCase.wantErr {
				if err != nil {
					t.Fatalf("decompressMessage: %v", err)
				}
				if got.size != testCase.wantSize {
					t.Errorf("decoded size = %d, want %d", got.size, testCase.wantSize)
				}
				if len(got.data) != testCase.wantSize {
					t.Errorf("decoded length = %d, want %d", len(got.data), testCase.wantSize)
				}
				return
			}
			natstest.RequireCode(t, err, testCase.wantCode)
			if !strings.Contains(err.Error(), testCase.wantText) {
				t.Errorf("error = %q, want it to contain %q", err, testCase.wantText)
			}
		})
	}
}
