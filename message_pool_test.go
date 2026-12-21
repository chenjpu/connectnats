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
	"testing"
)

// TestReleaseEncodeBufferResets pins the part of the pool contract the unary
// and frame-stream send paths rely on: a released buffer holds no bytes, so the
// next owner can marshal into it without a prefix of the previous message. The
// reset is observed on the buffer itself, so the test does not depend on
// sync.Pool handing the same object back. It is deliberately not parallel: the
// released buffer is back in the shared pool, and another goroutine owning it
// would make the length read a race.
func TestReleaseEncodeBufferResets(t *testing.T) {
	buffer := acquireEncodeBuffer()
	buffer.WriteString("previous payload")
	releaseEncodeBuffer(buffer)
	if buffer.Len() != 0 {
		t.Fatalf("released buffer still holds %d bytes", buffer.Len())
	}
}

// TestReleaseUnmarshalReaderResets pins the same contract for the reader passed
// to Codec.UnmarshalRead: releasing clears it so a later reader cannot observe
// bytes from a previous message. Like the encode-buffer test, it is deliberately
// not parallel because the released reader returns to the shared pool.
func TestReleaseUnmarshalReaderResets(t *testing.T) {
	reader := acquireUnmarshalReader([]byte("previous payload"))
	if reader.Len() != len("previous payload") {
		t.Fatalf("acquired reader holds %d bytes, want %d", reader.Len(), len("previous payload"))
	}
	releaseUnmarshalReader(reader)
	if reader.Len() != 0 {
		t.Fatalf("released reader still holds %d bytes", reader.Len())
	}
}

// TestEncodeBufferKeepable pins the pool ceiling at its boundary. A buffer at
// the cap is kept; one byte over is dropped. The distinction is what stops a
// single large message from pinning its backing array on every P.
func TestEncodeBufferKeepable(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		cap  int
		want bool
	}{
		{name: "empty", cap: 0, want: true},
		{name: "at the cap", cap: encodeBufferPoolMax, want: true},
		{name: "one byte over the cap", cap: encodeBufferPoolMax + 1, want: false},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			// NewBuffer with an explicit capacity keeps Cap exact; Grow rounds
			// the allocation up, which would blur the boundary.
			buffer := bytes.NewBuffer(make([]byte, 0, testCase.cap))
			if got := encodeBufferKeepable(buffer); got != testCase.want {
				t.Fatalf("encodeBufferKeepable(cap %d) = %t, want %t", testCase.cap, got, testCase.want)
			}
		})
	}
}
