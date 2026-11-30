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

// These benchmarks are the baseline for the M8 regression comparison. The wire
// layer runs once per frame, so allocating here is allocating per message.

func BenchmarkParseFrame(b *testing.B) {
	headers := testOpenHeaders()
	payload := []byte("request")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := parseFrame(headers, payload); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkValidateOpen(b *testing.B) {
	headers := testOpenHeaders()
	f, err := parseFrame(headers, []byte("request"))
	if err != nil {
		b.Fatal(err)
	}
	policy := testOpenPolicy()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := policy.validateOpen(f, testService, testOpenSubject, testResponseInbox); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkEncodeEndStream(b *testing.B) {
	trailer := &connect.Header{}
	trailer.Set("X-Trace-Id", "abc123")
	err := connect.NewError(connect.CodeNotFound, "user 42")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, encodeErr := encodeEndStream(err, trailer, 0); encodeErr != nil {
			b.Fatal(encodeErr)
		}
	}
}

func BenchmarkDecodeEndStream(b *testing.B) {
	payload, err := encodeEndStream(
		connect.NewError(connect.CodeNotFound, "user 42"),
		&connect.Header{},
		0,
	)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, decodeErr := decodeEndStream(payload); decodeErr != nil {
			b.Fatal(decodeErr)
		}
	}
}

func BenchmarkSubjectForProcedure(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := subjectForProcedure("connect.rpc", testProcedure); err != nil {
			b.Fatal(err)
		}
	}
}
