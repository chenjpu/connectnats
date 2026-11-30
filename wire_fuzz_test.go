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

import "testing"

func FuzzParseFrame(f *testing.F) {
	f.Add("msg", "1", []byte("payload"))
	f.Add("open", "1", []byte{})
	f.Add("", "", []byte{})
	f.Add("Connect-Frame", "end", []byte(`{"error":null}`))

	f.Fuzz(func(t *testing.T, key, value string, payload []byte) {
		// parseFrame must never panic, whatever the peer sends. Errors are the
		// expected outcome for almost all inputs.
		headers := map[string][]string{key: {value}}
		if frame, err := parseFrame(headers, payload); err == nil && frame == nil {
			t.Fatal("parseFrame returned nil frame and nil error")
		}
	})
}

func FuzzDecodeEndStream(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"error":{"code":"internal","message":"boom"}}`))
	f.Add([]byte(`{"error":{"code":"code_99","details":[{"type":"t","value":"AQI"}]}}`))
	f.Add([]byte(`{"metadata":{"X-A":["1"]}}`))

	f.Fuzz(func(_ *testing.T, payload []byte) {
		// Malformed input is reported as an error; it must never panic or
		// allocate unboundedly (payload is already bounded by the caller).
		_, _, _ = decodeEndStream(payload)
	})
}
