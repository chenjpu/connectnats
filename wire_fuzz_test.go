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
	"testing"

	"connectrpc.com/connect/v2"
)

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

// FuzzProtocolValidation drives the validation paths that do not have a
// dedicated parser fuzz target: inbox checks in both directions, the micro
// reply filter, the response-inbox token parser, response metadata decoding,
// and the open/ready payload policies. None of them may panic on arbitrary
// strings; an error is the expected result.
func FuzzProtocolValidation(f *testing.F) {
	f.Add("_INBOX", "_INBOX.a.b.req", "16")
	f.Add("_INBOX", "$SYS.>", "0")
	f.Add("", "", "-1")
	f.Add("acme._INBOX", "acme._INBOX.a.b.req", "2147483648")

	f.Fuzz(func(_ *testing.T, inboxPrefix, subject, value string) {
		for _, dir := range []direction{clientToServer, serverToClient} {
			_ = validateInbox(inboxPrefix, subject, dir)
		}
		_ = validateMicroReply(subject)
		_, _ = streamIDFromResponseInbox(inboxPrefix, subject)
		_ = decodeMetadata(
			map[string][]string{headerResponsePrefix + subject: {value}},
			headerResponsePrefix,
			headerRequestPrefix,
			&connect.Header{},
		)

		openHeaders := testOpenHeaders()
		openHeaders[headerProcedure] = []string{subject}
		openHeaders[headerWindow] = []string{value}
		if frame, err := parseFrame(openHeaders, nil); err == nil {
			_, _ = testOpenPolicy().validateOpen(frame, testService, testOpenSubject, testRequestInbox)
		}

		readyHeaders := readyFrameHeaders(16)
		readyHeaders[headerRequestSubject] = []string{subject}
		readyHeaders[headerWindow] = []string{value}
		if frame, err := parseFrame(readyHeaders, nil); err == nil {
			_, _ = validateReady(frame, inboxPrefix)
		}
	})
}
