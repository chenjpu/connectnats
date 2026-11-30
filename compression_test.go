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
