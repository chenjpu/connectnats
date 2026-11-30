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

import "connectrpc.com/connect/v2"

// encodingIdentity is the "no compression" coding name, shared with connect.
const encodingIdentity = "identity"

// negotiateCompression picks the request and response content codings for one
// stream. It mirrors connect's negotiateCompression
// (connecthttp/protocol.go:277), including the asymmetric rule: if the client
// compressed its request, the response uses the same coding.
//
// An unsupported request coding is fatal (Unimplemented). An accept list that
// names no coding we support is not: identity is always acceptable, so the
// response simply goes out uncompressed.
func negotiateCompression(
	sent string,
	accept []string,
	supported []string,
) (requestCoding, responseCoding string, err error) {
	requestCoding = encodingIdentity
	if sent != "" && sent != encodingIdentity {
		if !containsString(supported, sent) {
			return "", "", errorf(
				connect.CodeUnimplemented,
				"unknown compression %q: supported encodings are %v",
				sent,
				append([]string{encodingIdentity}, supported...),
			)
		}
		requestCoding = sent
	}
	responseCoding = requestCoding
	if responseCoding == encodingIdentity {
		for _, name := range accept {
			if containsString(supported, name) {
				responseCoding = name
				break
			}
		}
	}
	return requestCoding, responseCoding, nil
}
