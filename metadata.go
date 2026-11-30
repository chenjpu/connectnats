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
	"strings"

	"connectrpc.com/connect/v2"
)

// decodeMetadata copies user metadata out of frame headers into dst.
//
// wanted is the prefix for this direction (Connect-Req- on the request inbox,
// Connect-Res- on the response inbox) and unwanted is the other one. Metadata
// that arrives on the wrong direction is a protocol error: it can only mean the
// implementation wired request and response headers backwards.
//
// Unparsable header names are dropped rather than failing the call
// (protocol.md §6.1).
func decodeMetadata(headers map[string][]string, wanted, unwanted string, dst *connect.Header) error {
	for key, values := range headers {
		switch {
		case strings.HasPrefix(key, wanted):
			name, ok := canonicalHeaderName(key[len(wanted):])
			if !ok {
				continue
			}
			for _, value := range values {
				if !validHeaderValue(value) {
					return errorf(
						connect.CodeInvalidArgument,
						"metadata %q contains CR, LF, or NUL",
						name,
					)
				}
			}
			for _, value := range values {
				dst.Add(name, value)
			}
		case strings.HasPrefix(key, unwanted):
			return errorf(
				connect.CodeInternal,
				"frame carries %q metadata in the wrong direction",
				key,
			)
		}
	}
	return nil
}

// encodeMetadata writes src into dst under prefix. It rejects values that
// cannot be represented in a header, which is the caller's fault, so the error
// is InvalidArgument.
func encodeMetadata(src *connect.Header, prefix string, dst map[string][]string) error {
	if src == nil || src.Len() == 0 {
		return nil
	}
	for key, values := range src.All() {
		canonical, ok := canonicalHeaderName(key)
		if !ok {
			return errorf(connect.CodeInvalidArgument, "metadata name %q is not a valid header name", key)
		}
		for _, value := range values {
			if !validHeaderValue(value) {
				return errorf(
					connect.CodeInvalidArgument,
					"metadata %q contains CR, LF, or NUL",
					canonical,
				)
			}
		}
		value := make([]string, len(values))
		copy(value, values)
		dst[prefix+canonical] = value
	}
	return nil
}
