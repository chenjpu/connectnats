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
	"time"

	"connectrpc.com/connect/v2"
)

// parseRequestEncoding validates the codec and compression headers that both
// wire shapes carry. The single-message form and the framed form must agree on
// these before either looks at anything shape-specific: a request the other
// form rejects must not be accepted just because it arrived as one NATS message
// instead of a frame.
//
// window, has-message, and the payload compression flag are frame shape and are
// validated by the framed caller; the single-message form has none of them.
func parseRequestEncoding(
	header map[string][]string,
	codecs, encodings []string,
) (codec, contentCoding string, acceptEncoding []string, err error) {
	codec, ok, err := headerSingle(header, headerCodec)
	if err != nil {
		return "", "", nil, err
	}
	if !ok {
		return "", "", nil, errorf(
			connect.CodeInvalidArgument,
			"missing required header %s",
			headerCodec,
		)
	}
	if !containsString(codecs, codec) {
		return "", "", nil, errorf(
			connect.CodeUnimplemented,
			"unknown codec %q: supported codecs are %v",
			codec,
			codecs,
		)
	}
	contentCoding, ok, err = headerSingle(header, headerContentEncoding)
	if err != nil {
		return "", "", nil, err
	}
	if !ok {
		contentCoding = encodingIdentity
	}
	if contentCoding != encodingIdentity && !containsString(encodings, contentCoding) {
		return "", "", nil, errorf(
			connect.CodeUnimplemented,
			"unknown compression %q: supported encodings are %v",
			contentCoding,
			append([]string{encodingIdentity}, encodings...),
		)
	}
	acceptEncoding, err = headerList(header)
	if err != nil {
		return "", "", nil, err
	}
	return codec, contentCoding, acceptEncoding, nil
}

// parseTimeoutHeader decodes Connect-Timeout-Ms and applies the shared bound.
// A value that is not a decimal integer is InvalidArgument for both forms: the
// header is peer input, so the client's mistake must not be reported as an
// internal error. A repeated header is a protocol violation instead, and keeps
// the Internal error every other scalar header reports. Zero and absent both
// mean "no deadline".
func parseTimeoutHeader(header map[string][]string) (time.Duration, error) {
	value, ok, err := headerSingle(header, headerTimeoutMs)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, nil
	}
	millis, parseErr := parseDecimal(value)
	if parseErr != nil {
		return 0, errorf(
			connect.CodeInvalidArgument,
			"%s must be a decimal integer",
			headerTimeoutMs,
		)
	}
	if millis == 0 {
		return 0, nil
	}
	if millis > maxTimeoutMillis {
		return 0, errorf(
			connect.CodeInvalidArgument,
			"%s %d exceeds the implementation limit %d",
			headerTimeoutMs,
			millis,
			maxTimeoutMillis,
		)
	}
	return time.Duration(millis) * time.Millisecond, nil
}
