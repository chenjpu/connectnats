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
	"fmt"
	"net/textproto"
	"strconv"
	"strings"

	"connectrpc.com/connect/v2"
)

// Reserved protocol headers (protocol.md §5.1). Every name is written in
// canonical form here; frames are canonicalized before they are read, so these
// constants can be used as map keys directly.
const (
	headerFrame           = "Connect-Frame"
	headerProtocolVersion = "Connect-Protocol-Version"
	headerStream          = "Connect-Stream"
	headerProcedure       = "Connect-Procedure"
	headerStreamType      = "Connect-Stream-Type"
	headerCodec           = "Connect-Codec"
	headerContentEncoding = "Connect-Content-Encoding"
	headerAcceptEncoding  = "Connect-Accept-Encoding"
	headerCompressed      = "Connect-Compressed"
	headerTimeoutMs       = "Connect-Timeout-Ms"
	headerHasMessage      = "Connect-Has-Message"
	headerRequestSubject  = "Connect-Request-Subject"
	headerWindow          = "Connect-Window"
	headerSeq             = "Connect-Seq"
	headerConsumed        = "Connect-Consumed"

	headerRequestPrefix  = "Connect-Req-"
	headerResponsePrefix = "Connect-Res-"
)

// protocolVersion is the only Connect-over-NATS wire version this package
// speaks. It covers both unary calls, which use a single request and a single
// response message, and streaming calls, which use open/ready frames and a
// server-owned request inbox. Version 1.0.0 freezes this shape.
const protocolVersion = 1

// Shared one-element header values. Every value slice this package writes is
// read-only: nats.go serializes a header synchronously and only reads the
// strings, and a frame's header map is handed to one publish at a time. Reusing
// these slices removes one allocation per constant-valued header.
var (
	headerValueTrue      = []string{"1"}
	protocolVersionValue = []string{strconv.FormatInt(protocolVersion, 10)}
)

// errorf builds a *connect.Error with a formatted message. Wire-layer code
// never wraps a cause: the peer only ever sees code and message.
func errorf(code connect.Code, format string, args ...any) *connect.Error {
	return connect.NewError(code, fmt.Sprintf(format, args...))
}

// canonicalizeHeaders validates every key and canonicalizes the ones that need
// it. It rejects invalid header names and distinct keys that collide after
// canonicalization: both indicate a broken peer, so they map to CodeInternal.
//
// When every key is already canonical, the input map is returned as-is: a
// received NATS message is a fresh map that the connection never reuses or
// mutates, and every frame this package writes uses canonical names, so the
// copy would be pure garbage. Treat the result as read-only; it may alias the
// caller's map.
func canonicalizeHeaders(headers map[string][]string) (map[string][]string, error) {
	canonical, _, _, err := canonicalizeHeadersWithResponseMetadata(headers)
	return canonical, err
}

// canonicalizeHeadersWithResponseMetadata is canonicalizeHeaders plus the
// presence and byte size of response metadata (Connect-Res-*) in the canonical
// result. Counting the entries in the same traversal that validates the keys
// keeps parseFrame from walking every message header a second time on the
// client reader path. Keys count even when the metadata name is unparsable, so
// junk keys cannot dodge the header budget.
func canonicalizeHeadersWithResponseMetadata(headers map[string][]string) (map[string][]string, bool, int, error) {
	alreadyCanonical := true
	present := false
	size := 0
	for key, values := range headers {
		if !validHeaderName(key) {
			return nil, false, 0, errorf(connect.CodeInternal, "invalid header name %q", key)
		}
		if textproto.CanonicalMIMEHeaderKey(key) != key {
			alreadyCanonical = false
			break
		}
		if strings.HasPrefix(key, headerResponsePrefix) {
			present = true
			size += len(key)
			for _, value := range values {
				size += len(value)
			}
		}
	}
	if alreadyCanonical {
		return headers, present, size, nil
	}
	out := make(map[string][]string, len(headers))
	present = false
	size = 0
	for key, values := range headers {
		if !validHeaderName(key) {
			return nil, false, 0, errorf(connect.CodeInternal, "invalid header name %q", key)
		}
		canonical := textproto.CanonicalMIMEHeaderKey(key)
		if _, duplicate := out[canonical]; duplicate {
			return nil, false, 0, errorf(
				connect.CodeInternal,
				"duplicate header %q after canonicalization",
				canonical,
			)
		}
		out[canonical] = values
		if strings.HasPrefix(canonical, headerResponsePrefix) {
			present = true
			size += len(canonical)
			for _, value := range values {
				size += len(value)
			}
		}
	}
	return out, present, size, nil
}

// canonicalHeaderName validates key and returns its canonical form. It reports
// false for names that cannot be canonicalized (non-token bytes), which the
// caller drops rather than fails on.
func canonicalHeaderName(key string) (string, bool) {
	if !validHeaderName(key) {
		return "", false
	}
	canonical := textproto.CanonicalMIMEHeaderKey(key)
	if canonical == key {
		return key, true
	}
	// CanonicalMIMEHeaderKey returns the input untouched when it cannot
	// canonicalize it; validHeaderName already ruled that out, so a mismatch
	// here means the input was not canonical.
	return canonical, true
}

// validHeaderName reports whether key is a non-empty RFC 7230 token.
func validHeaderName(key string) bool {
	if key == "" {
		return false
	}
	for i := 0; i < len(key); i++ {
		if !isTokenByte(key[i]) {
			return false
		}
	}
	return true
}

func isTokenByte(b byte) bool {
	switch {
	case b >= 'a' && b <= 'z', b >= 'A' && b <= 'Z', b >= '0' && b <= '9':
		return true
	}
	switch b {
	case '!', '#', '$', '%', '&', '\'', '*', '+', '-', '.', '^', '_', '`', '|', '~':
		return true
	}
	return false
}

// validHeaderValue reports whether value can be carried in an HTTP-style
// header: no CR, LF, or NUL.
func validHeaderValue(value string) bool {
	return !strings.ContainsAny(value, "\r\n\x00")
}

// headerBytes is the total size of a header block: every key and every value,
// across all values. It ignores line separators and the status line, which add
// a small constant per message.
func headerBytes(headers map[string][]string) int {
	total := 0
	for key, values := range headers {
		total += len(key)
		for _, value := range values {
			total += len(value)
		}
	}
	return total
}

// checkHeaderBytes fails when headers exceed limit, the per-frame header budget
// (WithHeaderMaxBytes). A zero limit disables the check.
func checkHeaderBytes(headers map[string][]string, limit int) error {
	if limit <= 0 {
		return nil
	}
	if total := headerBytes(headers); total > limit {
		return errorf(
			connect.CodeResourceExhausted,
			"frame headers are %d bytes, larger than the configured max %d",
			total,
			limit,
		)
	}
	return nil
}

// headerSingle returns the only value for key. A scalar protocol header that
// appears more than once is a protocol error.
func headerSingle(headers map[string][]string, key string) (string, bool, error) {
	values := headers[key]
	switch len(values) {
	case 0:
		return "", false, nil
	case 1:
		return values[0], true, nil
	default:
		return "", false, errorf(
			connect.CodeInternal,
			"header %q must appear at most once, got %d values",
			key,
			len(values),
		)
	}
}

// headerInt parses a decimal protocol header. Signs, whitespace, leading zeros,
// and values outside int64 are rejected: they have no meaning on the wire and
// accepting them would let two encodings of the same number disagree.
func headerInt(headers map[string][]string, key string) (int64, bool, error) {
	value, ok, err := headerSingle(headers, key)
	if err != nil || !ok {
		return 0, ok, err
	}
	parsed, parseErr := parseDecimal(value)
	if parseErr != nil {
		return 0, true, errorf(connect.CodeInternal, "header %q: %v", key, parseErr)
	}
	return parsed, true, nil
}

func parseDecimal(value string) (int64, error) {
	if value == "" {
		return 0, errBadDecimal("empty")
	}
	if len(value) > 1 && value[0] == '0' {
		return 0, errBadDecimal("leading zero")
	}
	for i := 0; i < len(value); i++ {
		if value[i] < '0' || value[i] > '9' {
			return 0, errBadDecimal("not a decimal integer")
		}
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return 0, errBadDecimal("out of range")
	}
	return parsed, nil
}

type errBadDecimal string

func (e errBadDecimal) Error() string { return string(e) }

// headerBool parses a protocol boolean. Only "0" and "1" are accepted.
func headerBool(headers map[string][]string, key string) (bool, bool, error) {
	value, ok, err := headerSingle(headers, key)
	if err != nil || !ok {
		return false, ok, err
	}
	switch value {
	case "0":
		return false, true, nil
	case "1":
		return true, true, nil
	default:
		return false, true, errorf(connect.CodeInternal, "header %q: want 0 or 1, got %q", key, value)
	}
}

// headerList parses the Connect-Accept-Encoding token list. Elements are
// separated by commas, the optional whitespace around an element is dropped,
// and empty elements are ignored. Every remaining element must be a run of
// token bytes, the same rule headerListValue applies when it writes the list:
// otherwise a control character, a NUL, or an inner space from this side's own
// registration could never be read back by the peer.
func headerList(headers map[string][]string) ([]string, error) {
	values := headers[headerAcceptEncoding]
	if len(values) == 0 {
		return nil, nil
	}
	var list []string
	for _, value := range values {
		for {
			var raw string
			raw, value, _ = strings.Cut(value, ",")
			element := strings.Trim(raw, " \t")
			if element != "" {
				if !validListElement(element) {
					return nil, errorf(connect.CodeInternal, "header %q: element %q is not a token", headerAcceptEncoding, element)
				}
				list = append(list, element)
			}
			if value == "" {
				break
			}
		}
	}
	return list, nil
}

// validListElement reports whether element is one token: the only shape the
// Connect-Accept-Encoding list admits. It rejects empty strings as well, so a
// caller can test a registered name before it becomes a header value.
func validListElement(element string) bool {
	if element == "" {
		return false
	}
	for i := 0; i < len(element); i++ {
		if !isTokenByte(element[i]) {
			return false
		}
	}
	return true
}

// setHeader stores a single canonical key/value pair.
func setHeader(headers map[string][]string, key, value string) {
	canonical, ok := canonicalHeaderName(key)
	if !ok {
		// Programmer error: every key written by this package is a constant.
		panic("connectnats: invalid reserved header name " + key)
	}
	headers[canonical] = []string{value}
}

// setHeaderValue stores an already-canonical reserved header name with a
// pre-built value slice. The caller must pass a slice that is never modified;
// see the shared value block above.
func setHeaderValue(headers map[string][]string, key string, values []string) {
	headers[key] = values
}

// setHeaderInt stores a decimal value.
func setHeaderInt(headers map[string][]string, key string, value int64) {
	setHeader(headers, key, strconv.FormatInt(value, 10))
}

// setHeaderBool stores "1" for true and removes the key for false, so the
// zero value of a header map and `Connect-X: 0` are indistinguishable on
// decode. Optional booleans stay absent unless they are set.
func setHeaderBool(headers map[string][]string, key string, value bool) {
	if !value {
		delete(headers, key)
		return
	}
	setHeaderValue(headers, key, headerValueTrue)
}

// setHeaderList stores the Connect-Accept-Encoding token list, dropping empties.
func setHeaderList(headers map[string][]string, values []string) {
	joined, ok := headerListValue(values)
	if !ok {
		delete(headers, headerAcceptEncoding)
		return
	}
	setHeader(headers, headerAcceptEncoding, joined)
}

// headerListValue trims values, drops empties, and joins what remains with a
// comma. It reports false when nothing remains or when an element is not a
// token, so an invalid registration can never produce a list the peer rejects.
// Build-time callers use it to produce the shared header value; setHeaderList is
// the per-call form.
func headerListValue(values []string) (string, bool) {
	cleaned := make([]string, 0, len(values))
	for _, value := range values {
		element := strings.Trim(value, " \t")
		if element == "" {
			continue
		}
		if !validListElement(element) {
			return "", false
		}
		cleaned = append(cleaned, element)
	}
	if len(cleaned) == 0 {
		return "", false
	}
	return strings.Join(cleaned, ","), true
}
