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
	"context"
	"errors"
	"os"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
)

// scrubHandlerError converts a handler error into the error a peer is allowed
// to observe. It mirrors connecthttp's scrubHandlerError so that this transport
// never leaks more than an HTTP transport would:
//
//   - a locally authored *connect.Error keeps its code, message, and details;
//   - an error that arrived from another peer becomes CodeInternal with an
//     empty message, because forwarding it would let a caller impersonate the
//     local service;
//   - context cancellation and deadline expiry keep their connect codes;
//   - anything else becomes CodeUnknown with an empty message.
//
// The original error is attached as a cause for local logging. Causes are not
// serialized, so they never reach the peer.
func scrubHandlerError(err error) *connect.Error {
	if err == nil {
		return nil
	}
	connectErr, ok := errors.AsType[*connect.Error](err)
	if ok && connectErr != nil {
		if connectErr.IsRemote() {
			return connect.NewError(connect.CodeInternal, "").WithCause(err)
		}
		return connectErr
	}
	code := connect.CodeUnknown
	switch {
	case errors.Is(err, context.Canceled):
		code = connect.CodeCanceled
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, os.ErrDeadlineExceeded):
		code = connect.CodeDeadlineExceeded
	}
	return connect.NewError(code, "").WithCause(err)
}

// connectErrorOf returns err as a *connect.Error. Errors that are already
// connect errors pass through unchanged; anything else is wrapped as
// CodeUnknown with the original text. This is only for errors this package
// authored, such as wire validation failures, whose message is safe to send.
func connectErrorOf(err error) *connect.Error {
	if err == nil {
		return nil
	}
	connectErr, ok := errors.AsType[*connect.Error](err)
	if ok && connectErr != nil {
		return connectErr
	}
	return connect.NewError(connect.CodeUnknown, err.Error())
}

// contextError converts a context error into the local *connect.Error a caller
// observes, matching connecthttp's wrapIfContextError: the connect code is set
// and the original error is kept as the cause, so errors.Is still matches.
func contextError(err error) *connect.Error {
	if err == nil {
		return nil
	}
	connectErr, ok := errors.AsType[*connect.Error](err)
	if ok && connectErr != nil {
		return connectErr
	}
	switch {
	case errors.Is(err, context.Canceled):
		return connect.NewError(connect.CodeCanceled, err.Error()).WithCause(err)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, os.ErrDeadlineExceeded):
		return connect.NewError(connect.CodeDeadlineExceeded, err.Error()).WithCause(err)
	default:
		return connectErrorOf(err)
	}
}

// errorFieldMaxBytes bounds the short copy of a handler error carried in a
// header or micro STATS field. The full message travels in the end-stream body,
// so this limit only keeps the copy from exhausting the header budget.
const errorFieldMaxBytes = 1 << 10

// truncateUTF8 cuts message to errorFieldMaxBytes without splitting a rune, and
// makes the result a legal HTTP-style header value by replacing CR, LF, and NUL
// with spaces.
//
// The short copy travels in Connect-Error-Message and in a micro STATS field,
// while the full message travels in the end-stream body. A handler message can
// contain newlines, and nats.go would silently rewrite them to spaces on the
// header path, so the header copy and the body would disagree exactly on the
// degraded path where only the header survives. Cleaning here keeps the copy
// legal and deterministic.
func truncateUTF8(message string) string {
	if len(message) > errorFieldMaxBytes {
		cut := errorFieldMaxBytes
		for cut > 0 && !utf8.RuneStart(message[cut]) {
			cut--
		}
		message = message[:cut]
	}
	if validHeaderValue(message) {
		return message
	}
	cleaned := []byte(message)
	for i, b := range cleaned {
		if b == '\r' || b == '\n' || b == 0 {
			cleaned[i] = ' '
		}
	}
	return string(cleaned)
}
