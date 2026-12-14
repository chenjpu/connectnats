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
	"errors"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
)

const (
	// headerErrorCode and headerErrorMessage carry the terminal status of a
	// single-message unary response. A successful response omits both.
	headerErrorCode    = "Connect-Error-Code"
	headerErrorMessage = "Connect-Error-Message"
	// headerTrailerPrefix marks trailer metadata of a single-message unary
	// response.
	headerTrailerPrefix = "Connect-Trailer-"
)

// connectCodeNames maps the textual code carried in Connect-Error-Code back to
// connect.Code. connect.Code has no parser, so the table is kept here and kept
// in sync with the codes the transport can produce.
var connectCodeNames = map[string]connect.Code{
	"canceled":            connect.CodeCanceled,
	"unknown":             connect.CodeUnknown,
	"invalid_argument":    connect.CodeInvalidArgument,
	"deadline_exceeded":   connect.CodeDeadlineExceeded,
	"not_found":           connect.CodeNotFound,
	"already_exists":      connect.CodeAlreadyExists,
	"permission_denied":   connect.CodePermissionDenied,
	"resource_exhausted":  connect.CodeResourceExhausted,
	"failed_precondition": connect.CodeFailedPrecondition,
	"aborted":             connect.CodeAborted,
	"out_of_range":        connect.CodeOutOfRange,
	"unimplemented":       connect.CodeUnimplemented,
	"internal":            connect.CodeInternal,
	"unavailable":         connect.CodeUnavailable,
	"data_loss":           connect.CodeDataLoss,
	"unauthenticated":     connect.CodeUnauthenticated,
}

// parseConnectCode maps a textual code from the wire to connect.Code. An
// unknown name degrades to Unknown rather than failing the call, so a newer
// peer can introduce a code without breaking this one.
func parseConnectCode(name string) connect.Code {
	if code, ok := connectCodeNames[name]; ok {
		return code
	}
	return connect.CodeUnknown
}

// singleHeaderValue returns the only value of key, or "" when the key is absent
// or repeated. A repeated value therefore reads as absent, so this helper is
// only for headers where absent means "use the default" and the default still
// validates: the single-message request headers. A scalar response header that
// chooses between success and failure must go through headerSingle or
// headerBool instead, or a peer that repeats the header could turn its error
// response into a successful one (ADR-074).
func singleHeaderValue(headers map[string][]string, key string) string {
	if values := headers[key]; len(values) == 1 {
		return values[0]
	}
	return ""
}

// mapPublishError converts a nats.Conn publish failure into a connect error.
func mapPublishError(err error) error {
	switch {
	case errors.Is(err, nats.ErrMaxPayload):
		return errorf(connect.CodeResourceExhausted, "message exceeds the NATS maximum payload").WithCause(err)
	case errors.Is(err, nats.ErrHeadersNotSupported):
		return errorf(connect.CodeUnimplemented, "the NATS server does not support headers").WithCause(err)
	case errors.Is(err, nats.ErrConnectionClosed), errors.Is(err, nats.ErrConnectionDraining):
		return errorf(connect.CodeUnavailable, "NATS connection closed").WithCause(err)
	default:
		return errorf(connect.CodeUnavailable, "publish message: %v", err).WithCause(err)
	}
}
