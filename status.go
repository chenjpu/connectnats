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
	"encoding/base64"
	"encoding/json"

	"connectrpc.com/connect/v2"
)

// wireEndStream is the payload of an end frame. The shape is connect's
// end-stream message (connecthttp/protocol_connect.go:1323), not a format of
// our own: code and trailer travel together so a stream needs no trailer frame.
type wireEndStream struct {
	Error    *wireError          `json:"error,omitempty"`
	Metadata map[string][]string `json:"metadata,omitempty"`
}

// wireError is connect's wire error. connect.Code marshals as its lowercase
// token and tolerates unknown tokens by decoding to zero, which the decoder
// maps to CodeUnknown.
type wireError struct {
	Code    connect.Code `json:"code,omitempty"`
	Message string       `json:"message,omitempty"`
	Details []wireDetail `json:"details,omitempty"`
}

// wireDetail is connect's wire error detail. Value is unpadded standard base64;
// Debug is a JSON value, not base64.
type wireDetail struct {
	Type  string          `json:"type"`
	Value string          `json:"value"`
	Debug json.RawMessage `json:"debug,omitempty"`
}

// encodeEndStream serializes the end payload. A nil error with no trailer is
// encoded as an empty payload, the cheapest way to say "success".
//
// If limit is positive and the payload exceeds it, the error degrades in two
// steps (protocol.md §7.2): drop details, then drop the trailer and the message
// while keeping the original code. The code is what callers branch on, so it
// survives every step; only the trailer and message are sacrificed. Dropping
// the trailer is the one case where a trailer can be lost.
func encodeEndStream(err *connect.Error, trailer *connect.Header, limit int) ([]byte, error) {
	message := wireEndStream{}
	if err != nil {
		message.Error = newWireError(err)
	}
	if trailer != nil && trailer.Len() > 0 {
		message.Metadata = metadataToMap(trailer)
	}
	if message.Error == nil && len(message.Metadata) == 0 {
		return nil, nil
	}
	payload, marshalErr := json.Marshal(message)
	if marshalErr != nil {
		return nil, errorf(connect.CodeInternal, "marshal end stream: %v", marshalErr)
	}
	if limit <= 0 || len(payload) <= limit {
		return payload, nil
	}
	if message.Error != nil && len(message.Error.Details) > 0 {
		message.Error.Details = nil
		payload, marshalErr = json.Marshal(message)
		if marshalErr != nil {
			return nil, errorf(connect.CodeInternal, "marshal end stream: %v", marshalErr)
		}
		if len(payload) <= limit {
			return payload, nil
		}
	}
	// Step two: keep the code, drop every optional field. A success payload has
	// nothing left to send, so an oversized trailer simply disappears. A code
	// token is small enough for any usable max_payload; if the configured limit
	// is smaller still, the caller's publish fails and reports the limit.
	message.Metadata = nil
	if message.Error == nil {
		return nil, nil
	}
	message.Error.Details = nil
	message.Error.Message = ""
	payload, marshalErr = json.Marshal(message)
	if marshalErr != nil {
		return nil, errorf(connect.CodeInternal, "marshal end stream: %v", marshalErr)
	}
	return payload, nil
}

// minimalEndPayload returns the smallest end payload that still carries the
// verdict: an empty payload for success, or the original code with no message,
// details, or metadata. The publish paths use it when nats.go rejects the sized
// payload because it counts the serialized headers too.
func minimalEndPayload(err *connect.Error) []byte {
	payload, encodeErr := encodeEndStream(err, nil, 1)
	if encodeErr != nil {
		return []byte(`{"error":{"code":"internal"}}`)
	}
	return payload
}

// decodeEndStream parses an end payload. An empty payload means a clean
// termination with no trailer. Errors decoded from the payload are marked
// remote, so a client's interceptors cannot mistake a peer's message for a
// locally authored one.
func decodeEndStream(payload []byte) (*connect.Error, *connect.Header, error) {
	if len(payload) == 0 {
		return nil, nil, nil
	}
	var message wireEndStream
	if err := json.Unmarshal(payload, &message); err != nil {
		return nil, nil, errorf(connect.CodeInternal, "malformed end stream: %v", err)
	}
	trailer := &connect.Header{}
	seen := make(map[string]struct{}, len(message.Metadata))
	for key, values := range message.Metadata {
		// Trailer keys follow the same rule as metadata keys: a name that
		// cannot be canonicalized is dropped instead of landing in
		// CallInfo.ResponseTrailer. The unary path filters through
		// applyTrailers, so both directions now agree.
		name, ok := canonicalHeaderName(key)
		if !ok {
			continue
		}
		// Two spellings of one name would make the result depend on JSON map
		// iteration order: SetValues would keep whichever came last. Reject the
		// frame instead of silently choosing, since a sender that emits both
		// does not agree with itself about the trailer.
		if _, duplicate := seen[name]; duplicate {
			return nil, nil, errorf(
				connect.CodeInternal,
				"end metadata has more than one entry for %q",
				name,
			)
		}
		seen[name] = struct{}{}
		for _, value := range values {
			if !validHeaderValue(value) {
				return nil, nil, errorf(
					connect.CodeInvalidArgument,
					"end metadata %q contains CR, LF, or NUL",
					name,
				)
			}
		}
		trailer.SetValues(name, values)
	}
	if message.Error == nil {
		return nil, trailer, nil
	}
	code := message.Error.Code
	if code < connect.CodeCanceled || code > connect.CodeUnauthenticated {
		// Unknown or malformed code: keep the rest, degrade the code. A newer
		// peer may know a code this version does not (protocol.md §7.2).
		code = connect.CodeUnknown
	}
	decoded := connect.NewError(code, message.Error.Message).WithRemote()
	for _, detail := range message.Error.Details {
		value, err := connect.DecodeBinaryHeader(detail.Value)
		if err != nil {
			return nil, nil, errorf(
				connect.CodeInternal,
				"end stream detail %q: %v",
				detail.Type,
				err,
			)
		}
		decoded = decoded.WithDetail(&connect.ErrorDetail{
			Type:  detail.Type,
			Value: value,
			Debug: detail.Debug,
		})
	}
	return decoded, trailer, nil
}

// newWireError converts a scrubbed error into its wire form.
func newWireError(err *connect.Error) *wireError {
	wire := &wireError{
		Code:    err.Code(),
		Message: err.Message(),
	}
	details := err.Details()
	if len(details) == 0 {
		return wire
	}
	wire.Details = make([]wireDetail, 0, len(details))
	for _, detail := range details {
		wire.Details = append(wire.Details, wireDetail{
			Type:  detail.Type,
			Value: base64.RawStdEncoding.EncodeToString(detail.Value),
			// Debug is arbitrary JSON. Regenerating it from Value is the
			// codec's job and belongs to the caller, so an invalid value is
			// simply omitted rather than emitted as a broken JSON fragment.
			Debug: validJSONOrNil(detail.Debug),
		})
	}
	return wire
}

func validJSONOrNil(raw []byte) json.RawMessage {
	if len(raw) == 0 || !json.Valid(raw) {
		return nil
	}
	return json.RawMessage(raw)
}

// metadataToMap snapshots a header for the end payload. connect.Header keys are
// already canonical. An entry the JSON metadata form cannot carry is dropped: a
// key that is not a valid header name, or a value containing CR, LF, or NUL.
// decodeEndStream rejects such a value with InvalidArgument, so keeping one
// would make the peer discard the whole end frame, including the handler's code
// and message.
func metadataToMap(header *connect.Header) map[string][]string {
	out := make(map[string][]string, header.Len())
	for key, values := range header.All() {
		name, reason := trailerDropReason(key, values)
		if reason != "" {
			continue
		}
		copied := make([]string, len(values))
		copy(copied, values)
		out[name] = copied
	}
	return out
}

// trailerDropReason reports why one trailer entry cannot ride in the end payload,
// or "" when it can. The returned name is the canonical form.
func trailerDropReason(key string, values []string) (string, string) {
	name, ok := canonicalHeaderName(key)
	if !ok {
		return key, "not a valid header name"
	}
	for _, value := range values {
		if !validHeaderValue(value) {
			return name, "value contains CR, LF, or NUL"
		}
	}
	return name, ""
}

// droppedTrailer names one end-payload entry that the wire cannot carry.
type droppedTrailer struct {
	name   string
	reason string
}

// representableTrailer returns a copy of trailer with the entries the end
// payload cannot carry removed, together with those entries, so the caller can
// log each drop outside its lock. It returns trailer itself when nothing has to
// be dropped. The encoder drops the same entries silently as a backstop.
func representableTrailer(trailer *connect.Header) (*connect.Header, []droppedTrailer) {
	if trailer == nil || trailer.Len() == 0 {
		return trailer, nil
	}
	clean := &connect.Header{}
	var dropped []droppedTrailer
	for key, values := range trailer.All() {
		name, reason := trailerDropReason(key, values)
		if reason != "" {
			dropped = append(dropped, droppedTrailer{name: name, reason: reason})
			continue
		}
		clean.SetValues(name, values)
	}
	if len(dropped) == 0 {
		return trailer, nil
	}
	return clean, dropped
}
