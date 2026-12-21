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
	"math"
	"time"

	"connectrpc.com/connect/v2"
)

const (
	// maxFrameWindow is the largest Connect-Window this implementation accepts.
	// The wire value is a decimal int64, but every receive window is stored in
	// an int and queue capacities are derived from it, so a larger value either
	// exhausts memory (64-bit) or wraps negative (32-bit). The bound only
	// prevents those failures; it is not an operating recommendation.
	maxFrameWindow = math.MaxInt32
	// maxTimeoutMillis bounds Connect-Timeout-Ms so its conversion to
	// time.Duration cannot overflow: millis * time.Millisecond must fit in an
	// int64. It is roughly 292 years, far above any useful call deadline.
	maxTimeoutMillis int64 = math.MaxInt64 / int64(time.Millisecond)
)

// frameKind identifies a Connect-Frame value. It is a compact enum so frame
// stays in the same allocation size class as before the cached response
// metadata fields were added; String returns the wire name.
type frameKind uint8

const (
	frameOpen frameKind = iota + 1
	frameReady
	frameHeaders
	frameMsg
	frameCloseSend
	frameEnd
	frameCancel
	frameCredit
	framePing
)

// String returns the wire name of k.
func (k frameKind) String() string {
	switch k {
	case frameOpen:
		return "open"
	case frameReady:
		return "ready"
	case frameHeaders:
		return "headers"
	case frameMsg:
		return "msg"
	case frameCloseSend:
		return "close-send"
	case frameEnd:
		return "end"
	case frameCancel:
		return "cancel"
	case frameCredit:
		return "credit"
	case framePing:
		return "ping"
	default:
		return "unknown"
	}
}

// knownFrameKinds is the closed set of v1 frame names. Adding a name is a
// breaking change: v1 receivers must treat unknown names as internal errors
// (protocol.md §13).
var knownFrameKinds = map[string]frameKind{
	"open":       frameOpen,
	"ready":      frameReady,
	"headers":    frameHeaders,
	"msg":        frameMsg,
	"close-send": frameCloseSend,
	"end":        frameEnd,
	"cancel":     frameCancel,
	"credit":     frameCredit,
	"ping":       framePing,
}

// frame is one NATS message understood as a protocol frame.
type frame struct {
	kind frameKind
	// responseMetaPresent and responseMetaBytes are filled by parseFrame's
	// canonicalization pass, so the client reader can apply the response
	// metadata budget and the "only before the first message" rule without a
	// second traversal of every message header. The field order keeps the
	// struct at 48 bytes, the BenchmarkParseFrame allocation budget.
	responseMetaPresent bool
	header              map[string][]string
	payload             []byte
	responseMetaBytes   int
}

// parseFrame validates the framing of a received message: the headers must be
// canonicalizable, Connect-Frame must be present exactly once, and its value
// must be a known frame name. Frame-specific headers are validated by the
// caller so that each failure can carry the code the protocol prescribes.
func parseFrame(raw map[string][]string, payload []byte) (*frame, error) {
	parsed := new(frame)
	if err := parseFrameInto(parsed, raw, payload); err != nil {
		return nil, err
	}
	return parsed, nil
}

// parseFrameInto fills f with the validated frame. Production callers pass a
// stack frame so parsing a received message does not allocate.
func parseFrameInto(f *frame, raw map[string][]string, payload []byte) error {
	header, responseMetaPresent, responseMetaBytes, err := canonicalizeHeadersWithResponseMetadata(raw)
	if err != nil {
		return err
	}
	kindName, ok, err := headerSingle(header, headerFrame)
	if err != nil {
		return err
	}
	if !ok {
		return errorf(connect.CodeInternal, "missing %s header", headerFrame)
	}
	kind, known := knownFrameKinds[kindName]
	if !known {
		return errorf(connect.CodeInternal, "unknown frame %q", kindName)
	}
	*f = frame{
		kind:                kind,
		header:              header,
		payload:             payload,
		responseMetaPresent: responseMetaPresent,
		responseMetaBytes:   responseMetaBytes,
	}
	return nil
}

// string reads a single-valued string header.
func (f *frame) string(key string) (string, bool, error) {
	return headerSingle(f.header, key)
}

// mustString reads a required single-valued string header.
func (f *frame) mustString(key string) (string, error) {
	value, ok, err := headerSingle(f.header, key)
	if err != nil {
		return "", err
	}
	if !ok {
		return "", errorf(connect.CodeInternal, "frame %s: missing %s header", f.kind, key)
	}
	return value, nil
}

// int64 reads an optional decimal header.
func (f *frame) int64(key string) (int64, bool, error) {
	return headerInt(f.header, key)
}

// boolean reads an optional boolean header.
func (f *frame) boolean(key string) (bool, bool, error) {
	return headerBool(f.header, key)
}

// frameKindValues holds the pre-built Connect-Frame value of every wire frame
// kind. The set is closed (adding a name is a breaking change), and the header
// map is read-only until the frame is published, so one slice per kind removes
// an allocation from every outbound frame.
var frameKindValues = map[frameKind][]string{
	frameOpen:      {frameOpen.String()},
	frameReady:     {frameReady.String()},
	frameHeaders:   {frameHeaders.String()},
	frameMsg:       {frameMsg.String()},
	frameCloseSend: {frameCloseSend.String()},
	frameEnd:       {frameEnd.String()},
	frameCancel:    {frameCancel.String()},
	frameCredit:    {frameCredit.String()},
	framePing:      {framePing.String()},
}

// newFrame starts an outbound frame with Connect-Frame already set.
func newFrame(kind frameKind) *frame {
	values, ok := frameKindValues[kind]
	if !ok {
		// Not reachable from this package's call sites; keep the previous
		// behaviour for a caller that passes an unrecognised kind.
		values = []string{kind.String()}
	}
	return &frame{
		kind:   kind,
		header: map[string][]string{headerFrame: values},
	}
}

// openRequest is a validated open frame.
type openRequest struct {
	streamID       string
	procedure      string
	service        string
	method         string
	streamType     connect.StreamType
	codec          string
	contentCoding  string
	acceptEncoding []string
	timeout        time.Duration // zero means no deadline
	window         int
	hasMessage     bool
	compressed     bool
	payload        []byte // the message embedded in the open frame, if any
	requestHeader  *connect.Header
}

// openPolicy is what a server needs to validate an open frame.
type openPolicy struct {
	subjectPrefix string
	inboxPrefix   string
	codecs        []string
	encodings     []string // beyond identity
}

// errServiceMismatch reports that an open frame was delivered to a
// subscription for a different service. This is normal when two mounted
// services have overlapping subject prefixes, so the caller drops the frame
// silently instead of replying (protocol.md §2.2.1).
var errServiceMismatch = errors.New("connectnats: procedure service does not match subscription")

// validateOpen applies protocol.md §11 steps 1-11 in order. Steps 12 and 13
// (concurrency semaphore, request route registration) are server-side resource
// checks and are not wire concerns. The frame form assigns the request inbox on the
// server, so the open frame carries none.
//
// service is the service whose subscription received the frame; subject is the
// subject it arrived on; reply is the NATS reply subject, which the protocol
// uses as respInbox.
func (p openPolicy) validateOpen(f *frame, service, subject, reply string) (*openRequest, error) {
	procedure, method, err := p.validateOpenEnvelope(f, service, subject, reply)
	if err != nil {
		return nil, err
	}
	codec, contentCoding, acceptEncoding, err := p.validateOpenEncoding(f)
	if err != nil {
		return nil, err
	}
	window, hasMessage, compressed, timeout, err := validateOpenPayload(f, contentCoding)
	if err != nil {
		return nil, err
	}
	requestHeader := &connect.Header{}
	if err := decodeMetadata(f.header, headerRequestPrefix, headerResponsePrefix, requestHeader); err != nil {
		return nil, err
	}
	streamID, ok, err := f.string(headerStream)
	if err != nil {
		return nil, err
	}
	if !ok || streamID == "" {
		// protocol.md §4.2 lists Connect-Stream as required on open, and §12 makes
		// that document normative. Accepting an empty value would let two
		// implementations disagree about what a valid frame is, and the id is the
		// correlation key that server logs and CallInfo.StreamID carry.
		return nil, errorf(connect.CodeInvalidArgument, "%s is required on an open frame", headerStream)
	}
	streamType, _, err := f.string(headerStreamType)
	if err != nil {
		return nil, err
	}
	return &openRequest{
		streamID:       streamID,
		procedure:      procedure,
		service:        service,
		method:         method,
		streamType:     streamTypeFromToken(streamType),
		codec:          codec,
		contentCoding:  contentCoding,
		acceptEncoding: acceptEncoding,
		timeout:        timeout,
		window:         window,
		hasMessage:     hasMessage,
		compressed:     compressed,
		payload:        f.payload,
		requestHeader:  requestHeader,
	}, nil
}

// validateOpenEnvelope applies protocol.md §11 steps 2-6: the protocol
// version, the procedure, the subscription/service match, the derived subject,
// and the response inbox. The frame form has no request inbox in open: the server
// allocates it and returns it in ready, so a client-supplied value is ignored.
func (p openPolicy) validateOpenEnvelope(f *frame, service, subject, reply string) (procedure, method string, err error) {
	// Step 1: framing already validated by parseFrame.
	// Step 2: protocol version must be a parseable integer.
	version, ok, err := f.int64(headerProtocolVersion)
	if err != nil {
		return "", "", errorf(connect.CodeInvalidArgument, "%s must be a decimal integer", headerProtocolVersion)
	}
	if !ok {
		return "", "", errorf(connect.CodeInvalidArgument, "missing required header %s", headerProtocolVersion)
	}
	// Step 3: this package speaks exactly one version.
	if version != protocolVersion {
		return "", "", errorf(
			connect.CodeUnimplemented,
			"unsupported %s %d: this server speaks version %d",
			headerProtocolVersion,
			version,
			protocolVersion,
		)
	}
	// Step 4: procedure must be well formed.
	procedure, ok, err = f.string(headerProcedure)
	if err != nil {
		return "", "", err
	}
	if !ok {
		return "", "", errorf(connect.CodeInvalidArgument, "missing required header %s", headerProcedure)
	}
	var procService string
	procService, method, err = splitProcedure(procedure)
	if err != nil {
		return "", "", err
	}
	// Step 5: the service must match the subscription that received the frame.
	if procService != service {
		return "", "", errServiceMismatch
	}
	// Step 6: the subject must be exactly the one derived from the procedure.
	derived, err := subjectForProcedure(p.subjectPrefix, procedure)
	if err != nil {
		return "", "", err
	}
	if derived != subject {
		return "", "", errorf(
			connect.CodeInvalidArgument,
			"procedure %q maps to subject %q, but arrived on %q",
			procedure,
			derived,
			subject,
		)
	}
	// Step 7: the response inbox must stay inside the inbox namespace. The
	// request inbox is server-owned in the frame form, so there is nothing else to
	// validate here; a client-sent Connect-Request-Subject is ignored.
	if err := validateInbox(p.inboxPrefix, reply, serverToClient); err != nil {
		return "", "", err
	}
	return procedure, method, nil
}

// validateOpenEncoding applies protocol.md §11 steps 8-9 with the same checks
// the single-message form uses. window and has-message are frame shape and stay
// in validateOpenPayload.
func (p openPolicy) validateOpenEncoding(f *frame) (codec, contentCoding string, acceptEncoding []string, err error) {
	return parseRequestEncoding(f.header, p.codecs, p.encodings)
}

// validateOpenPayload applies protocol.md §11 steps 10-11: the receive window,
// the has-message flag, compression consistency, and the timeout hint.
func validateOpenPayload(f *frame, contentCoding string) (window int, hasMessage, compressed bool, timeout time.Duration, err error) {
	// Step 10: the window must be zero (unlimited) or positive. Negative values
	// are already rejected by the integer parser.
	rawWindow, ok, err := f.int64(headerWindow)
	if err != nil {
		return 0, false, false, 0, errorf(connect.CodeInvalidArgument, "%s must be a decimal integer", headerWindow)
	}
	if !ok {
		return 0, false, false, 0, errorf(connect.CodeInvalidArgument, "missing required header %s", headerWindow)
	}
	if rawWindow < 0 {
		return 0, false, false, 0, errorf(connect.CodeInvalidArgument, "%s must not be negative", headerWindow)
	}
	if rawWindow > maxFrameWindow {
		return 0, false, false, 0, errorf(
			connect.CodeInvalidArgument,
			"%s %d exceeds the implementation limit %d",
			headerWindow,
			rawWindow,
			maxFrameWindow,
		)
	}
	// Step 11: the has-message flag and the payload must agree, and a frame
	// must not claim compression it did not apply.
	hasMessage, _, err = f.boolean(headerHasMessage)
	if err != nil {
		return 0, false, false, 0, err
	}
	if !hasMessage && len(f.payload) > 0 {
		return 0, false, false, 0, errorf(
			connect.CodeInternal,
			"open frame carries %d payload bytes but %s is not set",
			len(f.payload),
			headerHasMessage,
		)
	}
	compressed, err = f.isCompressed(contentCoding)
	if err != nil {
		return 0, false, false, 0, err
	}
	if compressed && !hasMessage {
		return 0, false, false, 0, errorf(connect.CodeInternal, "open frame is compressed but carries no message")
	}
	timeout, err = parseTimeoutHeader(f.header)
	if err != nil {
		return 0, false, false, 0, err
	}
	return int(rawWindow), hasMessage, compressed, timeout, nil
}

// readyFrame is a validated ready frame.
type readyFrame struct {
	codec          string
	contentCoding  string
	window         int
	requestInbox   string
	responseHeader *connect.Header
}

// validateReady applies the server-to-client side of the header table
// (protocol.md §4.2). Every violation is an internal protocol error: the
// server built the frame, so a malformed one is a bug, not peer input.
//
// inboxPrefix is the client's own inbox namespace. The ready frame names the
// server-owned request inbox the client will publish to, and production
// deployment already requires both sides to configure the same prefix
// (production-deployment.md §4), so the client checks it rather than trusting
// any subject that merely looks like one.
func validateReady(f *frame, inboxPrefix string) (*readyFrame, error) {
	codec, err := f.mustString(headerCodec)
	if err != nil {
		return nil, err
	}
	contentCoding, err := f.mustString(headerContentEncoding)
	if err != nil {
		return nil, err
	}
	window, ok, err := f.int64(headerWindow)
	if err != nil {
		return nil, errorf(connect.CodeInternal, "%s: %v", headerWindow, err)
	}
	if !ok {
		return nil, errorf(connect.CodeInternal, "frame ready: missing %s header", headerWindow)
	}
	if window < 0 {
		return nil, errorf(connect.CodeInternal, "frame ready: %s must not be negative", headerWindow)
	}
	if window > maxFrameWindow {
		return nil, errorf(
			connect.CodeInternal,
			"frame ready: %s %d exceeds the implementation limit %d",
			headerWindow,
			window,
			maxFrameWindow,
		)
	}
	if version, ok, err := f.int64(headerProtocolVersion); err != nil {
		return nil, errorf(connect.CodeInternal, "%s: %v", headerProtocolVersion, err)
	} else if ok && version != protocolVersion {
		return nil, errorf(
			connect.CodeInternal,
			"frame ready: server speaks version %d, want %d",
			version,
			protocolVersion,
		)
	}
	requestInbox, ok, err := f.string(headerRequestSubject)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errorf(connect.CodeInternal, "frame ready: missing %s header", headerRequestSubject)
	}
	if err := validateInbox(inboxPrefix, requestInbox, clientToServer); err != nil {
		return nil, err
	}
	responseHeader := &connect.Header{}
	if err := decodeMetadata(f.header, headerResponsePrefix, headerRequestPrefix, responseHeader); err != nil {
		return nil, err
	}
	return &readyFrame{
		codec:          codec,
		contentCoding:  contentCoding,
		window:         int(window),
		requestInbox:   requestInbox,
		responseHeader: responseHeader,
	}, nil
}

// validateMsg checks the headers every msg frame must carry.
func validateMsg(f *frame) (int64, error) {
	seq, ok, err := f.int64(headerSeq)
	if err != nil {
		return 0, errorf(connect.CodeInternal, "%s: %v", headerSeq, err)
	}
	if !ok {
		return 0, errorf(connect.CodeInternal, "frame msg: missing %s header", headerSeq)
	}
	if seq < 1 {
		return 0, errorf(connect.CodeInternal, "frame msg: %s must start at 1", headerSeq)
	}
	return seq, nil
}

// consumed reads the optional Connect-Consumed header.
func consumedOf(f *frame) (int64, bool, error) {
	consumed, ok, err := f.int64(headerConsumed)
	if err != nil {
		return 0, false, errorf(connect.CodeInternal, "%s: %v", headerConsumed, err)
	}
	if ok && consumed < 0 {
		return 0, false, errorf(connect.CodeInternal, "%s must not be negative", headerConsumed)
	}
	return consumed, ok, nil
}

// isCompressed reports whether the frame payload is compressed under the given
// content coding. Claiming compression while the coding is identity is a
// protocol error: there would be no way to tell what the bytes mean.
func (f *frame) isCompressed(contentCoding string) (bool, error) {
	compressed, ok, err := f.boolean(headerCompressed)
	if err != nil {
		return false, err
	}
	if ok && compressed && contentCoding == encodingIdentity {
		return false, errorf(
			connect.CodeInternal,
			"frame %s sets %s but the content coding is identity",
			f.kind,
			headerCompressed,
		)
	}
	return compressed, nil
}

// streamTypeFromToken maps Connect-Stream-Type to the connect enum. Missing or
// unknown values fall back to bidi, which is the conservative choice: it never
// ends the request direction early (protocol.md §5.3).
func streamTypeFromToken(token string) connect.StreamType {
	switch token {
	case "unary":
		return connect.StreamTypeUnary
	case "server":
		return connect.StreamTypeServer
	case "client":
		return connect.StreamTypeClient
	case "bidi":
		return connect.StreamTypeBidi
	default:
		return connect.StreamTypeBidi
	}
}

// streamTypeToken is the inverse of streamTypeFromToken.
func streamTypeToken(streamType connect.StreamType) string {
	switch streamType {
	case connect.StreamTypeUnary:
		return "unary"
	case connect.StreamTypeServer:
		return "server"
	case connect.StreamTypeClient:
		return "client"
	case connect.StreamTypeBidi:
		return "bidi"
	default:
		return "bidi"
	}
}

// streamTypeHeaderValue is the shared Connect-Stream-Type value for a stream
// type. streamTypeToken maps every value, including unknown ones, to one of the
// four names, so the lookup cannot miss.
func streamTypeHeaderValue(streamType connect.StreamType) []string {
	return streamTypeValues[streamTypeToken(streamType)]
}

// streamTypeValues holds one read-only header slice per wire name.
var streamTypeValues = map[string][]string{
	"unary":  {"unary"},
	"server": {"server"},
	"client": {"client"},
	"bidi":   {"bidi"},
}

func containsString(haystack []string, needle string) bool {
	for _, candidate := range haystack {
		if candidate == needle {
			return true
		}
	}
	return false
}
