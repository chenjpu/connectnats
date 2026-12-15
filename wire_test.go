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
	"strconv"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
)

const (
	testSubjectPrefix = "connect.rpc"
	testInboxPrefix   = "_INBOX"
	testProcedure     = "/acme.ping.v1.PingService/Ping"
	testOpenSubject   = "connect.rpc.acme.ping.v1.PingService.Ping"
	testService       = "acme.ping.v1.PingService"
	testRequestInbox  = "_INBOX.nuid.token.req"
	testResponseInbox = "_INBOX.nuid.token.resp"
)

func testOpenPolicy() openPolicy {
	return openPolicy{
		subjectPrefix: testSubjectPrefix,
		inboxPrefix:   testInboxPrefix,
		codecs:        []string{"proto", "json"},
		encodings:     []string{"gzip"},
	}
}

// testOpenHeaders returns a valid open header set. Names are canonical because
// every frame is canonicalized on receipt; header_test covers the
// canonicalization itself.
func testOpenHeaders() map[string][]string {
	return map[string][]string{
		headerFrame:           {frameOpen.String()},
		headerProtocolVersion: {strconv.Itoa(protocolVersion)},
		headerStream:          {"token"},
		headerProcedure:       {testProcedure},
		headerStreamType:      {"unary"},
		headerCodec:           {"proto"},
		headerWindow:          {"16"},
		headerHasMessage:      {"1"},
	}
}

func TestParseFrame(t *testing.T) {
	t.Parallel()
	got, err := parseFrame(map[string][]string{"connect-frame": {"msg"}}, []byte("x"))
	if err != nil {
		t.Fatalf("parseFrame: unexpected error %v", err)
	}
	if got.kind != frameMsg {
		t.Fatalf("parseFrame kind = %q, want %q", got.kind, frameMsg)
	}
	if string(got.payload) != "x" {
		t.Fatalf("parseFrame payload = %q, want %q", got.payload, "x")
	}

	if _, err := parseFrame(map[string][]string{"connect-frame": {"bogus"}}, nil); err == nil {
		t.Fatal("unknown frame: want error, got nil")
	} else {
		requireCode(t, err, connect.CodeInternal)
	}
	if _, err := parseFrame(map[string][]string{"x-other": {"1"}}, nil); err == nil {
		t.Fatal("missing Connect-Frame: want error, got nil")
	} else {
		requireCode(t, err, connect.CodeInternal)
	}
	if _, err := parseFrame(map[string][]string{"connect-frame": {"msg", "end"}}, nil); err == nil {
		t.Fatal("duplicate Connect-Frame: want error, got nil")
	}
}

func TestNewFrame(t *testing.T) {
	t.Parallel()
	f := newFrame(framePing)
	if got := f.header[headerFrame]; len(got) != 1 || got[0] != framePing.String() {
		t.Fatalf("newFrame header = %v, want [ping]", got)
	}
	if f.kind != framePing {
		t.Fatalf("newFrame kind = %q, want ping", f.kind)
	}
	setHeaderBool(f.header, headerCompressed, true)
	parsed, err := parseFrame(f.header, nil)
	if err != nil {
		t.Fatalf("parseFrame(newFrame) = %v", err)
	}
	if parsed.kind != framePing {
		t.Fatalf("parsed kind = %q, want ping", parsed.kind)
	}
}

func TestValidateOpenHappyPath(t *testing.T) {
	t.Parallel()
	f, err := parseFrame(testOpenHeaders(), []byte("request"))
	if err != nil {
		t.Fatal(err)
	}
	req, err := testOpenPolicy().validateOpen(f, testService, testOpenSubject, testResponseInbox)
	if err != nil {
		t.Fatalf("validateOpen: unexpected error %v", err)
	}
	if req.procedure != testProcedure {
		t.Errorf("procedure = %q, want %q", req.procedure, testProcedure)
	}
	if req.service != testService {
		t.Errorf("service = %q, want %q", req.service, testService)
	}
	if req.streamType != connect.StreamTypeUnary {
		t.Errorf("streamType = %v, want unary", req.streamType)
	}
	if req.codec != "proto" {
		t.Errorf("codec = %q, want proto", req.codec)
	}
	if req.contentCoding != encodingIdentity {
		t.Errorf("contentCoding = %q, want identity", req.contentCoding)
	}
	if req.window != 16 {
		t.Errorf("window = %d, want 16", req.window)
	}
	if !req.hasMessage {
		t.Error("hasMessage = false, want true")
	}
	if req.compressed {
		t.Error("compressed = true, want false")
	}
	if req.timeout != 0 {
		t.Errorf("timeout = %v, want 0", req.timeout)
	}
	if req.requestHeader.Len() != 0 {
		t.Errorf("requestHeader = %v, want empty", req.requestHeader.All())
	}
}

func TestValidateOpenIgnoresRequestSubject(t *testing.T) {
	t.Parallel()
	// The frame form makes the request inbox server-owned. A leftover or hostile
	// Connect-Request-Subject must not influence validation or routing.
	for _, inbox := range []string{"_OTHER.nuid.token.req", "_INBOX.>", "$SYS.>", ""} {
		headers := testOpenHeaders()
		setHeader(headers, headerRequestSubject, inbox)
		f, err := parseFrame(headers, []byte("request"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := testOpenPolicy().validateOpen(f, testService, testOpenSubject, testResponseInbox); err != nil {
			t.Errorf("request subject %q: unexpected error %v", inbox, err)
		}
	}
}

func TestValidateOpenFailures(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		mutate     func(headers map[string][]string)
		payload    []byte
		subject    string
		service    string
		reply      string
		code       connect.Code
		mismatched bool
	}{
		{
			name:   "missing version",
			mutate: func(h map[string][]string) { delete(h, headerProtocolVersion) },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:   "unparseable version",
			mutate: func(h map[string][]string) { h[headerProtocolVersion] = []string{"1.0"} },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:   "unsupported version",
			mutate: func(h map[string][]string) { h[headerProtocolVersion] = []string{"2"} },
			code:   connect.CodeUnimplemented,
		},
		{
			name:   "missing procedure",
			mutate: func(h map[string][]string) { delete(h, headerProcedure) },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:   "missing stream",
			mutate: func(h map[string][]string) { delete(h, headerStream) },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:   "empty stream",
			mutate: func(h map[string][]string) { h[headerStream] = []string{""} },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:   "malformed procedure",
			mutate: func(h map[string][]string) { h[headerProcedure] = []string{"acme.ping.v1.PingService/Ping"} },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:       "service mismatch",
			service:    "acme.other.Service",
			mismatched: true,
		},
		{
			name:    "subject mismatch",
			subject: testOpenSubject + ".Extra",
			code:    connect.CodeInvalidArgument,
		},
		{
			name:  "bad reply inbox",
			reply: "$SYS.token.token.resp",
			code:  connect.CodeInternal,
		},
		{
			name:   "missing codec",
			mutate: func(h map[string][]string) { delete(h, headerCodec) },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:   "unknown codec",
			mutate: func(h map[string][]string) { h[headerCodec] = []string{"thrift"} },
			code:   connect.CodeUnimplemented,
		},
		{
			name:   "unknown request encoding",
			mutate: func(h map[string][]string) { h[headerContentEncoding] = []string{"snappy"} },
			code:   connect.CodeUnimplemented,
		},
		{
			name:   "missing window",
			mutate: func(h map[string][]string) { delete(h, headerWindow) },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:   "negative window",
			mutate: func(h map[string][]string) { h[headerWindow] = []string{"-1"} },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:   "window above the int limit",
			mutate: func(h map[string][]string) { h[headerWindow] = []string{"2147483648"} },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:   "timeout above the duration limit",
			mutate: func(h map[string][]string) { h[headerTimeoutMs] = []string{"9223372036855"} },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:    "payload without has-message",
			mutate:  func(h map[string][]string) { delete(h, headerHasMessage) },
			payload: []byte("request"),
			code:    connect.CodeInternal,
		},
		{
			name: "compressed without message",
			mutate: func(h map[string][]string) {
				delete(h, headerHasMessage)
				h[headerContentEncoding] = []string{"gzip"}
				h[headerCompressed] = []string{"1"}
			},
			code: connect.CodeInternal,
		},
		{
			name: "compressed with identity",
			mutate: func(h map[string][]string) {
				h[headerCompressed] = []string{"1"}
			},
			code: connect.CodeInternal,
		},
		{
			name:   "negative timeout",
			mutate: func(h map[string][]string) { h[headerTimeoutMs] = []string{"-5"} },
			code:   connect.CodeInvalidArgument,
		},
		{
			name:   "invalid has-message",
			mutate: func(h map[string][]string) { h[headerHasMessage] = []string{"true"} },
			code:   connect.CodeInternal,
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			headers := testOpenHeaders()
			if testCase.mutate != nil {
				testCase.mutate(headers)
			}
			payload := testCase.payload
			if payload == nil {
				if _, ok := headers[headerHasMessage]; ok {
					payload = []byte("request")
				}
			}
			subject := testCase.subject
			if subject == "" {
				subject = testOpenSubject
			}
			reply := testCase.reply
			if reply == "" {
				reply = testResponseInbox
			}
			service := testCase.service
			if service == "" {
				service = testService
			}
			f, err := parseFrame(headers, payload)
			if err != nil {
				t.Fatalf("parseFrame: %v", err)
			}
			_, err = testOpenPolicy().validateOpen(f, service, subject, reply)
			if testCase.mismatched {
				if !errors.Is(err, errServiceMismatch) {
					t.Fatalf("want errServiceMismatch, got %v", err)
				}
				return
			}
			requireCode(t, err, testCase.code)
		})
	}
}

func TestValidateOpenLenientStreamType(t *testing.T) {
	t.Parallel()
	for _, token := range []string{"", "bogus"} {
		headers := testOpenHeaders()
		if token == "" {
			delete(headers, headerStreamType)
		} else {
			headers[headerStreamType] = []string{token}
		}
		f, err := parseFrame(headers, []byte("request"))
		if err != nil {
			t.Fatal(err)
		}
		req, err := testOpenPolicy().validateOpen(f, testService, testOpenSubject, testResponseInbox)
		if err != nil {
			t.Fatalf("token %q: unexpected error %v", token, err)
		}
		if req.streamType != connect.StreamTypeBidi {
			t.Errorf("token %q: streamType = %v, want bidi", token, req.streamType)
		}
	}
}

func TestValidateOpenExtras(t *testing.T) {
	t.Parallel()
	headers := testOpenHeaders()
	headers[headerTimeoutMs] = []string{"1500"}
	headers[headerContentEncoding] = []string{"gzip"}
	headers[headerAcceptEncoding] = []string{"gzip, br"}
	headers[headerCompressed] = []string{"1"}
	headers[headerRequestPrefix+"X-Trace-Id"] = []string{"abc"}
	f, err := parseFrame(headers, []byte("compressed"))
	if err != nil {
		t.Fatal(err)
	}
	req, err := testOpenPolicy().validateOpen(f, testService, testOpenSubject, testResponseInbox)
	if err != nil {
		t.Fatalf("validateOpen: unexpected error %v", err)
	}
	if req.timeout != 1500*time.Millisecond {
		t.Errorf("timeout = %v, want 1.5s", req.timeout)
	}
	if req.contentCoding != "gzip" {
		t.Errorf("contentCoding = %q, want gzip", req.contentCoding)
	}
	if len(req.acceptEncoding) != 2 {
		t.Errorf("acceptEncoding = %v, want two entries", req.acceptEncoding)
	}
	if !req.compressed {
		t.Error("compressed = false, want true")
	}
	if got := req.requestHeader.Get("X-Trace-Id"); got != "abc" {
		t.Errorf("request header X-Trace-Id = %q, want abc", got)
	}
}

func TestValidateOpenEmptyMessage(t *testing.T) {
	t.Parallel()
	// A zero-value protobuf message encodes to zero bytes. The has-message flag
	// is what distinguishes it from "no message at all".
	f, err := parseFrame(testOpenHeaders(), nil)
	if err != nil {
		t.Fatal(err)
	}
	req, err := testOpenPolicy().validateOpen(f, testService, testOpenSubject, testResponseInbox)
	if err != nil {
		t.Fatalf("validateOpen: unexpected error %v", err)
	}
	if !req.hasMessage {
		t.Fatal("hasMessage = false, want true")
	}
}

func TestValidateReady(t *testing.T) {
	t.Parallel()
	headers := map[string][]string{
		headerFrame:                         {frameReady.String()},
		headerProtocolVersion:               {strconv.Itoa(protocolVersion)},
		headerCodec:                         {"proto"},
		headerContentEncoding:               {"gzip"},
		headerWindow:                        {"8"},
		headerRequestSubject:                {testRequestInbox},
		headerResponsePrefix + "X-Trace-Id": {"abc"},
	}
	f, err := parseFrame(headers, nil)
	if err != nil {
		t.Fatal(err)
	}
	ready, err := validateReady(f, defaultInboxPrefix)
	if err != nil {
		t.Fatalf("validateReady: unexpected error %v", err)
	}
	if ready.codec != "proto" || ready.contentCoding != "gzip" || ready.window != 8 {
		t.Fatalf("validateReady = %+v", ready)
	}
	if ready.requestInbox != testRequestInbox {
		t.Errorf("request inbox = %q, want %q", ready.requestInbox, testRequestInbox)
	}
	if got := ready.responseHeader.Get("X-Trace-Id"); got != "abc" {
		t.Errorf("response header X-Trace-Id = %q, want abc", got)
	}

	for _, key := range []string{headerCodec, headerContentEncoding, headerWindow, headerRequestSubject} {
		broken := make(map[string][]string, len(headers))
		for k, v := range headers {
			broken[k] = v
		}
		delete(broken, key)
		brokenFrame, err := parseFrame(broken, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := validateReady(brokenFrame, defaultInboxPrefix); err == nil {
			t.Errorf("missing %s: want error, got nil", key)
		}
	}
}

// TestValidateReadyProtocolVersion pins the client-side version policy: the
// header is optional (a server may omit it), but when present it must parse to
// the version this package speaks. A mismatch is a local protocol error, not
// CodeUnimplemented: the peer answered this call, so it did implement the
// method.
func TestValidateReadyProtocolVersion(t *testing.T) {
	t.Parallel()
	headers := func(version string) map[string][]string {
		out := map[string][]string{
			headerFrame:           {frameReady.String()},
			headerCodec:           {"proto"},
			headerContentEncoding: {"identity"},
			headerWindow:          {"8"},
			headerRequestSubject:  {testRequestInbox},
		}
		if version != "" {
			out[headerProtocolVersion] = []string{version}
		}
		return out
	}
	for _, testCase := range []struct {
		name    string
		version string
		want    connect.Code
	}{
		{name: "missing is accepted", version: ""},
		{name: "matching", version: "1"},
		{name: "newer", version: "2", want: connect.CodeInternal},
		{name: "older", version: "0", want: connect.CodeInternal},
		{name: "unparseable", version: "two", want: connect.CodeInternal},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			f, err := parseFrame(headers(testCase.version), nil)
			if err != nil {
				t.Fatalf("parseFrame: %v", err)
			}
			if _, err := validateReady(f, defaultInboxPrefix); testCase.want == 0 {
				if err != nil {
					t.Fatalf("validateReady: unexpected error %v", err)
				}
			} else if got := connect.CodeOf(err); got != testCase.want {
				t.Errorf("validateReady code = %v, want %v (error %v)", got, testCase.want, err)
			}
		})
	}
}

func TestValidateReadyRejectsBadRequestSubject(t *testing.T) {
	t.Parallel()
	for _, subject := range []string{
		"_INBOX.token",         // no .req suffix
		"_INBOX.*.req",         // wildcard
		"_INBOX.a..req",        // empty token
		"_INBOX.req",           // fewer than three tokens
		"_INBOX.a.b.resp",      // wrong direction
		"_INBOX.a.b.req.x",     // suffix not at the end
		"other.prefix.a.b.req", // outside the client's inbox namespace
		"$SYS.a.b.req",         // system namespace
		"_INBOX/a.b.req",       // slash
	} {
		f, err := parseFrame(map[string][]string{
			headerFrame:           {frameReady.String()},
			headerCodec:           {"proto"},
			headerContentEncoding: {encodingIdentity},
			headerWindow:          {"1"},
			headerRequestSubject:  {subject},
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := validateReady(f, defaultInboxPrefix); err == nil {
			t.Errorf("request subject %q: want error, got nil", subject)
		}
	}
}

// TestValidateReadyRejectsWindowAboveLimit pins the upper bound on the
// server's advertised receive window: the value is stored in an int and sizes
// an outbound budget, so anything above int32 is rejected instead of wrapping.
func TestValidateReadyRejectsWindowAboveLimit(t *testing.T) {
	t.Parallel()
	f, err := parseFrame(map[string][]string{
		headerFrame:           {frameReady.String()},
		headerCodec:           {"proto"},
		headerContentEncoding: {encodingIdentity},
		headerWindow:          {"2147483648"},
		headerRequestSubject:  {testRequestInbox},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = validateReady(f, defaultInboxPrefix)
	requireCode(t, err, connect.CodeInternal)
}

func TestValidateReadyRejectsRequestMetadata(t *testing.T) {
	t.Parallel()
	f, err := parseFrame(map[string][]string{
		headerFrame:                        {frameReady.String()},
		headerCodec:                        {"proto"},
		headerContentEncoding:              {encodingIdentity},
		headerWindow:                       {"1"},
		headerRequestSubject:               {testRequestInbox},
		headerRequestPrefix + "X-Trace-Id": {"abc"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = validateReady(f, defaultInboxPrefix)
	requireCode(t, err, connect.CodeInternal)
}

func TestValidateMsg(t *testing.T) {
	t.Parallel()
	f, err := parseFrame(map[string][]string{
		headerFrame: {frameMsg.String()},
		headerSeq:   {"3"},
	}, []byte("x"))
	if err != nil {
		t.Fatal(err)
	}
	seq, err := validateMsg(f)
	if err != nil || seq != 3 {
		t.Fatalf("validateMsg = %d, %v; want 3, nil", seq, err)
	}

	for _, headers := range []map[string][]string{
		{headerFrame: {frameMsg.String()}},
		{headerFrame: {frameMsg.String()}, headerSeq: {"0"}},
		{headerFrame: {frameMsg.String()}, headerSeq: {"x"}},
	} {
		brokenFrame, err := parseFrame(headers, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := validateMsg(brokenFrame); err == nil {
			t.Errorf("validateMsg(%v): want error, got nil", headers)
		}
	}
}

func TestFrameIsCompressed(t *testing.T) {
	t.Parallel()
	f, err := parseFrame(map[string][]string{
		headerFrame:      {frameMsg.String()},
		headerCompressed: {"1"},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if compressed, err := f.isCompressed("gzip"); err != nil || !compressed {
		t.Fatalf("isCompressed(gzip) = %v, %v; want true, nil", compressed, err)
	}
	if _, err := f.isCompressed(encodingIdentity); err == nil {
		t.Fatal("isCompressed(identity): want error, got nil")
	} else {
		requireCode(t, err, connect.CodeInternal)
	}
}

func TestStreamTypeRoundTrip(t *testing.T) {
	t.Parallel()
	for _, streamType := range []connect.StreamType{
		connect.StreamTypeUnary,
		connect.StreamTypeServer,
		connect.StreamTypeClient,
		connect.StreamTypeBidi,
	} {
		if got := streamTypeFromToken(streamTypeToken(streamType)); got != streamType {
			t.Errorf("round trip %v = %v", streamType, got)
		}
	}
	if got := streamTypeFromToken("nonsense"); got != connect.StreamTypeBidi {
		t.Errorf("streamTypeFromToken(nonsense) = %v, want bidi", got)
	}
}
