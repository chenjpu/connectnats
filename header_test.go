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
	"testing"

	"connectrpc.com/connect/v2"
)

func TestParseDecimal(t *testing.T) {
	t.Parallel()
	valid := map[string]int64{
		"0":                   0,
		"1":                   1,
		"16":                  16,
		"9223372036854775807": 1<<63 - 1,
	}
	for input, want := range valid {
		got, err := parseDecimal(input)
		if err != nil {
			t.Errorf("parseDecimal(%q): unexpected error %v", input, err)
			continue
		}
		if got != want {
			t.Errorf("parseDecimal(%q) = %d, want %d", input, got, want)
		}
	}
	invalid := []string{
		"",
		"01",
		"00",
		"-1",
		"+1",
		"1e3",
		" 1",
		"1 ",
		"1.0",
		"9223372036854775808",
	}
	for _, input := range invalid {
		if _, err := parseDecimal(input); err == nil {
			t.Errorf("parseDecimal(%q): want error, got nil", input)
		}
	}
}

func TestHeaderInt(t *testing.T) {
	t.Parallel()
	headers := map[string][]string{
		headerWindow:    {"16"},
		headerSeq:       {"01"},
		headerConsumed:  {"1", "2"},
		headerTimeoutMs: {"nope"},
	}
	if got, ok, err := headerInt(headers, headerWindow); err != nil || !ok || got != 16 {
		t.Fatalf("headerInt(window) = %d, %v, %v; want 16, true, nil", got, ok, err)
	}
	if _, ok, err := headerInt(headers, headerProtocolVersion); ok || err != nil {
		t.Fatalf("headerInt(missing) = %v, %v; want false, nil", ok, err)
	}
	for _, key := range []string{headerSeq, headerConsumed, headerTimeoutMs} {
		if _, _, err := headerInt(headers, key); err == nil {
			t.Errorf("headerInt(%s): want error, got nil", key)
		}
	}
}

func TestHeaderBool(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		values  []string
		want    bool
		wantErr bool
	}{
		"zero":       {values: []string{"0"}, want: false},
		"one":        {values: []string{"1"}, want: true},
		"true":       {values: []string{"true"}, wantErr: true},
		"empty":      {values: []string{""}, wantErr: true},
		"duplicated": {values: []string{"1", "0"}, wantErr: true},
	}
	for name, testCase := range cases {
		got, ok, err := headerBool(map[string][]string{headerCompressed: testCase.values}, headerCompressed)
		if testCase.wantErr {
			if err == nil {
				t.Errorf("%s: want error, got nil", name)
			}
			continue
		}
		if err != nil || !ok || got != testCase.want {
			t.Errorf("%s: got %v, %v, %v; want %v, true, nil", name, got, ok, err, testCase.want)
		}
	}
}

func TestHeaderList(t *testing.T) {
	t.Parallel()
	got, err := headerList(map[string][]string{
		headerAcceptEncoding: {"gzip, br", " zstd ,, "},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"gzip", "br", "zstd"}
	if len(got) != len(want) {
		t.Fatalf("headerList = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("headerList = %v, want %v", got, want)
		}
	}
	if _, err := headerList(map[string][]string{
		headerAcceptEncoding: {"gzip br"},
	}); err == nil {
		t.Fatal("headerList with inner whitespace: want error, got nil")
	}
	for _, value := range []string{"gzip\r\n", "gz\x00ip", "gzip\tbr"} {
		if _, err := headerList(map[string][]string{
			headerAcceptEncoding: {value},
		}); err == nil {
			t.Errorf("headerList(%q): want error, got nil", value)
		}
	}
}

// TestSetHeaderListRejectsNonToken pins the writer side: a registration that
// would produce a list the peer cannot parse removes the header instead of
// emitting it.
func TestSetHeaderListRejectsNonToken(t *testing.T) {
	t.Parallel()
	headers := map[string][]string{headerAcceptEncoding: {"old"}}
	setHeaderList(headers, []string{"gzip", "bad name"})
	if _, ok := headers[headerAcceptEncoding]; ok {
		t.Fatalf("setHeaderList kept a non-token element: %v", headers)
	}
}

func TestCanonicalizeHeaders(t *testing.T) {
	t.Parallel()
	got, err := canonicalizeHeaders(map[string][]string{
		"connect-frame": {"open"},
		"x-custom":      {"a", "b"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := got[headerFrame]; !ok {
		t.Fatalf("canonicalizeHeaders = %v, want key %q", got, headerFrame)
	}
	if values := got["X-Custom"]; len(values) != 2 {
		t.Fatalf("canonicalizeHeaders = %v, want X-Custom with two values", got)
	}

	_, err = canonicalizeHeaders(map[string][]string{
		"connect-frame": {"open"},
		"Connect-Frame": {"ready"},
	})
	requireCode(t, err, connect.CodeInternal)

	_, err = canonicalizeHeaders(map[string][]string{"Connect Frame": {"x"}})
	requireCode(t, err, connect.CodeInternal)
}

// TestCanonicalizeHeadersWithResponseMetadata checks the single-pass count the
// client uses for its response-metadata budget: canonical keys, keys that need
// canonicalization, and unparsable metadata names with a valid header-name
// prefix must all be counted.
func TestCanonicalizeHeadersWithResponseMetadata(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name        string
		headers     map[string][]string
		wantPresent bool
		wantBytes   int
	}{
		{
			name:    "no metadata",
			headers: map[string][]string{headerFrame: {"msg"}, "X-Other": {"v"}},
		},
		{
			name: "canonical metadata",
			headers: map[string][]string{
				headerFrame:                {"msg"},
				headerResponsePrefix + "X": {"a", "bc"},
			},
			wantPresent: true,
			wantBytes:   len(headerResponsePrefix) + len("X") + len("a") + len("bc"),
		},
		{
			name: "canonicalized metadata",
			headers: map[string][]string{
				"connect-frame":        {"msg"},
				"connect-res-X-Trace":  {"v"},
				"unrelated-lower-case": {"w"},
			},
			wantPresent: true,
			wantBytes:   len(headerResponsePrefix) + len("X-Trace") + len("v"),
		},
		{
			name: "unparsable metadata name still counts",
			headers: map[string][]string{
				headerResponsePrefix: {"v"},
			},
			wantPresent: true,
			wantBytes:   len(headerResponsePrefix) + len("v"),
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			_, present, size, err := canonicalizeHeadersWithResponseMetadata(testCase.headers)
			if err != nil {
				t.Fatalf("canonicalizeHeadersWithResponseMetadata: %v", err)
			}
			if present != testCase.wantPresent || size != testCase.wantBytes {
				t.Fatalf("metadata = (%v, %d), want (%v, %d)", present, size, testCase.wantPresent, testCase.wantBytes)
			}
		})
	}

	frame, err := parseFrame(map[string][]string{
		headerFrame:                {"msg"},
		headerResponsePrefix + "X": {"v"},
	}, nil)
	if err != nil {
		t.Fatalf("parseFrame: %v", err)
	}
	if !frame.responseMetaPresent || frame.responseMetaBytes != len(headerResponsePrefix)+len("X")+len("v") {
		t.Fatalf("frame metadata = (%v, %d)", frame.responseMetaPresent, frame.responseMetaBytes)
	}
}

// TestCanonicalizeHeadersAliasesCanonicalInput pins the zero-copy fast path:
// when every key is already canonical the input map is returned unchanged, so
// a received message is not copied. Callers must treat the result as read-only.
func TestCanonicalizeHeadersAliasesCanonicalInput(t *testing.T) {
	t.Parallel()
	in := map[string][]string{
		headerFrame: {"open"},
		"X-Custom":  {"a"},
	}
	got, err := canonicalizeHeaders(in)
	if err != nil {
		t.Fatal(err)
	}
	in["X-Probe"] = []string{"1"}
	if _, ok := got["X-Probe"]; !ok {
		t.Fatal("canonicalizeHeaders copied an already-canonical map")
	}
}

func TestSetHeaderBool(t *testing.T) {
	t.Parallel()
	headers := map[string][]string{}
	setHeaderBool(headers, headerCompressed, true)
	if got := headers[headerCompressed]; len(got) != 1 || got[0] != "1" {
		t.Fatalf("setHeaderBool(true) = %v, want [1]", got)
	}
	setHeaderBool(headers, headerCompressed, false)
	if _, ok := headers[headerCompressed]; ok {
		t.Fatalf("setHeaderBool(false) left %v behind", headers)
	}
}

func TestHeaderWritersRoundTrip(t *testing.T) {
	t.Parallel()
	headers := map[string][]string{}
	setHeaderInt(headers, headerWindow, 32)
	if got, ok, err := headerInt(headers, headerWindow); err != nil || !ok || got != 32 {
		t.Fatalf("window round trip = %d, %v, %v", got, ok, err)
	}
	setHeaderList(headers, []string{" gzip ", "", "br"})
	if got := headers[headerAcceptEncoding]; len(got) != 1 || got[0] != "gzip,br" {
		t.Fatalf("list = %v, want [gzip,br]", got)
	}
	list, err := headerList(headers)
	if err != nil || len(list) != 2 || list[0] != "gzip" || list[1] != "br" {
		t.Fatalf("list round trip = %v, %v", list, err)
	}
	setHeaderList(headers, nil)
	if _, ok := headers[headerAcceptEncoding]; ok {
		t.Fatal("empty list should remove the header")
	}
}

// requireCode asserts that err is a *connect.Error with the given code.
func requireCode(t *testing.T, err error, want connect.Code) {
	t.Helper()
	if err == nil {
		t.Fatalf("want code %v, got nil error", want)
	}
	connectErr, ok := errors.AsType[*connect.Error](err)
	if !ok {
		t.Fatalf("want *connect.Error, got %T: %v", err, err)
	}
	if connectErr.Code() != want {
		t.Fatalf("want code %v, got %v (%v)", want, connectErr.Code(), err)
	}
}
