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
	"testing"

	"connectrpc.com/connect/v2"
)

func TestSplitProcedure(t *testing.T) {
	t.Parallel()
	valid := []struct {
		procedure string
		service   string
		method    string
	}{
		{procedure: "/acme.ping.v1.PingService/Ping", service: "acme.ping.v1.PingService", method: "Ping"},
		{procedure: "/svc/Method", service: "svc", method: "Method"},
		{procedure: "/a/B/c", service: "a", method: "B/c"},
	}
	for _, testCase := range valid {
		service, method, err := splitProcedure(testCase.procedure)
		if err != nil {
			t.Errorf("splitProcedure(%q): unexpected error %v", testCase.procedure, err)
			continue
		}
		if service != testCase.service || method != testCase.method {
			t.Errorf(
				"splitProcedure(%q) = %q, %q; want %q, %q",
				testCase.procedure,
				service,
				method,
				testCase.service,
				testCase.method,
			)
		}
	}
	invalid := []string{
		"",
		"svc/Method",
		"/svc",
		"/svc/",
		"//Method",
		"/svc//Method",
		"/svc/A/",
		"/a..b/Method",
		"/.a/Method",
		"/a./Method",
		"/svc/B.c",
		"/sv c/M",
		"/svc/M ",
		"/svc/*",
		"/svc/>",
		"/svc.dot/*",
	}
	for _, procedure := range invalid {
		if _, _, err := splitProcedure(procedure); err == nil {
			t.Errorf("splitProcedure(%q): want error, got nil", procedure)
		}
	}
}

func TestSubjectForProcedure(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"/acme.ping.v1.PingService/Ping": "connect.rpc.acme.ping.v1.PingService.Ping",
		"/acme.Admin/Users/List":         "connect.rpc.acme.Admin.Users.List",
	}
	for procedure, want := range cases {
		got, err := subjectForProcedure("connect.rpc", procedure)
		if err != nil {
			t.Errorf("subjectForProcedure(%q): unexpected error %v", procedure, err)
			continue
		}
		if got != want {
			t.Errorf("subjectForProcedure(%q) = %q, want %q", procedure, got, want)
		}
	}
	if _, err := subjectForProcedure("connect.rpc", "bad"); err == nil {
		t.Error("subjectForProcedure(bad): want error, got nil")
	}
}

func TestTransportSubjectCache(t *testing.T) {
	t.Parallel()
	transport := &Transport{opts: &options{subjectPrefix: "connect.rpc"}}
	const procedure = "/acme.ping.v1.PingService/Ping"
	first, err := transport.subjectFor(procedure)
	if err != nil {
		t.Fatalf("subjectFor(%q): %v", procedure, err)
	}
	if want := "connect.rpc.acme.ping.v1.PingService.Ping"; first != want {
		t.Fatalf("subjectFor(%q) = %q, want %q", procedure, first, want)
	}
	// A second lookup must reuse the cached mapping instead of recomputing it.
	// Changing the prefix is a white-box way to prove that: the option is fixed
	// when a real transport is built, so only the cache can keep the old value.
	transport.opts.subjectPrefix = "other"
	second, err := transport.subjectFor(procedure)
	if err != nil {
		t.Fatalf("subjectFor(%q) second lookup: %v", procedure, err)
	}
	if second != first {
		t.Fatalf("cached subject = %q after prefix change, want %q", second, first)
	}
	// Validation failures are not cached: they keep reporting the same error.
	for i := 0; i < 2; i++ {
		if _, err := transport.subjectFor("bad"); err == nil {
			t.Fatalf("subjectFor(bad) attempt %d: want error, got nil", i+1)
		}
	}
}

func TestServiceSubject(t *testing.T) {
	t.Parallel()
	if got, want := serviceSubject("connect.rpc", "acme.ping.v1.PingService"),
		"connect.rpc.acme.ping.v1.PingService.>"; got != want {
		t.Fatalf("serviceSubject = %q, want %q", got, want)
	}
}

func TestValidateSubjectPrefix(t *testing.T) {
	t.Parallel()
	for _, prefix := range []string{"connect.rpc", "connect", "a.b.c"} {
		if err := validateSubjectPrefix(prefix); err != nil {
			t.Errorf("validateSubjectPrefix(%q): unexpected error %v", prefix, err)
		}
	}
	for _, prefix := range []string{"", "connect.*", "connect.>", "connect..rpc", "connect rpc", "connect.rpc."} {
		if err := validateSubjectPrefix(prefix); err == nil {
			t.Errorf("validateSubjectPrefix(%q): want error, got nil", prefix)
		}
	}
}

func TestValidateInbox(t *testing.T) {
	t.Parallel()
	t.Run("valid", func(t *testing.T) {
		t.Parallel()
		if err := validateInbox("_INBOX", "_INBOX.nuid.token.req", clientToServer); err != nil {
			t.Fatalf("request inbox: unexpected error %v", err)
		}
		if err := validateInbox("_INBOX", "_INBOX.nuid.token.resp", serverToClient); err != nil {
			t.Fatalf("response inbox: unexpected error %v", err)
		}
		if err := validateInbox("acme._INBOX", "acme._INBOX.a.b.req", clientToServer); err != nil {
			t.Fatalf("nested prefix: unexpected error %v", err)
		}
	})
	t.Run("invalid", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			prefix  string
			subject string
			dir     direction
		}{
			{"_INBOX", "", clientToServer},
			{"_INBOX", "connect.rpc.nuid.token.req", clientToServer},
			{"_INBOX", "_INBOX.nuid.>.req", clientToServer},
			{"_INBOX", "$SYS.nuid.token.req", clientToServer},
			{"_INBOX", "_INBOX.nuid.token.req.", clientToServer},
			{"_INBOX", "_INBOX.nuid/token.req", clientToServer},
			{"_INBOX", "_INBOX.req", clientToServer},
			{"_INBOX", "_INBOX.nuid..req", clientToServer},
			{"_INBOX", "_INBOX.nuid.token.resp", clientToServer},
			{"_INBOX", "_INBOX.nuid.token.req", serverToClient},
			{"_INBOX", "_INBOX.nuid.token", clientToServer},
		}
		for _, testCase := range cases {
			err := validateInbox(testCase.prefix, testCase.subject, testCase.dir)
			if err == nil {
				t.Errorf("validateInbox(%q, %q, %v): want error, got nil", testCase.prefix, testCase.subject, testCase.dir)
				continue
			}
			requireCode(t, err, connect.CodeInternal)
		}
	})
}
