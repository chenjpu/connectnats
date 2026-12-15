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
	"strings"

	"connectrpc.com/connect/v2"
)

const (
	// defaultSubjectPrefix is the root of the open-subject space.
	defaultSubjectPrefix = "connect.rpc"
	// defaultInboxPrefix is the root of the request/response inbox space.
	defaultInboxPrefix = "_INBOX"

	// inboxRequestSuffix and inboxResponseSuffix distinguish the two inboxes
	// of a single RPC.
	inboxRequestSuffix  = "req"
	inboxResponseSuffix = "resp"
)

// direction names the traffic direction of a frame.
type direction uint8

const (
	clientToServer direction = iota
	serverToClient
)

// splitProcedure splits a procedure such as "/acme.ping.v1.PingService/Ping"
// into its service and method. The method may contain slashes; that is the
// only way to address a procedure whose method name is not a single
// identifier. Dots are rejected in the method because they would make the
// subject mapping ambiguous within one service (protocol.md §2.1).
func splitProcedure(procedure string) (service, method string, err error) {
	if !strings.HasPrefix(procedure, "/") {
		return "", "", errorf(connect.CodeInvalidArgument, "procedure %q must start with /", procedure)
	}
	trimmed := procedure[1:]
	slash := strings.IndexByte(trimmed, '/')
	if slash < 0 {
		return "", "", errorf(connect.CodeInvalidArgument, "procedure %q must be /service/method", procedure)
	}
	service, method = trimmed[:slash], trimmed[slash+1:]
	if service == "" {
		return "", "", errorf(connect.CodeInvalidArgument, "procedure %q has an empty service", procedure)
	}
	if method == "" {
		return "", "", errorf(connect.CodeInvalidArgument, "procedure %q has an empty method", procedure)
	}
	if hasEmptyToken(service) {
		// The service becomes one subject token, but its own dots stay dots, so
		// "a..b" or ".a" would produce a subject with an empty token.
		return "", "", errorf(connect.CodeInvalidArgument, "procedure %q has an empty service token", procedure)
	}
	// Each slash becomes a dot in the subject, so "a//b" or a trailing slash
	// would publish to a subject with an empty token. Check without splitting:
	// this runs on the per-request dispatch path.
	if method[0] == '/' || method[len(method)-1] == '/' || strings.Contains(method, "//") {
		return "", "", errorf(connect.CodeInvalidArgument, "procedure %q has an empty method segment", procedure)
	}
	if strings.ContainsAny(service, " \t\r\n*>") {
		return "", "", errorf(connect.CodeInvalidArgument, "procedure %q has an invalid service", procedure)
	}
	if strings.ContainsAny(method, " \t\r\n*>") {
		return "", "", errorf(connect.CodeInvalidArgument, "procedure %q has an invalid method", procedure)
	}
	if strings.Contains(method, ".") {
		return "", "", errorf(
			connect.CodeInvalidArgument,
			"procedure %q: method must not contain '.', it is reserved as the subject separator",
			procedure,
		)
	}
	return service, method, nil
}

// hasEmptyToken reports whether dotted contains an empty dot-separated token.
// It scans in place because splitProcedure runs on the per-request path;
// strings.Split would allocate a slice for every call.
func hasEmptyToken(dotted string) bool {
	start := 0
	for i := 0; i <= len(dotted); i++ {
		if i == len(dotted) || dotted[i] == '.' {
			if i == start {
				return true
			}
			start = i + 1
		}
	}
	return false
}

// subjectForProcedure returns the open subject for procedure. The mapping is
// injective per service: the service is one token (which may itself contain
// dots) and the method's slashes become dots.
func subjectForProcedure(prefix, procedure string) (string, error) {
	service, method, err := splitProcedure(procedure)
	if err != nil {
		return "", err
	}
	return prefix + "." + service + "." + strings.ReplaceAll(method, "/", "."), nil
}

// serviceSubject returns the wildcard subscription covering every procedure
// of service.
func serviceSubject(prefix, service string) string {
	return prefix + "." + service + ".>"
}

// queueGroupFor returns the queue group used for one service. Suffixing the
// configured group with the service name keeps load balancing inside a service
// while preventing two services whose subjects overlap from stealing each
// other's calls: NATS delivers a message to at most one member of each queue
// group that matches it.
func queueGroupFor(base, service string) string {
	if base == "" {
		return ""
	}
	return base + "-" + service
}

// validateSubjectPrefix reports whether prefix can root the subject space: it
// must be non-empty, must not contain wildcards or whitespace, and must not
// contain empty tokens.
func validateSubjectPrefix(prefix string) error {
	if prefix == "" {
		return errorf(connect.CodeInvalidArgument, "subject prefix must not be empty")
	}
	if strings.ContainsAny(prefix, " \t\r\n*>") {
		return errorf(connect.CodeInvalidArgument, "subject prefix %q must not contain whitespace or wildcards", prefix)
	}
	for _, token := range strings.Split(prefix, ".") {
		if token == "" {
			return errorf(connect.CodeInvalidArgument, "subject prefix %q contains an empty token", prefix)
		}
	}
	return nil
}

// validateInboxPrefix applies the inbox rules to a configured prefix. It is
// stricter than validateSubjectPrefix: an inbox may not contain '/', and the
// prefix is part of every inbox, so a prefix with '/' would pass construction
// and then make every call fail validateInbox.
func validateInboxPrefix(prefix string) error {
	if err := validateSubjectPrefix(prefix); err != nil {
		return err
	}
	if strings.Contains(prefix, "/") {
		return errorf(connect.CodeInvalidArgument, "inbox prefix %q must not contain '/'", prefix)
	}
	return nil
}

// validateInbox checks that subject is a well-formed inbox for the given
// direction under inboxPrefix. The server validates the response inbox before
// publishing to it, so a lax check would let a peer make the server publish
// into "$SYS.>" or a wildcard. The client validates the server-owned request
// inbox it receives in ready, so a forged ready cannot redirect its publishes
// outside its own inbox namespace. Both sides are covered by the same rules.
func validateInbox(inboxPrefix, subject string, dir direction) error {
	if subject == "" {
		return errorf(connect.CodeInternal, "inbox subject must not be empty")
	}
	rest, ok := strings.CutPrefix(subject, inboxPrefix)
	if !ok || rest == "" || rest[0] != '.' {
		return errorf(connect.CodeInternal, "inbox %q must start with %q", subject, inboxPrefix+".")
	}
	if strings.ContainsAny(subject, " \t\r\n*/>") {
		return errorf(connect.CodeInternal, "inbox %q must not contain whitespace, wildcards, or '/'", subject)
	}
	if strings.HasSuffix(subject, ".") {
		return errorf(connect.CodeInternal, "inbox %q must not end with '.'", subject)
	}
	// Count the tokens directly instead of splitting: this runs on every call,
	// and a []string just to count dots and find the last token allocated a
	// slice per request. A trailing empty token is already rejected above.
	tail := rest[1:]
	tokens := 1
	for i := 0; i < len(tail); i++ {
		if tail[i] != '.' {
			continue
		}
		if i == 0 || tail[i-1] == '.' {
			return errorf(connect.CodeInternal, "inbox %q contains an empty token", subject)
		}
		tokens++
	}
	// <poolToken>.<streamToken>.<direction>
	if tokens < 3 {
		return errorf(connect.CodeInternal, "inbox %q must be %s<pool>.<stream>.<dir>", subject, inboxPrefix+".")
	}
	last := tail
	if dot := strings.LastIndexByte(tail, '.'); dot >= 0 {
		last = tail[dot+1:]
	}
	want := inboxRequestSuffix
	if dir == serverToClient {
		want = inboxResponseSuffix
	}
	if last != want {
		return errorf(connect.CodeInternal, "inbox %q must end with %q, got %q", subject, want, last)
	}
	return nil
}
