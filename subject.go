// Copyright 2026 The Connect Authors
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

// validateInbox checks that subject is a well-formed inbox for the given
// direction under inboxPrefix. The server validates the response inbox before
// publishing to it, so a lax check would let a peer make the server publish
// into "$SYS.>" or a wildcard. The frame form generates the request inbox on the
// server, so only response inboxes cross the trust boundary.
func validateInbox(inboxPrefix, subject string, dir direction) error {
	if subject == "" {
		return errorf(connect.CodeInternal, "inbox subject must not be empty")
	}
	prefix := inboxPrefix + "."
	if !strings.HasPrefix(subject, prefix) {
		return errorf(connect.CodeInternal, "inbox %q must start with %q", subject, prefix)
	}
	if strings.ContainsAny(subject, " \t\r\n*/>") {
		return errorf(connect.CodeInternal, "inbox %q must not contain whitespace, wildcards, or '/'", subject)
	}
	if strings.HasSuffix(subject, ".") {
		return errorf(connect.CodeInternal, "inbox %q must not end with '.'", subject)
	}
	tokens := strings.Split(subject[len(prefix):], ".")
	// <nuid>.<streamToken>.<direction>
	if len(tokens) < 3 {
		return errorf(connect.CodeInternal, "inbox %q must be %s<nuid>.<stream>.<dir>", subject, prefix)
	}
	for _, token := range tokens {
		if token == "" {
			return errorf(connect.CodeInternal, "inbox %q contains an empty token", subject)
		}
	}
	want := inboxRequestSuffix
	if dir == serverToClient {
		want = inboxResponseSuffix
	}
	if got := tokens[len(tokens)-1]; got != want {
		return errorf(connect.CodeInternal, "inbox %q must end with %q, got %q", subject, want, got)
	}
	return nil
}

// validateRequestSubject checks the request inbox a server returns in ready.
// The client does not know the server's inbox prefix, so this is a structural
// check: a non-empty, wildcard-free subject with at least three tokens that
// ends in ".req". ACLs remain the boundary against publishing into a subtree
// the client's credentials may not write to.
func validateRequestSubject(subject string) error {
	if subject == "" {
		return errorf(connect.CodeInternal, "request inbox must not be empty")
	}
	if strings.ContainsAny(subject, " \t\r\n*>") {
		return errorf(connect.CodeInternal, "request inbox %q must not contain whitespace or wildcards", subject)
	}
	if strings.HasSuffix(subject, ".") || !strings.HasSuffix(subject, "."+inboxRequestSuffix) {
		return errorf(connect.CodeInternal, "request inbox %q must end with %q", subject, "."+inboxRequestSuffix)
	}
	tokens := strings.Split(subject, ".")
	if len(tokens) < 3 {
		return errorf(connect.CodeInternal, "request inbox %q must have at least three tokens", subject)
	}
	for _, token := range tokens {
		if token == "" {
			return errorf(connect.CodeInternal, "request inbox %q contains an empty token", subject)
		}
	}
	return nil
}
