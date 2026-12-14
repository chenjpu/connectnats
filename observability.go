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

	"connectrpc.com/connect/v2"
)

// ServerInfo is the transport-specific information attached to a server-side
// connect.CallInfo.TransportInfo. It is a snapshot of the request: the service
// fixes it before the handler runs, and it never changes afterwards, so
// handlers may read it without synchronization.
//
// The transport fills it from whichever wire form carried the call: the single
// message used by unary RPCs, or the open frame used by streaming RPCs.
//
// NATS does not expose the publisher's address or identity, so there is no
// peer address here; the stream ID is the handle that correlates logs across
// both sides (protocol.md §3).
type ServerInfo struct {
	// Subject is the method subject the call arrived on, such as
	// "connect.rpc.acme.ping.v1.PingService.Ping".
	Subject string
	// RequestSubject is the server-assigned inbox that a streaming client
	// publishes later request frames on, sent back in the ready frame
	// (Connect-Request-Subject). It is empty for a single-message unary call,
	// which carries its only request in the initial message.
	RequestSubject string
	// ResponseSubject is the inbox the service publishes responses on, taken
	// from the request's reply subject.
	ResponseSubject string
	// StreamID identifies the call. A streaming client supplies it in
	// Connect-Stream; for a single-message unary call it is derived from the
	// response inbox. It is advisory: the transport does not trust it for
	// routing, but it is the natural correlation key for server logs and
	// traces.
	StreamID string
	// QueueGroup is the queue group the mounted service uses for this call,
	// or empty when the service does not load-balance.
	QueueGroup string
}

// ClientInfo is the transport-specific information attached to a client-side
// connect.CallInfo.TransportInfo. A single-message unary call fills it when the
// call opens, and it never changes afterwards. A streaming call fills StreamID,
// ResponseSubject and ServerURL at open, but RequestSubject only when the
// server's ready frame arrives: it is empty until then, and the read-loop
// goroutine writes it (together with the enclosing CallInfo's Codec and
// ResponseEncoding) after the open frame was published. Read the struct after
// the call is established or after it ends; reading it while the stream is
// still opening races with that write.
type ClientInfo struct {
	// StreamID is the token this transport generated for the call. A streaming
	// client shares it with the server in the open frame; a single-message
	// unary client encodes it in the response inbox.
	StreamID string
	// RequestSubject is the subject the client publishes requests on. A
	// single-message unary call publishes to the method subject; a streaming
	// call publishes to the server-assigned inbox returned in ready.
	RequestSubject string
	// ResponseSubject is the inbox the client subscribes to for responses.
	ResponseSubject string
	// ServerURL is the URL of the NATS server this transport was connected to
	// when the stream opened, with any password redacted. It is a snapshot:
	// after a reconnect it may name a server the call no longer uses.
	ServerURL string
}

// ClientInfoForContext returns the [ClientInfo] of the current client-side
// call. It reports false outside a call opened by a [Transport], including in
// server handlers and in client interceptors that run before the transport
// opens the stream.
//
// To read the info after a call returns, attach the CallInfo to the context
// with [connect.NewClientContext] first, exactly as with
// connecthttp.ClientInfoForContext.
func ClientInfoForContext(ctx context.Context) (*ClientInfo, bool) {
	info, ok := connect.CallInfoForClientContext(ctx)
	if !ok {
		return nil, false
	}
	client, ok := info.TransportInfo.(*ClientInfo)
	if !ok || client == nil {
		return nil, false
	}
	return client, true
}

// ServerInfoForContext returns the [ServerInfo] of the current server-side
// call. It reports false outside a call dispatched by a mounted [Service],
// including in client interceptors and on the client side of an RPC.
func ServerInfoForContext(ctx context.Context) (*ServerInfo, bool) {
	info, ok := connect.CallInfoForServerContext(ctx)
	if !ok {
		return nil, false
	}
	server, ok := info.TransportInfo.(*ServerInfo)
	if !ok || server == nil {
		return nil, false
	}
	return server, true
}
