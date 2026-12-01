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
	"context"

	"connectrpc.com/connect/v2"
)

// ServerInfo is the transport-specific information attached to a server-side
// connect.CallInfo.TransportInfo. It is a snapshot of what the open frame
// carried: the service fixes it before the handler runs, and it never changes
// afterwards, so handlers may read it without synchronization.
//
// NATS does not expose the publisher's address or identity, so there is no
// peer address here; Connect-Stream is the handle that correlates logs across
// both sides (protocol.md §3).
type ServerInfo struct {
	// Subject is the open subject the call arrived on, such as
	// "connect.rpc.acme.ping.v1.PingService.Ping".
	Subject string
	// RequestSubject is the server-assigned inbox the client publishes later
	// request frames on, sent back in the ready frame
	// (Connect-Request-Subject). The service routes it through its
	// per-instance inbox pool instead of subscribing per call.
	RequestSubject string
	// ResponseSubject is the inbox the service publishes responses on, taken
	// from the open message's reply subject.
	ResponseSubject string
	// StreamID is the Connect-Stream token supplied by the client. It is
	// advisory: the transport does not trust it for routing, but it is the
	// natural correlation key for server logs and traces.
	StreamID string
	// QueueGroup is the queue group the mounted service uses for this call,
	// or empty when the service does not load-balance.
	QueueGroup string
}

// ClientInfo is the transport-specific information attached to a client-side
// connect.CallInfo.TransportInfo. The transport fills it when it opens the
// stream, before the first frame is published, and it never changes afterwards.
type ClientInfo struct {
	// StreamID is the Connect-Stream token this transport generated for the
	// call. It is shared with the server through the open frame.
	StreamID string
	// RequestSubject is the inbox the client publishes request frames on.
	// The server assigns it and returns it in the ready frame, so this field
	// stays empty until ready arrives.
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
