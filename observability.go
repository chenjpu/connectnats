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
// connect.CallInfo.TransportInfo.
type ServerInfo struct {
	// Subject is the open subject the call arrived on.
	Subject string
	// RequestInbox is the client's request inbox.
	RequestInbox string
	// ResponseInbox is the client's response inbox.
	ResponseInbox string
	// StreamID is the Connect-Stream token, for logs and traces.
	StreamID string
	// QueueGroup is the queue group the mounted service uses.
	QueueGroup string
}

// ServerInfoForContext returns the [ServerInfo] of the current server-side
// call. It reports false outside a call dispatched by a mounted Service.
func ServerInfoForContext(ctx context.Context) (*ServerInfo, bool) {
	info, ok := connect.CallInfoForServerContext(ctx)
	if !ok {
		return nil, false
	}
	server, ok := info.TransportInfo.(*ServerInfo)
	return server, ok
}
