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
	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
)

// legacyMount mounts a service with the frame-form unary route. Unary uses the
// single-message form by default; tests written against the frame form go
// through here while they are migrated. Both helpers disappear with the last
// such test.
func legacyMount(conn *nats.Conn, server *connect.Server, options ...Option) (*Service, error) {
	return Mount(conn, server, append(append([]Option(nil), options...), withLegacyUnaryFrames())...)
}

// legacyNewTransport is the client half of legacyMount: it sends unary calls in
// the frame form so it can reach a mount built by legacyMount.
func legacyNewTransport(conn *nats.Conn, options ...Option) (*Transport, error) {
	return NewTransport(conn, append(append([]Option(nil), options...), withLegacyUnaryFrames())...)
}
