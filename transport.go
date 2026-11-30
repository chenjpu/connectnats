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
	"errors"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
)

// Transport is a connect.Transport that sends RPCs over NATS.
//
// Every RPC opens a private request inbox and response inbox and publishes one
// open frame on the procedure's subject. A Transport owns no NATS connection:
// the caller passes one in and keeps ownership of it. A single Transport is
// safe for concurrent use.
type Transport struct {
	conn      *nats.Conn
	opts      *options
	keepalive *keepaliveLoop
}

var _ connect.Transport = (*Transport)(nil)

// NewTransport returns a Transport that publishes calls over conn. The options
// configure codecs, compression, the receive window, and size limits; the
// server-only options (queue group, concurrency) are ignored.
func NewTransport(conn *nats.Conn, options ...Option) (*Transport, error) {
	if conn == nil {
		return nil, errors.New("connectnats: NewTransport requires a NATS connection")
	}
	opts, err := newOptions(options)
	if err != nil {
		return nil, err
	}
	return &Transport{
		conn:      conn,
		opts:      opts,
		keepalive: newKeepaliveLoop(opts.keepaliveInterval, opts.keepaliveTimeout),
	}, nil
}

// NewClientStream opens a client stream for spec.
//
// The response inbox is subscribed and flushed before the open frame can be
// published, so a server that answers immediately cannot race the
// subscription. A failure to set up the inbox is reported as CodeUnavailable.
func (t *Transport) NewClientStream(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
	return newClientStream(ctx, t, spec)
}
