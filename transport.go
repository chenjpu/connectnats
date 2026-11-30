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
	"sync"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
)

// Transport is a connect.Transport that sends RPCs over NATS.
//
// Every RPC opens a private request inbox and response inbox and publishes one
// open frame on the procedure's subject. A Transport owns no NATS connection:
// the caller passes one in and keeps ownership of it, so Close and Shutdown
// never close the connection. A single Transport is safe for concurrent use.
//
// A Transport does own its streams. Close ends every in-flight call and
// releases its response inbox; Shutdown does the same and waits for the calls
// to unwind, bounded by its context. Calls ended this way report
// CodeCanceled, which connect's retry policy does not retry. After Close or
// Shutdown, NewClientStream fails with CodeCanceled until the Transport is
// rebuilt.
type Transport struct {
	conn      *nats.Conn
	opts      *options
	keepalive *keepaliveLoop
	// sem bounds concurrently open client streams; nil means unlimited.
	sem callLimiter

	mu     sync.Mutex
	closed bool
	// pending counts streams that reserved a slot but have not attached yet,
	// so Close cannot return while a call is still subscribing.
	pending int
	// streams holds every attached stream, which is what Close aborts.
	streams map[*clientStream]struct{}
	// drained closes once the transport is closed and no stream is left.
	drained     chan struct{}
	drainedOnce sync.Once
}

var _ connect.Transport = (*Transport)(nil)

// NewTransport returns a Transport that publishes calls over conn. The options
// configure codecs, compression, the receive window, size limits, and the cap
// on concurrently open streams; the server-only options (queue group) are
// ignored.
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
		sem:       newCallLimiter(opts.maxConcurrent),
		streams:   make(map[*clientStream]struct{}),
		drained:   make(chan struct{}),
	}, nil
}

// NewClientStream opens a client stream for spec.
//
// The response inbox is subscribed and flushed before the open frame can be
// published, so a server that answers immediately cannot race the
// subscription. A failure to set up the inbox is reported as CodeUnavailable;
// a transport already running WithMaxConcurrentCalls streams reports
// CodeResourceExhausted without subscribing; a closed transport reports
// CodeCanceled.
func (t *Transport) NewClientStream(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
	stream, err := newClientStream(ctx, t, spec)
	if err != nil {
		return nil, err
	}
	return stream, nil
}

// Close ends every in-flight call and waits for their resources to be
// released. The NATS connection stays open and owned by the caller.
//
// In-flight calls see CodeCanceled from Receive; a client-streaming call sees
// the same error from every later Receive. The response inbox subscriptions and
// the shared keepalive loop are released before Close returns, so the
// connection's subscription count falls back to its pre-call value. Close stops
// opening new calls but does not close the connection, which lets the caller
// reuse it for other transports.
//
// Close is idempotent and safe to call concurrently; every caller waits for
// the same completion.
func (t *Transport) Close() error {
	t.beginClose()
	<-t.drained
	// Make the cancel frames and unsubscribes visible before returning: a
	// caller that closes the connection right after Close must not discard
	// them. The connection is the caller's, so a failure is not Close's.
	if !t.conn.IsClosed() {
		_ = t.conn.FlushTimeout(mountFlushTimeout)
	}
	return nil
}

// Shutdown stops opening new calls, ends the ones in flight, and waits for them
// to unwind or for ctx to expire, whichever comes first.
//
// It differs from Close only in the wait: Shutdown honors ctx, so a caller that
// cannot block (for example a process shutdown with a fixed budget) can bound
// the drain. The handlers behind the ended calls are told to stop by the cancel
// frames, exactly as with Close; the NATS connection is never closed.
//
// Shutdown is idempotent and safe to call concurrently. A completion that
// finishes at the same moment ctx expires is reported as success.
func (t *Transport) Shutdown(ctx context.Context) error {
	t.beginClose()
	t.flushShutdown(ctx)
	// Completion wins over an expired ctx, matching Service.Shutdown.
	select {
	case <-t.drained:
		return nil
	default:
	}
	select {
	case <-t.drained:
		return nil
	case <-ctx.Done():
		select {
		case <-t.drained:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// beginClose marks the transport closed and aborts the streams that are already
// attached. Streams still subscribing observe closed in attach and abort
// themselves, so no call can slip past Close.
func (t *Transport) beginClose() {
	t.mu.Lock()
	t.closed = true
	streams := make([]*clientStream, 0, len(t.streams))
	for stream := range t.streams {
		streams = append(streams, stream)
	}
	t.closeDrainedLocked()
	t.mu.Unlock()

	for _, stream := range streams {
		stream.abort(errTransportClosed())
	}
}

// reserve takes a concurrency slot and counts the stream as pending setup. It
// reports CodeCanceled once the transport is closed and ResourceExhausted when
// every slot is taken.
func (t *Transport) reserve() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return errTransportClosed()
	}
	if !t.sem.acquire() {
		return errorf(
			connect.CodeResourceExhausted,
			"transport is already running %d concurrent calls",
			t.opts.maxConcurrent,
		)
	}
	t.pending++
	return nil
}

// abandon releases a reservation whose stream never attached. The caller must
// not have attached the stream.
func (t *Transport) abandon() {
	t.mu.Lock()
	t.pending--
	t.closeDrainedLocked()
	t.mu.Unlock()
	t.sem.release()
}

// attach moves a reserved stream into the live set. It reports false when the
// transport closed while the stream was subscribing; the caller then aborts the
// stream instead of returning it.
func (t *Transport) attach(stream *clientStream) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.pending--
	if t.closed {
		t.closeDrainedLocked()
		return false
	}
	t.streams[stream] = struct{}{}
	return true
}

// detach removes an attached stream and returns its concurrency slot. It is
// safe for a stream that never attached: the slot is released either way.
func (t *Transport) detach(stream *clientStream) {
	t.mu.Lock()
	delete(t.streams, stream)
	t.closeDrainedLocked()
	t.mu.Unlock()
	t.sem.release()
}

// closeDrainedLocked closes drained once the transport is closed and no stream
// is pending or attached. The caller must hold mu.
func (t *Transport) closeDrainedLocked() {
	if t.closed && t.pending == 0 && len(t.streams) == 0 {
		t.drainedOnce.Do(func() { close(t.drained) })
	}
}

// flushShutdown makes the cancels and unsubscribes visible before Shutdown
// returns. The caller's ctx bounds the round trip when it has a deadline; a
// connection error is ignored because the connection belongs to the caller.
func (t *Transport) flushShutdown(ctx context.Context) {
	if ctx.Err() != nil || t.conn.IsClosed() {
		return
	}
	if _, ok := ctx.Deadline(); ok {
		_ = t.conn.FlushWithContext(ctx)
		return
	}
	_ = t.conn.FlushTimeout(mountFlushTimeout)
}

// errTransportClosed is the outcome of a call ended by Close or Shutdown. The
// code is Canceled rather than Unavailable so a retrying client does not
// recreate work that the caller deliberately stopped.
func errTransportClosed() error {
	return errorf(connect.CodeCanceled, "transport is closed")
}
