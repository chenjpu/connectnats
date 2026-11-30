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
	"fmt"
	"sort"
	"sync"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
)

// protocolName is the value reported in CallInfo.Protocol.
const protocolName = "nats"

// mountFlushTimeout bounds the round trip Mount performs so that a freshly
// created subscription is known to the NATS server before Mount returns.
const mountFlushTimeout = 10 * time.Second

// Service is a running set of NATS subscriptions that dispatch RPCs to a
// connect.Server.
//
// Mount creates one subscription per registered service, on the service's
// subject wildcard. Every instance sharing the queue group receives one copy of
// each open frame, so they split the call load; instances in different groups
// each receive every frame and would answer it independently.
//
// A Service never closes the NATS connection it was given: connections are
// owned by the caller and may be shared with other users.
type Service struct {
	conn      *nats.Conn
	server    *connect.Server
	opts      *options
	routes    map[string]connect.Spec
	subs      []*nats.Subscription
	sem       chan struct{}
	keepalive *keepaliveLoop

	mu      sync.Mutex
	streams map[*serverStream]struct{}
	closed  bool
	// drained closes once Shutdown has started and the last in-flight call has
	// finished. Every Shutdown caller waits on it, so concurrent calls observe
	// the same completion without extra goroutines.
	drained     chan struct{}
	drainedOnce sync.Once
}

// Mount subscribes to every service registered on server and returns the
// running Service. The subscriptions are flushed before Mount returns, so a
// client may issue calls immediately.
//
// Mount is setup-time work: server.Register must not run concurrently with it.
// If any subscription fails, the subscriptions already created are removed and
// Mount returns the error, leaving no partially mounted service behind.
func Mount(conn *nats.Conn, server *connect.Server, options ...Option) (*Service, error) {
	if conn == nil {
		return nil, errors.New("connectnats: Mount requires a NATS connection")
	}
	if server == nil {
		return nil, errors.New("connectnats: Mount requires a connect server")
	}
	opts, err := newOptions(options)
	if err != nil {
		return nil, err
	}

	routes := make(map[string]connect.Spec)
	byService := make(map[string][]connect.Spec)
	for spec := range server.Specs() {
		subject, routeErr := subjectForProcedure(opts.subjectPrefix, spec.Procedure)
		if routeErr != nil {
			return nil, fmt.Errorf("connectnats: mount %q: %w", spec.Procedure, routeErr)
		}
		if _, duplicate := routes[subject]; duplicate {
			return nil, fmt.Errorf("connectnats: procedure %q and another method map to subject %q", spec.Procedure, subject)
		}
		routes[subject] = spec
		service, _, _ := splitProcedure(spec.Procedure)
		byService[service] = append(byService[service], spec)
	}
	services := make([]string, 0, len(byService))
	for service := range byService {
		services = append(services, service)
	}
	sort.Strings(services)

	service := &Service{
		conn:      conn,
		server:    server,
		opts:      opts,
		routes:    routes,
		sem:       make(chan struct{}, opts.maxConcurrent),
		keepalive: newKeepaliveLoop(opts.keepaliveInterval, opts.keepaliveTimeout),
		streams:   make(map[*serverStream]struct{}),
		drained:   make(chan struct{}),
	}
	for _, name := range services {
		subject := serviceSubject(opts.subjectPrefix, name)
		subscription, subErr := conn.QueueSubscribe(
			subject,
			queueGroupFor(opts.queueGroup, name),
			func(msg *nats.Msg) {
				service.dispatch(name, msg)
			},
		)
		if subErr != nil {
			service.unsubscribeAll()
			return nil, fmt.Errorf("connectnats: subscribe %q: %w", subject, subErr)
		}
		service.subs = append(service.subs, subscription)
	}
	if err := conn.FlushTimeout(mountFlushTimeout); err != nil {
		service.unsubscribeAll()
		return nil, fmt.Errorf("connectnats: flush subscriptions: %w", err)
	}
	return service, nil
}

// Shutdown stops accepting new RPCs and ends the ones in flight.
//
// It removes every service subscription first, so an open frame published
// afterwards reaches no subscriber and the client observes NATS's no-responders
// status message, which maps to CodeUnavailable. Each active call is then ended
// with an end frame carrying CodeUnavailable, and its handler context is
// canceled. The end frames are flushed before Shutdown waits, so a caller that
// closes the connection right after it returns cannot discard them.
//
// Shutdown waits for the handlers to return or for ctx to expire, whichever
// comes first. It is idempotent and safe to call concurrently: every caller
// waits for the same completion. It never closes the NATS connection.
//
// Shutdown publishes no drain or goaway broadcast (ADR-020): NATS has no
// connection-level RPC channel, and queue groups already choose the instance,
// so Unavailable is the only shutdown signal a client can act on.
func (s *Service) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	first := !s.closed
	s.closed = true
	s.closeDrainedLocked()
	s.mu.Unlock()

	if first {
		subs := s.takeSubscriptions()
		streams := s.snapshotStreams()
		for _, stream := range streams {
			stream.abortWith(errorf(connect.CodeUnavailable, "server is shutting down"))
		}
		if len(subs) > 0 || len(streams) > 0 {
			s.flushShutdown(ctx)
		}
	}

	// Completion wins over an expired ctx: a caller that arrives after the
	// last handler returned must not report a failure.
	select {
	case <-s.drained:
		return nil
	default:
	}
	select {
	case <-s.drained:
		return nil
	case <-ctx.Done():
		select {
		case <-s.drained:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// closeDrainedLocked closes drained once Shutdown has started and no calls
// remain, waking every Shutdown caller. The caller must hold mu.
func (s *Service) closeDrainedLocked() {
	if s.closed && len(s.streams) == 0 {
		s.drainedOnce.Do(func() { close(s.drained) })
	}
}

// flushShutdown makes the UNSUB and end frames visible to the NATS server
// before Shutdown returns. The caller's ctx bounds the round trip when it has a
// deadline; a connection error is ignored because the connection belongs to the
// caller and may already be closing.
func (s *Service) flushShutdown(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	if _, ok := ctx.Deadline(); ok {
		_ = s.conn.FlushWithContext(ctx)
		return
	}
	_ = s.conn.FlushTimeout(mountFlushTimeout)
}

// takeSubscriptions removes the service subscriptions and returns the ones it
// removed, so the caller can flush once for the unsubscribes and its own
// publishes.
func (s *Service) takeSubscriptions() []*nats.Subscription {
	s.mu.Lock()
	subs := s.subs
	s.subs = nil
	s.mu.Unlock()
	for _, subscription := range subs {
		_ = subscription.Unsubscribe()
	}
	return subs
}

// unsubscribeAll removes the service subscriptions and flushes, so the removal
// is visible to other connections. It is used by the Mount failure paths; the
// shutdown path flushes once for both the unsubscribes and the end frames.
func (s *Service) unsubscribeAll() {
	if subs := s.takeSubscriptions(); len(subs) > 0 {
		_ = s.conn.FlushTimeout(mountFlushTimeout)
	}
}

// snapshotStreams returns the calls in flight.
func (s *Service) snapshotStreams() []*serverStream {
	s.mu.Lock()
	defer s.mu.Unlock()
	streams := make([]*serverStream, 0, len(s.streams))
	for stream := range s.streams {
		streams = append(streams, stream)
	}
	return streams
}
