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
	wg        sync.WaitGroup

	mu      sync.Mutex
	streams map[*serverStream]struct{}
	closed  bool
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
// Every subscription is removed first, so an open frame published afterwards
// reaches no subscriber and the client observes NATS's no-responders status
// message, which maps to CodeUnavailable. Then each active call is ended with
// CodeUnavailable and its handler context is canceled. Shutdown waits for the
// handlers to return, or for ctx to expire.
//
// The NATS connection is left open.
func (s *Service) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	s.unsubscribeAll()
	for _, stream := range s.snapshotStreams() {
		stream.abortWith(errorf(connect.CodeUnavailable, "server is shutting down"))
	}

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// unsubscribeAll removes the service subscriptions. A flush afterwards makes
// the removal visible to other connections.
func (s *Service) unsubscribeAll() {
	s.mu.Lock()
	subs := s.subs
	s.subs = nil
	s.mu.Unlock()
	for _, subscription := range subs {
		_ = subscription.Unsubscribe()
	}
	if len(subs) > 0 {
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
