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
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
)

// ProtocolName is the value this transport reports in
// [connect.CallInfo.Protocol]. It is distinct from the HTTP transport protocol
// names (connect, grpc, grpcweb), so interceptors and metrics that branch on
// the protocol need a case for it.
const ProtocolName = "nats"

// mountFlushTimeout bounds the round trip Mount performs so that a freshly
// created subscription is known to the NATS server before Mount returns.
const mountFlushTimeout = 10 * time.Second

const (
	// pendingCancelTTL bounds how long a cancellation broadcast for an
	// unregistered unary stream ID is retained so it can still cancel a request
	// whose dispatch raced the cancel on another subscription goroutine.
	pendingCancelTTL = 5 * time.Second
	// pendingCancelLimit bounds the pending cancellation table under a flood of
	// unknown stream IDs. New entries are dropped once the limit is reached and
	// no expired entry can be evicted.
	pendingCancelLimit = 1024
	// pendingCancelPruneInterval bounds how often a full table scans for
	// expired entries while holding mu. Each scan walks up to pendingCancelLimit
	// entries; without the bound every unmatched cancellation during a flood
	// would pay that walk under mu. Between scans a new entry is dropped, the
	// same bounded fallback as a genuinely full table.
	pendingCancelPruneInterval = 100 * time.Millisecond
)

// pendingCancelKey scopes a cancellation broadcast to one service and stream
// ID, matching the routing rule in dispatchCancel.
type pendingCancelKey struct {
	service  string
	streamID string
}

// Service is a running set of NATS subscriptions that dispatch RPCs to a
// connect.Server.
//
// Mount creates one subscription per registered service, on the service's
// subject wildcard. Every instance sharing the queue group receives one copy of
// each open frame, so they split the call load; instances in different groups
// each receive every frame and would answer it independently.
//
// With WithMicroDiscovery, Mount also creates one $SRV.> subscription that
// answers the NATS micro control verbs for every mounted service.
//
// A Service never closes the NATS connection it was given: connections are
// owned by the caller and may be shared with other users.
type Service struct {
	conn   *nats.Conn
	server *connect.Server
	opts   *options
	routes map[string]connect.Spec
	// owners maps a subject to the service that registered it. Service names may
	// nest, so one request can reach several subscriptions; the single-message
	// form has no procedure header to tell an owner from a bystander, and this
	// table does.
	owners map[string]string
	// queueGroups is the queue group each service was subscribed with. The group
	// is fixed at Mount, but deriving it per call concatenated base+service and
	// allocated a new string on every request just to report CallInfo.QueueGroup.
	queueGroups map[string]string
	subs        []*nats.Subscription
	sem         callLimiter
	keepalive   *keepaliveLoop

	// poolPrefix roots every request inbox this instance hands out:
	// <inboxPrefix>.<instanceToken>. The client learns the full subject from
	// ready. In the frame form the server owns the request inbox, so credit, cancel,
	// and close-send can only reach the instance that accepted the open.
	//
	// instanceID roots poolPrefix, so it is a routing token: every request
	// inbox this instance hands out starts with it. microID is a separate token
	// the discovery adapter publishes as the service id; keeping the two apart
	// means reading $SRV responses never reveals a routing token. started is the
	// Mount time the adapter reports in STATS.
	instanceID string
	microID    string
	started    time.Time
	poolPrefix string
	poolSub    *nats.Subscription
	// poolFrames is the connection buffer for the whole instance. Messages are
	// demultiplexed to a per-call queue and never block the NATS callback.
	poolFrames chan *nats.Msg
	// poolGone closes when the pool subscription disappears: Shutdown ran, the
	// connection closed, or NATS closed the subscription.
	poolGone     chan struct{}
	poolGoneOnce sync.Once
	// poolDone closes when the demux goroutine has exited.
	poolDone chan struct{}
	// poolRoutes maps a route token to its call without taking mu on the
	// delivery path. Entries are added by register and removed by cleanup.
	poolRoutes sync.Map
	// cancelRoutes maps a client stream token to a single-message unary call. It
	// is written by dispatchUnary and read by dispatchCancel, both on NATS
	// callback goroutines. mu guards it together with unaryLive, so a call is
	// counted and routed under one lock and Shutdown can read both at once.
	cancelRoutes map[string]*serverUnaryCall
	// pendingCancels remembers cancellation broadcasts whose unary request has
	// not registered yet. NATS delivers the method and _cancel subjects on
	// separate subscription goroutines, so an immediate cancel published after
	// a request can run before dispatchUnary registers its route. Entries are
	// bounded by pendingCancelLimit and expire after pendingCancelTTL; mu guards
	// the table together with cancelRoutes.
	pendingCancels map[pendingCancelKey]time.Time
	// pendingCancelPruneAt records when a full pendingCancels table last scanned
	// for expired entries. It throttles that scan so an unmatched-cancel flood
	// cannot hold mu for a full-table walk on every message. Guarded by mu.
	pendingCancelPruneAt time.Time
	// unaryLive counts single-message unary calls. It is guarded by mu because
	// Shutdown waits for it.
	unaryLive int

	mu      sync.Mutex
	streams map[*serverStream]struct{}
	// closed reports that Shutdown has started. It is atomic so the dispatch
	// fast path can test it without taking mu; writers still hold mu so the
	// drained check reads a stable snapshot.
	closed atomic.Bool
	// poolClosed reports that the pool is gone, so no new call can be routed.
	poolClosed bool
	// drained closes once Shutdown has started and the last in-flight call has
	// finished. Every Shutdown caller waits on it, so concurrent calls observe
	// the same completion without extra goroutines.
	drained     chan struct{}
	drainedOnce sync.Once
	// teardownDone closes when the first Shutdown caller has unsubscribed and
	// flushed. A concurrent caller waits for it as well: drained alone can
	// close before the end frames are on the wire, and a caller that then
	// closes the connection would discard them.
	teardownDone chan struct{}
	teardownOnce sync.Once
}

// Mount subscribes to every service registered on server and returns the
// running Service. The subscriptions are flushed before Mount returns, so a
// client may issue calls immediately.
//
// Mount is setup-time work: server.Register must not run concurrently with it.
// If any subscription fails, the subscriptions already created are removed and
// Mount returns the error, leaving no partially mounted service behind.
//
//nolint:gocyclo,funlen // the construction order is the safety property; a split hides pool-before-methods.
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
	// Capture the connection's last asynchronous error before any subscription
	// is requested. openPool's own check snapshots LastError after the method
	// and micro subscriptions have already been requested, so a denied method
	// subject would otherwise leave a service that answers nothing while Mount
	// reported success.
	previousErr := conn.LastError()
	warnReadLimitAboveMaxPayload(conn, opts)
	warnLargeMemoryBudget(conn, opts)
	warnCallDurationUnbounded(opts)

	routes := make(map[string]connect.Spec)
	owners := make(map[string]string)
	byService := make(map[string][]connect.Spec)
	for spec := range server.Specs() {
		subject, routeErr := subjectForProcedure(opts.subjectPrefix, spec.Procedure)
		if routeErr != nil {
			return nil, fmt.Errorf("connectnats: mount %q: %w", spec.Procedure, routeErr)
		}
		if _, duplicate := routes[subject]; duplicate {
			return nil, fmt.Errorf("connectnats: procedure %q and another method map to subject %q", spec.Procedure, subject)
		}
		service, method, _ := splitProcedure(spec.Procedure)
		if reservedCancelMethod(method) {
			return nil, errorf(
				connect.CodeInvalidArgument,
				"connectnats: mount %q: method %q is reserved for call cancellation",
				spec.Procedure, method,
			)
		}
		routes[subject] = spec
		owners[subject] = service
		byService[service] = append(byService[service], spec)
	}
	services := make([]string, 0, len(byService))
	for service := range byService {
		services = append(services, service)
	}
	sort.Strings(services)
	queueGroups := make(map[string]string, len(services))
	for _, name := range services {
		queueGroups[name] = queueGroupFor(opts.queueGroup, name)
	}

	var plan *microPlan
	var microID string
	if opts.micro != nil {
		plan, err = newMicroPlan(opts, byService)
		if err != nil {
			return nil, err
		}
		// The id a monitor sees must not be the token an inbox is addressed
		// with, so discovery gets its own random value.
		microID = randomToken()
	}

	started := time.Now().UTC()
	instanceID := randomToken()
	var recorder *microRecorder
	if plan != nil {
		recorder = newMicroRecorder(plan, started)
		// opts is freshly built above and immutable once the Service exists:
		// dispatch reads opts.metrics from its first request callback, so the
		// discovery metrics are composed in place before any subscription can
		// deliver an open. Do not copy the struct: options now holds the
		// callbackPanic counter, which must not be duplicated.
		opts.metrics = composeMicroMetrics(opts.metrics, recorder)
	}
	service := &Service{
		conn:         conn,
		server:       server,
		opts:         opts,
		routes:       routes,
		owners:       owners,
		queueGroups:  queueGroups,
		sem:          newCallLimiter(opts.maxConcurrent),
		keepalive:    newKeepaliveLoop(opts.keepaliveInterval, opts.keepaliveTimeout, opts.streamIdleTimeout),
		instanceID:   instanceID,
		microID:      microID,
		started:      started,
		poolPrefix:   opts.inboxPrefix + "." + instanceID + ".",
		poolFrames:   make(chan *nats.Msg, poolQueueCapacity(opts)),
		poolGone:     make(chan struct{}),
		cancelRoutes: make(map[string]*serverUnaryCall),
		poolDone:     make(chan struct{}),
		streams:      make(map[*serverStream]struct{}),
		drained:      make(chan struct{}),
		teardownDone: make(chan struct{}),
	}
	// The request-inbox pool comes first: ready names an inbox rooted in
	// poolPrefix, so the subscription has to exist before any method
	// subscription can accept an open. Mount flushes once at the end.
	if err := service.openPool(); err != nil {
		service.unsubscribeAll()
		return nil, err
	}
	for _, name := range services {
		subject := serviceSubject(opts.subjectPrefix, name)
		subscription, subErr := conn.QueueSubscribe(
			subject,
			queueGroups[name],
			func(msg *nats.Msg) {
				service.dispatch(name, msg)
			},
		)
		if subErr != nil {
			service.unsubscribeAll()
			return nil, fmt.Errorf("connectnats: subscribe %q: %w", subject, subErr)
		}
		service.addSubscription(subscription)
	}
	// The cancellation subtree is a plain subscription, not a queue group:
	// a replica must see every cancel because it cannot know which replica
	// the queue group picked. The handler only does a map lookup.
	for _, name := range services {
		cancelSubject := cancelServiceSubject(opts.subjectPrefix, name)
		cancelSub, cancelErr := conn.Subscribe(cancelSubject, func(msg *nats.Msg) {
			service.dispatchCancel(msg)
		})
		if cancelErr != nil {
			service.unsubscribeAll()
			return nil, fmt.Errorf("connectnats: subscribe %q: %w", cancelSubject, cancelErr)
		}
		service.addSubscription(cancelSub)
	}
	// Discovery is a plain subscription, not a queue group: every instance must
	// answer with its own id, and a monitor that asks for one service expects one
	// reply per instance. The callback only reads the immutable plan.
	if plan != nil {
		control := &microServer{
			opts:     opts,
			id:       microID,
			plan:     plan,
			recorder: recorder,
		}
		microSub, microErr := conn.Subscribe(microControlPrefix+".>", control.dispatch)
		if microErr != nil {
			service.unsubscribeAll()
			return nil, fmt.Errorf("connectnats: subscribe %q: %w", microControlPrefix+".>", microErr)
		}
		service.addSubscription(microSub)
	}
	if err := service.flushMount(previousErr); err != nil {
		service.unsubscribeAll()
		return nil, err
	}
	return service, nil
}

// openPool creates the request-inbox pool subscription. Every call this
// instance accepts is addressed through one wildcard subscription,
// <inboxPrefix>.<instanceToken>.*.req, so the subscription footprint does not
// grow with concurrency.
//
// Mount calls this before the method subscriptions and flushes once at the end.
// A rejected pool is reported there instead of surfacing later as a call that
// never receives its follow-up frames: nats.go delivers the SUB error at
// connection level, so a flush and a LastError comparison are the only signal.
func (s *Service) openPool() error {
	subject := s.poolPrefix + "*." + inboxRequestSuffix
	sub, err := subscribePool(s.conn, subject, s.poolFrames, func(string) {
		s.onPoolClosed()
	}, "request inbox pool")
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.poolSub = sub
	s.mu.Unlock()
	go s.runPool(sub.Dropped)
	return nil
}

// addSubscription records one subscription Mount created. A dispatch may
// already be running, and SubscriptionCount reads the slice, so the append
// takes the same lock as the readers.
func (s *Service) addSubscription(sub *nats.Subscription) {
	s.mu.Lock()
	s.subs = append(s.subs, sub)
	s.mu.Unlock()
}

// flushMount makes every subscription Mount created visible to the NATS server
// before a client can open a call, and reports a subscription the server
// rejected. previous is the connection's LastError taken before the first
// subscription was requested, so an unrelated older error is not blamed.
func (s *Service) flushMount(previous error) error {
	flushCtx, flushCancel := context.WithTimeout(context.Background(), mountFlushTimeout)
	flushErr := s.conn.FlushWithContext(flushCtx)
	flushCancel()
	if flushErr != nil {
		return errorf(connect.CodeUnavailable, "flush service subscriptions: %v", flushErr).WithCause(flushErr)
	}
	if s.poolSub == nil {
		return nil
	}
	return poolRejection(s.opts, s.conn, s.poolSub, s.poolSub.Subject, previous, s.conn.LastError(), "service subscriptions")
}

// onPoolClosed records that the subscription is gone. It runs on the
// connection's close path with the connection lock held, so it only signals the
// demux goroutine (ADR-023).
func (s *Service) onPoolClosed() {
	s.poolGoneOnce.Do(func() { close(s.poolGone) })
}

// nextPoolDrop folds a cumulative nats.go drop counter into the demux loop.
// Dropped never decreases, so an unchanged or stale reading must not report the
// same loss twice; a new reading invalidates every call that was in flight.
func nextPoolDrop(last, current int, err error) (int, bool) {
	if err != nil || current <= last {
		return last, false
	}
	return current, true
}

// runPool demultiplexes the request-inbox pool until it disappears. Messages
// are routed by the server-generated route token only; Connect-Stream stays a
// diagnostic header and is never trusted for addressing. dropped is taken from
// the subscription passed by openPool, so the demux never reads a field that
// Shutdown clears (ADR-023).
//
// A transient drop inside nats.go is not the same as the subscription going
// away: the calls that were in flight cannot know which frames went missing,
// but new calls still have a working pool and must keep working (ADR-029 §8).
func (s *Service) runPool(dropped func() (int, error)) {
	defer close(s.poolDone)
	var lastDropped int
	for {
		select {
		case <-s.poolGone:
			s.closePool(errorf(connect.CodeUnavailable, "request inbox pool closed"))
			return
		case msg := <-s.poolFrames:
			current, err := dropped()
			if next, changed := nextPoolDrop(lastDropped, current, err); changed {
				lastDropped = next
				s.abortStreams(errorf(
					connect.CodeDataLoss,
					"request inbox pool dropped %d messages", next,
				))
			}
			s.dispatchPool(msg)
		}
	}
}

// dispatchPool delivers one pool message to its call without blocking. A call
// that is no longer registered has already published its end frame, so dropping
// the message here is safe.
func (s *Service) dispatchPool(msg *nats.Msg) {
	rest, ok := strings.CutPrefix(msg.Subject, s.poolPrefix)
	if !ok {
		return
	}
	token, ok := strings.CutSuffix(rest, "."+inboxRequestSuffix)
	if !ok || token == "" || strings.Contains(token, ".") {
		return
	}
	value, ok := s.poolRoutes.Load(token)
	if !ok {
		return
	}
	stream, ok := value.(*serverStream)
	if !ok {
		return
	}
	stream.deliver(msg)
}

// abortStreams ends every registered call with err. It does not close the pool:
// a transient nats.go drop invalidates the calls that were already in flight,
// but later calls still have a working subscription and must be served.
func (s *Service) abortStreams(err *connect.Error) {
	s.mu.Lock()
	streams := make([]*serverStream, 0, len(s.streams))
	for stream := range s.streams {
		streams = append(streams, stream)
	}
	s.mu.Unlock()
	for _, stream := range streams {
		stream.abortWith(err)
	}
}

// closePool ends every registered call and refuses new ones. It is reserved for
// the subscription actually going away: Shutdown, a closed connection, or NATS
// closing the subscription. Closing the pool also ends single-message unary
// calls: unlike a frame stream, a unary call has no keepalive or pool frame to
// observe the loss, and a client cannot receive a response or cancel once the
// pool is gone.
func (s *Service) closePool(err *connect.Error) {
	s.mu.Lock()
	s.poolClosed = true
	s.pendingCancels = nil
	s.pendingCancelPruneAt = time.Time{}
	if s.closed.Load() {
		// Shutdown set closed before unsubscribing the pool, so it owns
		// aborting every call with its own Unavailable message. Returning here
		// avoids racing it with a second abort path.
		s.mu.Unlock()
		return
	}
	streams := make([]*serverStream, 0, len(s.streams))
	for stream := range s.streams {
		streams = append(streams, stream)
	}
	calls := make([]*serverUnaryCall, 0, len(s.cancelRoutes))
	for _, call := range s.cancelRoutes {
		calls = append(calls, call)
	}
	s.mu.Unlock()
	for _, stream := range streams {
		stream.abortWith(err)
	}
	for _, call := range calls {
		call.abortWith(err)
	}
}

// SubscriptionCount returns the number of NATS subscriptions this service
// owns: one request-inbox pool, plus one method subscription and one
// cancellation subscription per registered service. When micro discovery is
// enabled it also includes the single $SRV.> subscription. It is zero after
// Shutdown or once the pool subscription has closed. The connection may carry
// subscriptions created by other users; only the ones Mount created are
// counted.
func (s *Service) SubscriptionCount() int {
	select {
	case <-s.poolGone:
		return 0
	default:
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	count := len(s.subs)
	if s.poolSub != nil {
		count++
	}
	return count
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
	first := !s.closed.Load()
	s.closed.Store(true)
	if first {
		s.pendingCancels = nil
		s.pendingCancelPruneAt = time.Time{}
	}
	s.closeDrainedLocked()
	s.mu.Unlock()

	if first {
		subs := s.takeSubscriptions()
		streams := s.snapshotStreams()
		calls := s.snapshotUnaryCalls()
		for _, stream := range streams {
			stream.abortWith(errorf(connect.CodeUnavailable, "server is shutting down"))
		}
		for _, call := range calls {
			call.abortWith(errorf(connect.CodeUnavailable, "server is shutting down"))
		}
		if len(subs) > 0 || len(streams) > 0 || len(calls) > 0 {
			s.flushShutdown(ctx)
		}
		s.teardownOnce.Do(func() { close(s.teardownDone) })
	} else {
		// drained can close before the first caller has flushed the end frames.
		// Waiting for teardownDone gives every caller the same guarantee: a
		// connection closed right after Shutdown returns cannot discard them.
		// The wait is bounded by the flush timeout, and a caller whose own ctx
		// expired is released instead of being held past its deadline.
		select {
		case <-s.teardownDone:
		case <-ctx.Done():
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
			s.logShutdownResidue()
			return ctx.Err()
		}
	}
}

// logShutdownResidue reports the calls Shutdown is still waiting on when its
// context expires. All three counts are read under one lock, so the record is
// a single instant rather than three samples. The record explains the residue;
// it is not an audit trail.
func (s *Service) logShutdownResidue() {
	s.mu.Lock()
	streams, unaryCalls, cancelRoutes := len(s.streams), s.unaryLive, len(s.cancelRoutes)
	s.mu.Unlock()
	s.opts.logShutdownResidue(streams, unaryCalls, cancelRoutes)
}

// closeDrainedLocked closes drained once Shutdown has started and no calls
// remain, waking every Shutdown caller. The caller must hold mu.
func (s *Service) closeDrainedLocked() {
	if s.closed.Load() && len(s.streams) == 0 && s.unaryLive == 0 {
		s.drainedOnce.Do(func() { close(s.drained) })
	}
}

// flushShutdown makes the UNSUB and end frames visible to the NATS server
// before Shutdown returns. The round trip is always bounded by
// mountFlushTimeout as well as by the caller's ctx, so a stuck connection can
// never hold Shutdown past its deadline. A connection error is ignored because
// the connection belongs to the caller and may already be closing.
func (s *Service) flushShutdown(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	flushCtx, cancel := context.WithTimeout(ctx, mountFlushTimeout)
	defer cancel()
	_ = s.conn.FlushWithContext(flushCtx)
}

// takeSubscriptions removes the service subscriptions and returns the ones it
// removed, so the caller can flush once for the unsubscribes and its own
// publishes. The request-inbox pool is removed with them.
func (s *Service) takeSubscriptions() []*nats.Subscription {
	s.mu.Lock()
	subs := s.subs
	s.subs = nil
	poolSub := s.poolSub
	s.poolSub = nil
	s.mu.Unlock()
	if poolSub != nil {
		subs = append(subs, poolSub)
	}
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
