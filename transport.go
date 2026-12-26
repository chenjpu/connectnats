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
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
)

// minPoolQueue is the smallest response-inbox pool buffer. The demux goroutine
// drains it into per-stream queues, so it only needs room for a burst that
// arrives while the goroutine is scheduled out. Sizing it independently of
// WithReadBuffer keeps a small per-stream buffer from turning every GC pause
// into a pool-level slow-consumer drop.
const minPoolQueue = 256

// maxSubjectCache bounds Transport's procedure-to-open-subject cache. Generated
// clients have a fixed method surface, but a transport can also be driven with
// names taken from outside, and that set has no natural bound. Past this limit
// new procedures are not cached; lookups keep working by recomputing the
// subject, only slower.
const maxSubjectCache = 4096

// Transport is a connect.Transport that sends RPCs over NATS.
//
// A Transport owns one response-inbox subscription for all of its calls:
// NewTransport subscribes to <inboxPrefix>.<transportToken>.*.resp and flushes
// it once, and every call publishes to its own token under that tree. Messages
// are demultiplexed by subject token, so the subscription footprint is constant
// in the number of concurrent calls. A Transport owns no NATS connection: the
// caller passes one in and keeps ownership of it, so Close and Shutdown never
// close the connection. A single Transport is safe for concurrent use.
//
// A Transport does own its streams. Close ends every in-flight call and
// releases the pool subscription; Shutdown does the same and waits for the
// calls to unwind, bounded by its context. An opening call keeps the pool route
// for the protocol.md §10.5 grace period so an in-flight ready can still be
// canceled; Close and the successful Shutdown path therefore keep the pool
// subscription until those streams release. Calls ended this way report
// CodeCanceled, which connect's retry policy does not retry. After Close or
// Shutdown, NewClientStream fails with CodeCanceled until the Transport is
// rebuilt.
type Transport struct {
	conn      *nats.Conn
	opts      *options
	keepalive *keepaliveLoop
	// sem bounds concurrently open client streams; nil means unlimited.
	sem callLimiter

	// Response inbox pool. poolPrefix ends with a dot, so a stream subject is
	// poolPrefix + streamID + ".resp".
	poolPrefix string
	poolSub    *nats.Subscription
	poolFrames chan *nats.Msg
	// poolGone closes when the pool subscription disappears: the connection
	// closed, Close ran, or the subscription was rejected at runtime.
	poolGone          chan struct{}
	poolGoneOnce      sync.Once
	poolStopOnce      sync.Once
	poolStopWatchOnce sync.Once
	// poolDone closes when the demux goroutine has exited.
	poolDone chan struct{}
	// routesMu guards routes. The delivery path takes it for reading, while
	// attach and detach take it for writing; a per-message lookup therefore
	// never waits on the Transport's own mu. attach holds mu and then takes
	// routesMu; no path takes them in the opposite order.
	routesMu sync.RWMutex
	// routes maps a stream token to its call. Entries are added by attach and
	// removed by detach.
	routes map[string]clientCall
	// subjects caches the open subject of each procedure this transport has
	// called. Generated clients fix the procedure per RPC, so the key space is
	// the application's method surface, not traffic, and entries never need
	// eviction. Invalid procedures are not cached. A transport used as a
	// gateway sees names from outside, so the cache stops admitting entries at
	// maxSubjectCache; past that point every call recomputes the subject.
	subjects sync.Map
	// subjectMu serialises admission. The counter and the map are updated
	// together under it, so concurrent callers cannot each observe room for
	// one more entry and overshoot maxSubjectCache. Cache hits stay lock-free.
	subjectMu sync.Mutex
	// subjectCount is the number of entries this transport inserted into
	// subjects. It never exceeds maxSubjectCache and is only written on the
	// admission path; reads are lock-free.
	subjectCount atomic.Int32

	mu     sync.Mutex
	closed bool
	// poolClosed reports that the pool subscription is gone, so a new call
	// cannot be answered.
	poolClosed bool
	// pending counts streams that reserved a slot but have not attached yet,
	// so Close cannot return while a call is still being set up.
	pending int
	// streams holds every attached call, which is what Close aborts. A call is
	// either a frame-based clientStream or a single-message unaryCall.
	streams map[string]clientCall
	// drained closes once the transport is closed and no stream is left.
	drained     chan struct{}
	drainedOnce sync.Once
}

var _ connect.Transport = (*Transport)(nil)

// clientCall is the part of a client-side call the transport needs for
// routing and shutdown. Both the frame-based clientStream and the
// single-message unaryCall implement it.
type clientCall interface {
	deliver(*nats.Msg)
	abort(error)
	id() string
}

// clientCallCloser is implemented by frame streams that keep the opening
// grace route when Transport.Close or Shutdown ends them. Calls without it
// (unary) take the immediate abort path.
type clientCallCloser interface {
	closeByTransport(error)
}

// NewTransport returns a Transport that publishes calls over conn. The options
// configure codecs, compression, the receive window, size limits, and the cap
// on concurrently open streams; the server-only options (queue group) are
// ignored.
//
// NewTransport subscribes to the response-inbox pool and flushes it before
// returning, so the first call cannot race the subscription. A rejected
// subscription is reported immediately as CodePermissionDenied (ACL) or
// CodeResourceExhausted (max_subscriptions) instead of surfacing later as a
// call that never completes.
func NewTransport(conn *nats.Conn, options ...Option) (*Transport, error) {
	if conn == nil {
		return nil, errors.New("connectnats: NewTransport requires a NATS connection")
	}
	opts, err := newOptions(options)
	if err != nil {
		return nil, err
	}
	warnReadLimitAboveMaxPayload(conn, opts)
	transport := &Transport{
		conn:       conn,
		opts:       opts,
		keepalive:  newKeepaliveLoop(opts.keepaliveInterval, opts.keepaliveTimeout, 0),
		sem:        newCallLimiter(opts.maxConcurrent),
		poolPrefix: opts.inboxPrefix + "." + randomToken() + ".",
		poolFrames: make(chan *nats.Msg, poolQueueCapacity(opts)),
		poolGone:   make(chan struct{}),
		poolDone:   make(chan struct{}),
		streams:    make(map[string]clientCall),
		routes:     make(map[string]clientCall),
		drained:    make(chan struct{}),
	}
	if err := transport.openPool(); err != nil {
		return nil, err
	}
	return transport, nil
}

// poolQueueCapacity is the pool buffer size: at least minPoolQueue, otherwise
// the configured read buffer.
func poolQueueCapacity(opts *options) int {
	if opts.readBuffer > minPoolQueue {
		return opts.readBuffer
	}
	return minPoolQueue
}

// openPool creates and flushes the one subscription every call shares.
func (t *Transport) openPool() error {
	subject := t.poolPrefix + "*." + inboxResponseSuffix
	sub, err := openPoolSubscription(t.opts, t.conn, subject, t.poolFrames, func(string) {
		t.onPoolClosed()
	}, "response inbox pool")
	if err != nil {
		return err
	}
	t.poolSub = sub
	go t.runPool(sub.Dropped)
	return nil
}

// subscribePool creates one inbox-pool subscription. It does not flush: a
// caller that creates more subscriptions flushes once afterwards, so nothing is
// visible to the server before the set is complete.
func subscribePool(
	conn *nats.Conn,
	subject string,
	frames chan *nats.Msg,
	onClosed func(string),
	what string,
) (*nats.Subscription, error) {
	sub, err := conn.ChanSubscribe(subject, frames)
	if err != nil {
		return nil, errorf(connect.CodeUnavailable, "subscribe %s %q: %v", what, subject, err).WithCause(err)
	}
	sub.SetClosedHandler(onClosed)
	return sub, nil
}

// flushPool flushes the connection after a pool subscription exists and maps a
// rejected subscription to a Connect error. previous is conn.LastError taken
// before the subscription was requested. On failure the subscription is
// removed, so the caller does not have to.
func flushPool(opts *options, conn *nats.Conn, previous error, what string, subject string, sub *nats.Subscription) error {
	flushCtx, flushCancel := context.WithTimeout(context.Background(), mountFlushTimeout)
	flushErr := conn.FlushWithContext(flushCtx)
	flushCancel()
	if flushErr != nil {
		_ = sub.Unsubscribe()
		return errorf(connect.CodeUnavailable, "flush %s %q: %v", what, subject, flushErr).WithCause(flushErr)
	}
	if rejected := poolRejection(opts, conn, sub, subject, previous, conn.LastError(), what); rejected != nil {
		_ = sub.Unsubscribe()
		return rejected
	}
	return nil
}

// poolProbeTimeout bounds the probe that tells a repeated pool rejection apart
// from the one LastError already recorded. A healthy pool answers within one
// round trip, so the bound only limits how long a genuinely rejected pool
// delays the error it must report.
const poolProbeTimeout = time.Second

// poolProbePoll is how often the probe checks whether the message arrived.
const poolProbePoll = time.Millisecond

// probePoolSubscription reports whether sub receives a message published to its
// own subject. It resolves the case where the connection's LastError cannot: a
// second rejection of the same class compares equal to the older value, because
// nats.go stores one sentinel per class. The probe replaces the subscription's
// wildcard with a fresh random token, so no call can own the address; every
// demux drops the message as an unknown token. A rejected subscription never
// receives it, which is the point.
func probePoolSubscription(conn *nats.Conn, sub *nats.Subscription, subject string) (bool, error) {
	probe := strings.Replace(subject, "*", randomToken(), 1)
	before, _ := sub.Delivered()
	if err := conn.Publish(probe, nil); err != nil {
		return false, err
	}
	// Flush proves the server processed the PUB, so a message that the
	// subscription is entitled to has already been written to this connection.
	flushCtx, flushCancel := context.WithTimeout(context.Background(), mountFlushTimeout)
	flushErr := conn.FlushWithContext(flushCtx)
	flushCancel()
	if flushErr != nil {
		return false, flushErr
	}
	for waited := time.Duration(0); waited < poolProbeTimeout; waited += poolProbePoll {
		if delivered, _ := sub.Delivered(); delivered > before {
			return true, nil
		}
		time.Sleep(poolProbePoll)
	}
	return false, nil
}

// openPoolSubscription creates one inbox-pool subscription and flushes it, so
// the caller only starts calls after the subscription exists. A rejected pool is
// reported there instead of surfacing later as a call that never receives its
// follow-up frames: nats.go delivers the SUB error at connection level, so a
// flush and a LastError comparison are the only signal. what names the pool in
// messages.
func openPoolSubscription(
	opts *options,
	conn *nats.Conn,
	subject string,
	frames chan *nats.Msg,
	onClosed func(string),
	what string,
) (*nats.Subscription, error) {
	// LastError is connection-scoped, so remember the current value to tell a
	// rejection of this subscription apart from an older, unrelated error.
	previous := conn.LastError()
	sub, err := subscribePool(conn, subject, frames, onClosed, what)
	if err != nil {
		return nil, err
	}
	if err := flushPool(opts, conn, previous, what, subject, sub); err != nil {
		return nil, err
	}
	return sub, nil
}

// poolRejection maps an asynchronous SUB error that appeared while a pool
// subscription was being set up. nats.go delivers both codes connection-wide,
// without a subject, so this is the only point where a rejected pool can be
// detected. what names the pool in the error message.
//
// current is compared with previous, the connection's LastError before the
// subscription was requested, so an older unrelated error is not blamed. The
// comparison cannot be exact: nats.go stores one sentinel for every rejection of
// a class, so a repeated rejection compares equal to the older value. Only a
// probe of the subscription itself can tell the two apart, and it must, because
// LastError never clears: without it, a mount on such a connection would either
// fail a healthy pool or accept a missing one.
func poolRejection(o *options, conn *nats.Conn, sub *nats.Subscription, subject string, previous, current error, what string) error {
	if current == nil {
		return nil
	}
	if previous != nil && errors.Is(current, previous) {
		switch {
		case errors.Is(current, nats.ErrMaxSubscriptionsExceeded),
			errors.Is(current, nats.ErrPermissionViolation):
			delivered, probeErr := probePoolSubscription(conn, sub, subject)
			if probeErr != nil {
				return errorf(connect.CodeUnavailable, "probe %s %q: %v", what, subject, probeErr).WithCause(probeErr)
			}
			if delivered {
				return nil
			}
			o.logPoolRejectionAmbiguous(what, current)
		default:
			// A repeated connection-level error is not a subscription
			// rejection; the flush above would have failed if it mattered.
			return nil
		}
	}
	switch {
	case errors.Is(current, nats.ErrMaxSubscriptionsExceeded):
		return errorf(connect.CodeResourceExhausted, "NATS rejected the %s: %v", what, current).WithCause(current)
	case errors.Is(current, nats.ErrPermissionViolation):
		return errorf(connect.CodePermissionDenied, "NATS denied the %s: %v", what, current).WithCause(current)
	default:
		return nil
	}
}

// onPoolClosed records that the subscription is gone. It runs on the
// connection's close path with the connection lock held, so it only signals the
// demux goroutine (ADR-023).
func (t *Transport) onPoolClosed() {
	t.poolGoneOnce.Do(func() { close(t.poolGone) })
}

// runPool demultiplexes the pool until it disappears. Messages are routed by
// stream token only; Connect-Stream is a diagnostic header and is never trusted
// for addressing. dropped is taken from the subscription passed by openPool, so
// the demux never reads a field Close clears.
//
// A transient drop inside nats.go is not the same as the subscription going
// away: the calls that were in flight cannot know which messages went missing,
// but new calls still have a working pool and must keep working. This mirrors
// the service-side rule in server.go.
func (t *Transport) runPool(dropped func() (int, error)) {
	defer close(t.poolDone)
	var lastDropped int
	for {
		select {
		case <-t.poolGone:
			t.abortAll(errorf(connect.CodeUnavailable, "NATS connection closed"))
			return
		case msg := <-t.poolFrames:
			current, err := dropped()
			if next, changed := nextPoolDrop(lastDropped, current, err); changed {
				lastDropped = next
				t.abortStreams(errorf(
					connect.CodeDataLoss,
					"response inbox pool dropped %d messages", next,
				))
			}
			t.dispatch(msg)
		}
	}
}

// dispatch delivers one pool message to its stream without blocking. A stream
// that is no longer registered absorbed the message with its end frame and its
// channel was already drained, so dropping it here is safe.
func (t *Transport) dispatch(msg *nats.Msg) {
	rest, ok := strings.CutPrefix(msg.Subject, t.poolPrefix)
	if !ok {
		return
	}
	streamID, ok := strings.CutSuffix(rest, "."+inboxResponseSuffix)
	if !ok || streamID == "" || strings.Contains(streamID, ".") {
		return
	}
	t.routesMu.RLock()
	call, ok := t.routes[streamID]
	t.routesMu.RUnlock()
	if !ok {
		return
	}
	call.deliver(msg)
}

// routeCount reports the number of attached routes. Tests use it to assert
// that no call leaks; the delivery path never needs a count.
func (t *Transport) routeCount() int {
	t.routesMu.RLock()
	defer t.routesMu.RUnlock()
	return len(t.routes)
}

// abortStreams ends every registered call with err. It does not close the pool:
// a transient nats.go drop invalidates the calls that were already in flight,
// but later calls still have a working subscription and must be served.
func (t *Transport) abortStreams(err *connect.Error) {
	t.mu.Lock()
	streams := t.snapshotStreamsLocked()
	t.mu.Unlock()
	for _, stream := range streams {
		stream.abort(err)
	}
}

// abortAll ends every attached stream with err and refuses new ones. It is used
// when the connection disappears and on Close.
func (t *Transport) abortAll(err error) {
	t.mu.Lock()
	t.poolClosed = true
	streams := t.snapshotStreamsLocked()
	t.mu.Unlock()
	for _, stream := range streams {
		stream.abort(err)
	}
}

// snapshotStreamsLocked copies the live set. The caller must hold mu.
func (t *Transport) snapshotStreamsLocked() []clientCall {
	streams := make([]clientCall, 0, len(t.streams))
	for _, stream := range t.streams {
		streams = append(streams, stream)
	}
	return streams
}

// NewClientStream opens a client stream for spec.
//
// The response inbox is covered by the pool subscription NewTransport already
// flushed, so a call only registers a token before the open frame is published.
// A transport already running WithMaxConcurrentCalls streams reports
// CodeResourceExhausted; a closed transport or a closed connection reports
// CodeCanceled or CodeUnavailable.
func (t *Transport) NewClientStream(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
	if spec.StreamType == connect.StreamTypeUnary {
		call, err := newUnaryCall(ctx, t, spec)
		if err != nil {
			return nil, err
		}
		return call, nil
	}
	stream, err := newClientStream(ctx, t, spec)
	if err != nil {
		return nil, err
	}
	return stream, nil
}

// methodRoute is the immutable result of resolving one procedure: the open
// subject and the pre-built Connect-Procedure value. Caching both together
// keeps the header slice off the per-call path without a second lookup.
//
// A generated client fixes the procedure per RPC, so the cache is bounded by
// the application's method surface. A transport driven with external names
// would otherwise grow without bound, so admission stops at maxSubjectCache;
// past the limit the subject is recomputed on every call.
type methodRoute struct {
	subject   string
	procedure []string
}

// routeFor resolves a procedure to its open subject and procedure header value,
// caching the pair. A procedure that fails validation is not cached, so an
// invalid spec keeps reporting the same error rather than a stale entry.
func (t *Transport) routeFor(procedure string) (methodRoute, error) {
	if cached, ok := t.subjects.Load(procedure); ok {
		if route, ok := cached.(methodRoute); ok {
			return route, nil
		}
	}
	subject, err := subjectForProcedure(t.opts.subjectPrefix, procedure)
	if err != nil {
		return methodRoute{}, err
	}
	route := methodRoute{subject: subject, procedure: []string{procedure}}
	// Admission is serialised so the map and the counter move together. The
	// hit check above is lock-free; only a miss takes this path, and the entry
	// is checked once more under the lock because another caller may have
	// admitted the same procedure while this one was computing its subject.
	t.subjectMu.Lock()
	if cached, ok := t.subjects.Load(procedure); ok {
		t.subjectMu.Unlock()
		if existing, ok := cached.(methodRoute); ok {
			return existing, nil
		}
		return route, nil
	}
	if t.subjectCount.Load() < maxSubjectCache {
		t.subjects.Store(procedure, route)
		t.subjectCount.Add(1)
	}
	t.subjectMu.Unlock()
	return route, nil
}

// subjectFor returns the open subject of a procedure.
func (t *Transport) subjectFor(procedure string) (string, error) {
	route, err := t.routeFor(procedure)
	if err != nil {
		return "", err
	}
	return route.subject, nil
}

// SubscriptionCount returns the number of NATS subscriptions this transport
// owns: one response pool while it is open, and zero after Close or Shutdown.
// The connection may carry subscriptions created by other users; only the ones
// this transport created are counted.
func (t *Transport) SubscriptionCount() int {
	select {
	case <-t.poolGone:
		return 0
	default:
		return 1
	}
}

// Close ends every in-flight call and waits for their resources to be
// released. The NATS connection stays open and owned by the caller.
//
// In-flight calls see CodeCanceled from Receive; a client-streaming call sees
// the same error from every later Receive. The pool subscription and the shared
// keepalive loop are released before Close returns, so the connection's
// subscription count falls back to its pre-call value. Close stops opening new
// calls but does not close the connection, which lets the caller reuse it for
// other transports.
//
// Close is idempotent and safe to call concurrently; every caller waits for
// the same completion.
func (t *Transport) Close() error {
	t.beginClose()
	<-t.drained
	<-t.poolDone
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
//
// On the success path Shutdown also waits for the pool demux goroutine, exactly
// as Close does, so a caller that checks for goroutine leaks sees the same
// result from either. The one difference is the expired-ctx path: Shutdown
// returns there without that wait, because the caller asked for a bound.
func (t *Transport) Shutdown(ctx context.Context) error {
	t.beginClose()
	t.flushShutdown(ctx)
	// Completion wins over an expired ctx, matching Service.Shutdown.
	select {
	case <-t.drained:
		<-t.poolDone
		t.flushShutdown(ctx)
		return nil
	default:
	}
	select {
	case <-t.drained:
		<-t.poolDone
		t.flushShutdown(ctx)
		return nil
	case <-ctx.Done():
		select {
		case <-t.drained:
			<-t.poolDone
			t.flushShutdown(ctx)
			return nil
		default:
			return ctx.Err()
		}
	}
}

// beginClose marks the transport closed, ends the attached streams, and
// arranges for the pool subscription to be released once every stream has
// released its route. Opening streams keep the pool alive for their §10.5
// grace period so a late ready can still be canceled; streams that are already
// open abort immediately and release their routes synchronously. Streams still
// being set up observe closed in attach, so no call can slip past Close.
func (t *Transport) beginClose() {
	t.mu.Lock()
	t.closed = true
	streams := t.snapshotStreamsLocked()
	t.closeDrainedLocked()
	t.mu.Unlock()

	closedErr := errTransportClosed()
	for _, stream := range streams {
		if closer, ok := stream.(clientCallCloser); ok {
			closer.closeByTransport(closedErr)
			continue
		}
		stream.abort(closedErr)
	}
	t.stopPoolAfterDrain()
}

// stopPoolAfterDrain releases the pool subscription once the transport has no
// pending or attached calls left. The watcher runs at most once; when the pool
// is already drained, stopPool runs inline.
func (t *Transport) stopPoolAfterDrain() {
	t.poolStopWatchOnce.Do(func() {
		select {
		case <-t.drained:
			t.stopPool()
			return
		default:
		}
		go func() {
			<-t.drained
			t.stopPool()
		}()
	})
}

// stopPool releases the pool subscription and wakes the demux goroutine.
func (t *Transport) stopPool() {
	t.poolStopOnce.Do(func() {
		if t.poolSub != nil {
			// Unsubscribe also triggers the closed handler.
			_ = t.poolSub.Unsubscribe()
		}
		t.poolGoneOnce.Do(func() { close(t.poolGone) })
	})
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
	if t.poolClosed {
		return errPoolClosed()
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

// attach moves a reserved stream into the live set and the routing table. It
// fails when the transport closed or the pool disappeared while the stream was
// being built; the caller then abandons the reservation.
func (t *Transport) attach(stream clientCall) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return errTransportClosed()
	}
	if t.poolClosed {
		return errPoolClosed()
	}
	select {
	case <-t.poolGone:
		t.poolClosed = true
		return errPoolClosed()
	default:
	}
	t.pending--
	t.streams[stream.id()] = stream
	t.routesMu.Lock()
	t.routes[stream.id()] = stream
	t.routesMu.Unlock()
	return nil
}

// detach removes an attached stream and its route. It does not touch the
// concurrency slot: that is released separately, immediately, so a call that
// ends during the opening handshake stops counting against maxConcurrent even
// while its route stays for the grace period.
func (t *Transport) detach(stream clientCall) {
	t.routesMu.Lock()
	delete(t.routes, stream.id())
	t.routesMu.Unlock()
	t.mu.Lock()
	delete(t.streams, stream.id())
	t.closeDrainedLocked()
	t.mu.Unlock()
}

// releaseSlot returns one concurrency slot. releaseSlot and detach are called
// independently: a call can give its slot back before its route is removed.
func (t *Transport) releaseSlot() {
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

// errPoolClosed is the outcome of a call that cannot be answered because the
// response inbox pool is gone. The connection itself may still be open.
func errPoolClosed() error {
	return errorf(connect.CodeUnavailable, "NATS connection closed")
}
