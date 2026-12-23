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
	"errors"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
)

// dispatch handles one open frame delivered on the subscription for service.
//
// It runs on the subscription's callback goroutine, which NATS serializes, so
// it must stay fast: validation is local, and everything that can block, from
// subscribing to the request inbox to running the handler, happens in the
// per-call goroutine started at the end.
//
//nolint:gocyclo // guards are cheap and ordered; a split re-checks closed/token on the callback path.
func (s *Service) dispatch(service string, msg *nats.Msg) {
	if msg == nil {
		return
	}
	if s.isClosed() {
		s.rejectClosed(msg)
		return
	}
	// A single-message request has no Connect-Frame. Its absence is the
	// discriminator for the unary form; the version header is checked inside.
	if _, isFrame := msg.Header[headerFrame]; !isFrame {
		s.dispatchUnary(service, msg)
		return
	}
	var inbound frame
	if err := parseFrameInto(&inbound, msg.Header, msg.Data); err != nil {
		s.rejectOpen(msg, err)
		return
	}
	if err := checkHeaderBytes(inbound.header, s.opts.headerMaxBytes); err != nil {
		s.rejectOpen(msg, err)
		return
	}
	// service is the subscription's service, not one derived from the subject:
	// a service name may itself contain dots, so the subject alone cannot tell
	// "a.b" from "a" with method "b.c".
	req, err := s.opts.openPolicy().validateOpen(&inbound, service, msg.Subject, msg.Reply)
	if err != nil {
		if errors.Is(err, errServiceMismatch) {
			// Two mounted services may have overlapping subjects. Only the
			// owner may answer; answering here would race the real service's
			// end frame.
			return
		}
		s.rejectOpen(msg, err)
		return
	}

	spec, registered := s.routes[msg.Subject]
	if !registered {
		// Server.Call will use its own bidi Spec for the unknown handler, but
		// the request direction still has to end where the client said it
		// would, so remember the declared cardinality.
		spec = connect.Spec{Procedure: req.procedure, StreamType: req.streamType}
	}
	singleRequest := spec.StreamType == connect.StreamTypeUnary ||
		spec.StreamType == connect.StreamTypeServer
	if spec.StreamType == connect.StreamTypeUnary {
		// Unary is a single-message call. The registered Spec decides the shape,
		// not the declared Connect-Stream-Type (protocol.md §5.3): a client that
		// declares another type for a registered unary method still gets the
		// rejection, and one that declares unary for a registered stream method
		// is served. A frame-based unary open is not a shape this package
		// serves, so reject it instead of running the handler and returning a
		// frame response nothing will read.
		s.rejectOpen(msg, errorf(
			connect.CodeUnimplemented,
			"unary calls use the single-message form",
		))
		return
	}

	requestCoding, responseCoding, err := negotiateCompression(
		req.contentCoding,
		req.acceptEncoding,
		s.opts.compressionNames(),
	)
	if err != nil {
		s.rejectOpen(msg, err)
		return
	}

	if req.hasMessage {
		// The message embedded in open occupies the stream budget before a
		// handler exists; reject it here so no slot or route is created.
		if budgetErr := (streamBudget{limit: s.opts.streamMaxBytes}).admit(0, len(req.payload)); budgetErr != nil {
			s.reject(req.streamID, req.procedure, msg.Reply, budgetErr)
			return
		}
	}

	if !s.acquire() {
		s.reject(req.streamID, req.procedure, msg.Reply, errorf(
			connect.CodeResourceExhausted,
			"server is already handling %d concurrent calls",
			s.opts.maxConcurrent,
		))
		return
	}
	// The server owns the request inbox: the client learns the full subject
	// from ready. The token is server-generated so a client cannot choose (or
	// collide with) another call's routing key.
	routeToken := randomToken()
	reqInbox := s.poolPrefix + routeToken + "." + inboxRequestSuffix
	stream := newServerStream(
		s, req, spec, singleRequest, requestCoding, responseCoding,
		msg.Subject, msg.Reply, routeToken, reqInbox,
	)
	if !s.adopt(stream, msg.Reply) {
		return
	}
	if s.opts.wantsStreamStarted() {
		s.opts.streamStarted(stream.metricsInfo())
	}
	go stream.run()
}

// rejectClosed answers a request delivered after Shutdown set the closed flag
// but before the subscription is gone. Staying silent would leave the peer
// waiting for its own deadline, so the request gets the same Unavailable verdict
// that adopt and registerUnary return in that window. The reply shape follows
// the request: a frame-based open reads an end frame, a single-message call
// reads a status.
func (s *Service) rejectClosed(msg *nats.Msg) {
	if msg.Reply == "" {
		// No reply inbox means no peer is waiting for an answer. The live
		// unary path drops such requests silently (dispatchUnary), and the
		// shutdown window must not turn them into dropped-reply warnings.
		return
	}
	unavailable := errorf(connect.CodeUnavailable, "server is shutting down")
	if _, isFrame := msg.Header[headerFrame]; !isFrame {
		s.rejectUnary(msg.Reply, "", "", unavailable)
		return
	}
	s.reject("", "", msg.Reply, unavailable)
}

// adopt installs stream in the active set. When the service is already shutting
// down nothing will run the stream, so its context is cancelled before the peer
// is told the call failed: otherwise the deadline timer keeps that context
// alive until the client's deadline, which can be years away.
func (s *Service) adopt(stream *serverStream, reply string) bool {
	if s.register(stream) {
		return true
	}
	stream.cancel()
	s.release()
	s.reject(stream.streamID, stream.spec.Procedure, reply, errorf(connect.CodeUnavailable, "server is not accepting calls"))
	return false
}

// rejectOpen logs a rejected open frame and, when the peer supplied a usable
// reply inbox, sends it the end frame explaining the failure. The log carries
// whatever identity the frame still offers: a frame that failed parsing may
// have neither a trustworthy stream token nor procedure.
func (s *Service) rejectOpen(msg *nats.Msg, err error) {
	streamID := ""
	if values := msg.Header[headerStream]; len(values) == 1 {
		streamID = values[0]
	}
	procedure := ""
	if spec, ok := s.routes[msg.Subject]; ok {
		procedure = spec.Procedure
	} else if values := msg.Header[headerProcedure]; len(values) == 1 {
		procedure = values[0]
	}
	s.opts.logProtocolError(streamID, procedure, msg.Subject, err)
	s.reject(streamID, procedure, msg.Reply, err)
}

// reject terminates a call before any stream state exists: ready was never
// published, so the end frame is the first and only frame on the response
// inbox (protocol.md §4.1 rule 2).
//
// The reply subject came from the peer, so it is validated before it is used as
// a publish target. An invalid reply is dropped silently: there is no safe
// place to send the error.
//
// The rejection message embeds the procedure and subject, so payload plus
// headers can exceed max_payload. The first publish is retried once with the
// code-only payload (protocol.md §7.2 rule 5); a failure that survives the
// retry is logged, because the peer otherwise waits for its own deadline.
// streamID and procedure only label that record.
func (s *Service) reject(streamID, procedure, reply string, err error) {
	if invalid := validateInbox(s.opts.inboxPrefix, reply, serverToClient); invalid != nil {
		if s.opts.logger != nil {
			s.opts.logWarn(
				msgDroppedEnd,
				"subject", truncateLogValue(reply, logProtocolFieldMaxBytes),
				"error", truncateLogValue(invalid.Error(), errorFieldMaxBytes),
			)
		}
		return
	}
	frame := newFrame(frameEnd)
	final := connectErrorOf(err)
	payload, encodeErr := encodeEndStream(final, nil, int(s.conn.MaxPayload()))
	if encodeErr != nil {
		payload = minimalEndPayload(final)
	}
	pubErr := s.conn.PublishMsg(&nats.Msg{
		Subject: reply,
		Header:  nats.Header(frame.header),
		Data:    payload,
	})
	if errors.Is(pubErr, nats.ErrMaxPayload) {
		// encodeEndStream sizes the payload alone, but nats.go rejects on the
		// payload plus the serialized headers. The rejection message embeds the
		// procedure and subject, so it is the part that overflows first. Retry
		// once with the code-only payload (protocol.md §7.2 rule 5): the caller
		// can still branch on the code instead of waiting for its deadline.
		pubErr = s.conn.PublishMsg(&nats.Msg{
			Subject: reply,
			Header:  nats.Header(frame.header),
			Data:    minimalEndPayload(final),
		})
	}
	if pubErr != nil {
		// The peer will never learn why the call ended. There is no per-call
		// object on this path to count the failure, so the WARN is the only
		// signal, exactly as rejectUnary reports its own.
		s.opts.logControlPublishFailure(streamID, procedure, "end", pubErr)
	}
}

// acquire takes one concurrency slot without blocking. A call that finds every
// slot taken fails immediately instead of queueing: a NATS callback has no
// useful place to wait, and the client can retry.
func (s *Service) acquire() bool {
	return s.sem.acquire()
}

// release returns a concurrency slot.
func (s *Service) release() {
	s.sem.release()
}

// register adds stream to the active set and installs its pool route, so the
// request-inbox demux can reach it. It reports false when the service is
// shutting down or the pool is gone, in which case the caller must not start
// the stream.
func (s *Service) register(stream *serverStream) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed.Load() || s.poolClosed {
		return false
	}
	s.streams[stream] = struct{}{}
	s.poolRoutes.Store(stream.routeToken, stream)
	return true
}

// finish removes a completed stream from the active set, wakes Shutdown if it
// was waiting on this call, and releases the stream's concurrency slot.
func (s *Service) finish(stream *serverStream) {
	s.mu.Lock()
	delete(s.streams, stream)
	s.closeDrainedLocked()
	s.mu.Unlock()
	s.release()
	if stream.opts.wantsStreamEnded() {
		outcome := stream.outcome()
		info := stream.metricsEndInfo()
		info.ReconnectFailure = reconnectFailure(stream.conn, outcome)
		stream.opts.streamEnded(info, outcome)
	}
}

// isClosed reports whether Shutdown has started. It reads the atomic flag so
// the per-message dispatch path does not take the service lock.
func (s *Service) isClosed() bool {
	return s.closed.Load()
}
