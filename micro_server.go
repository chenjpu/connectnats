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
	"encoding/json"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"connectrpc.com/connect/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"
)

const (
	// microControlPrefix roots every NATS micro control subject.
	microControlPrefix = "$SRV"

	microPingVerb  = "PING"
	microInfoVerb  = "INFO"
	microStatsVerb = "STATS"

	// microLastErrorMax bounds the last_error field at 1 KiB, matching the
	// documented STATS contract rather than letting one long handler error
	// inflate every response.
	microLastErrorMax = 1 << 10
)

// microServer answers discovery requests for one Mount. Every instance owns a
// single $SRV.> subscription and dispatches by token, so the footprint is one
// subscription regardless of how many services the Mount publishes (ADR-028).
type microServer struct {
	opts       *options
	instanceID string
	plan       *microPlan
	recorder   *microRecorder
}

// dispatch is the NATS callback for the $SRV.> subscription.
//
// Control traffic is best-effort. A request without a reply inbox, an unknown
// verb, a name or id that does not belong to this Mount, or an unexpected
// token count is dropped without a response: "$SRV.>" already matched the
// message, so the requester sees its own timeout instead of NATS's
// no-responders status. Answering "not found" would let one instance speak for
// another implementation that owns the same name.
func (m *microServer) dispatch(msg *nats.Msg) {
	if msg.Reply == "" {
		return
	}
	tokens := strings.Split(msg.Subject, ".")
	if len(tokens) < 2 || len(tokens) > 4 || tokens[0] != microControlPrefix {
		return
	}
	var encode func(*microService) ([]byte, error)
	switch tokens[1] {
	case microPingVerb:
		encode = func(service *microService) ([]byte, error) {
			return json.Marshal(micro.Ping{
				ServiceIdentity: service.identity(m.instanceID),
				Type:            micro.PingResponseType,
			})
		}
	case microInfoVerb:
		encode = func(service *microService) ([]byte, error) {
			endpoints := make([]micro.EndpointInfo, 0, len(service.endpoints))
			for _, endpoint := range service.endpoints {
				endpoints = append(endpoints, endpoint.info)
			}
			return json.Marshal(micro.Info{
				ServiceIdentity: service.identity(m.instanceID),
				Type:            micro.InfoResponseType,
				Description:     service.description,
				Endpoints:       endpoints,
			})
		}
	case microStatsVerb:
		encode = func(service *microService) ([]byte, error) {
			return json.Marshal(m.stats(service))
		}
	default:
		return
	}
	for _, service := range m.targets(tokens) {
		payload, err := encode(service)
		if err != nil {
			m.opts.logMicroError(msg.Subject, err)
			return
		}
		if err := msg.Respond(payload); err != nil {
			m.opts.logMicroError(msg.Subject, err)
			return
		}
	}
}

// targets resolves the service addressed by a control subject. A global verb
// addresses every service in the Mount, a name addresses one, and name plus id
// addresses this instance only. The identity check uses the same token that
// roots the request-inbox pool, so a monitor cannot ask one instance to report
// another instance's id.
func (m *microServer) targets(tokens []string) []*microService {
	switch len(tokens) {
	case 2:
		return m.plan.services
	case 3:
		if service, ok := m.plan.byName[tokens[2]]; ok {
			return []*microService{service}
		}
	case 4:
		if service, ok := m.plan.byName[tokens[2]]; ok && tokens[3] == m.instanceID {
			return []*microService{service}
		}
	}
	return nil
}

// microRecorder accumulates the per-procedure counters STATS reports. The
// procedure set is fixed when Mount builds the plan, so a stream for an unknown
// procedure is dropped instead of growing the map: the key space is bounded by
// the registered methods and cannot become a high-cardinality metric.
type microRecorder struct {
	mu          sync.Mutex
	started     time.Time
	byProcedure map[string]*microCounters
}

// microCounters is the mutable accumulator for one procedure. It is guarded by
// microRecorder.mu rather than atomics: the critical section is a handful of
// additions, and a single lock keeps the snapshot in stats consistent.
type microCounters struct {
	requests   int64
	errors     int64
	lastError  string
	processing time.Duration
}

// newMicroRecorder pre-populates every procedure so STATS can report endpoints
// that have not served a request yet, as nats.go/micro does.
func newMicroRecorder(plan *microPlan, started time.Time) *microRecorder {
	recorder := &microRecorder{
		started:     started,
		byProcedure: make(map[string]*microCounters),
	}
	for _, service := range plan.services {
		for _, endpoint := range service.endpoints {
			recorder.byProcedure[endpoint.procedure] = &microCounters{}
		}
	}
	return recorder
}

// record folds one StreamEnded into the counters. Client-side callbacks are
// ignored: one Mount owns one server side, and the transport's own streams must
// not inflate the numbers a monitor reads from this instance.
func (r *microRecorder) record(info StreamMetrics, err *connect.Error) {
	if r == nil || !info.Server {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	counters, ok := r.byProcedure[info.Procedure]
	if !ok {
		return
	}
	counters.requests++
	counters.processing += info.Duration
	if microCountsAsError(err) {
		counters.errors++
		counters.lastError = truncateMicroError(err.Message())
	}
}

// snapshot returns a consistent copy of one procedure's counters.
func (r *microRecorder) snapshot(procedure string) microCounters {
	r.mu.Lock()
	defer r.mu.Unlock()
	if counters, ok := r.byProcedure[procedure]; ok {
		return *counters
	}
	return microCounters{}
}

// stats builds the STATS response from the plan and the current counters.
func (m *microServer) stats(service *microService) micro.Stats {
	endpoints := make([]*micro.EndpointStats, 0, len(service.endpoints))
	for _, endpoint := range service.endpoints {
		counters := m.recorder.snapshot(endpoint.procedure)
		stats := &micro.EndpointStats{
			Name:           endpoint.info.Name,
			Subject:        endpoint.info.Subject,
			QueueGroup:     endpoint.info.QueueGroup,
			NumRequests:    int(counters.requests),
			NumErrors:      int(counters.errors),
			LastError:      counters.lastError,
			ProcessingTime: counters.processing,
		}
		if counters.requests > 0 {
			stats.AverageProcessingTime = time.Duration(counters.processing.Nanoseconds() / counters.requests)
		}
		endpoints = append(endpoints, stats)
	}
	return micro.Stats{
		ServiceIdentity: service.identity(m.instanceID),
		Type:            micro.StatsResponseType,
		Started:         m.recorder.started,
		Endpoints:       endpoints,
	}
}

// composeMicroMetrics installs the recorder ahead of the user's StreamEnded
// callback. Every end still reaches the user exactly once; a nil callback stays
// nil and the other three callbacks are untouched. This is composition, not
// replacement: WithMetrics keeps working unchanged next to discovery.
func composeMicroMetrics(user Metrics, recorder *microRecorder) Metrics {
	ended := user.StreamEnded
	user.StreamEnded = func(info StreamMetrics, err *connect.Error) {
		recorder.record(info, err)
		if ended != nil {
			ended(info, err)
		}
	}
	return user
}

// microCountsAsError implements the documented approximation: caller-driven
// ends (cancel, deadline) and transport-driven ends (unavailable, data loss)
// are not endpoint errors. Everything else, including Internal, is treated as a
// business error because the transport cannot tell a handler-authored Internal
// from a local protocol violation.
func microCountsAsError(err *connect.Error) bool {
	if err == nil {
		return false
	}
	switch connect.CodeOf(err) {
	case connect.CodeCanceled,
		connect.CodeDeadlineExceeded,
		connect.CodeUnavailable,
		connect.CodeDataLoss:
		return false
	default:
		return true
	}
}

// truncateMicroError cuts message to microLastErrorMax bytes on a UTF-8
// boundary, so the JSON encoder never has to replace a partial rune.
func truncateMicroError(message string) string {
	if len(message) <= microLastErrorMax {
		return message
	}
	cut := microLastErrorMax
	for cut > 0 && !utf8.RuneStart(message[cut]) {
		cut--
	}
	return message[:cut]
}
