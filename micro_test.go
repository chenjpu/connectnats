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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/micro"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	microTestService  = "microtest"
	microEchoProc     = "/microtest/Echo"
	microCountProc    = "/microtest/Count"
	microFailProc     = "/microtest/Fail"
	microCancelProc   = "/microtest/Cancel"
	microDeadlineProc = "/microtest/Deadline"
	microSlowProc     = "/microtest/Slow"

	microSlowDelay      = 20 * time.Millisecond
	microRequestTimeout = 2 * time.Second
	microMissTimeout    = 200 * time.Millisecond
)

func microSpec(procedure string, streamType connect.StreamType) connect.Spec {
	return connect.Spec{Procedure: procedure, StreamType: streamType}
}

// microTestServer registers one unary echo, one server stream, and three
// procedures that terminate with the codes the STATS classifier has to tell
// apart.
func microTestServer(failMessage string) *connect.Server {
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: microSpec(microEchoProc, connect.StreamTypeUnary),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
		},
	})
	server.Register(connect.Method{
		Spec: microSpec(microCountProc, connect.StreamTypeServer),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			for i := 0; i < 2; i++ {
				if err := stream.Send(&wrapperspb.StringValue{Value: req.Value}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	server.Register(connect.Method{
		Spec: microSpec(microSlowProc, connect.StreamTypeUnary),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			// A call shorter than the platform's clock granularity can measure a
			// zero duration, so the processing-time assertion needs a real delay.
			time.Sleep(microSlowDelay)
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: req.Value})
		},
	})
	for _, failure := range []struct {
		procedure string
		code      connect.Code
	}{
		{procedure: microFailProc, code: connect.CodeInvalidArgument},
		{procedure: microCancelProc, code: connect.CodeCanceled},
		{procedure: microDeadlineProc, code: connect.CodeDeadlineExceeded},
	} {
		code, procedure := failure.code, failure.procedure
		server.Register(connect.Method{
			Spec: microSpec(procedure, connect.StreamTypeUnary),
			Handler: func(_ context.Context, _ connect.Spec, _ connect.ServerStream) error {
				if procedure == microFailProc {
					return connect.NewError(code, failMessage)
				}
				return connect.NewError(code, "terminated with "+code.String())
			},
		})
	}
	return server
}

// startMicro mounts server on a fresh NATS server and returns the connection so
// the test can publish and request control subjects directly.
func startMicro(t *testing.T, server *connect.Server, options ...Option) (*nats.Conn, *Service, *Transport) {
	t.Helper()
	conn, _ := natstest.RunServer(t)
	service, err := Mount(conn, server, options...)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() {
		if err := service.Shutdown(context.Background()); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	return conn, service, transport
}

func microRequest(t *testing.T, conn *nats.Conn, subject string) []byte {
	t.Helper()
	msg, err := conn.Request(subject, nil, microRequestTimeout)
	if err != nil {
		t.Fatalf("request %s: %v", subject, err)
	}
	return msg.Data
}

func fetchMicroStats(t *testing.T, conn *nats.Conn, subject string) micro.Stats {
	t.Helper()
	var stats micro.Stats
	if err := json.Unmarshal(microRequest(t, conn, subject), &stats); err != nil {
		t.Fatalf("decode %s: %v", subject, err)
	}
	return stats
}

func microEndpointStats(t *testing.T, stats micro.Stats, name string) micro.EndpointStats {
	t.Helper()
	for _, endpoint := range stats.Endpoints {
		if endpoint.Name == name {
			return *endpoint
		}
	}
	t.Fatalf("STATS has no endpoint %q: %+v", name, stats.Endpoints)
	return micro.EndpointStats{}
}

func callMicroUnary(t *testing.T, transport *Transport, procedure, value string) error {
	t.Helper()
	var res wrapperspb.StringValue
	return connect.NewClient(transport).CallUnary(
		context.Background(),
		microSpec(procedure, connect.StreamTypeUnary),
		&wrapperspb.StringValue{Value: value},
		&res,
	)
}

func callMicroServerStream(t *testing.T, transport *Transport) {
	t.Helper()
	stream, err := connect.NewClient(transport).CallServerStream(
		context.Background(),
		microSpec(microCountProc, connect.StreamTypeServer),
		&wrapperspb.StringValue{Value: "count"},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	for {
		var msg wrapperspb.StringValue
		err := stream.Receive(&msg)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Receive: %v", err)
		}
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestMicroPing(t *testing.T) {
	t.Parallel()
	conn, service, _ := startMicro(t, microTestServer(""), WithMicroDiscovery(MicroConfig{
		Version:     "1.2.3",
		Description: "test service",
		Metadata:    map[string]string{"team": "rpc"},
	}))
	for _, subject := range []string{
		"$SRV.PING",
		"$SRV.PING." + microTestService,
		"$SRV.PING." + microTestService + "." + service.microID,
	} {
		raw := microRequest(t, conn, subject)
		var ping micro.Ping
		if err := json.Unmarshal(raw, &ping); err != nil {
			t.Fatalf("decode %s: %v", subject, err)
		}
		if ping.Type != micro.PingResponseType {
			t.Errorf("%s type = %q, want %q", subject, ping.Type, micro.PingResponseType)
		}
		if ping.Name != microTestService {
			t.Errorf("%s name = %q, want %q", subject, ping.Name, microTestService)
		}
		if ping.ID != service.microID {
			t.Errorf("%s id = %q, want %q", subject, ping.ID, service.microID)
		}
		if ping.Version != "1.2.3" {
			t.Errorf("%s version = %q, want 1.2.3", subject, ping.Version)
		}
		if want := map[string]string{"team": "rpc"}; !reflect.DeepEqual(ping.Metadata, want) {
			t.Errorf("%s metadata = %v, want %v", subject, ping.Metadata, want)
		}
		// PING has no description or endpoints, and metadata must be the
		// normalized object nats.go/micro emits, not null.
		if bytes.Contains(raw, []byte(`"description"`)) || bytes.Contains(raw, []byte(`"endpoints"`)) {
			t.Errorf("%s carries INFO fields: %s", subject, raw)
		}
		if !bytes.Contains(raw, []byte(`"metadata":{"team":"rpc"}`)) {
			t.Errorf("%s metadata is not the expected object: %s", subject, raw)
		}
	}
}

func TestMicroInfo(t *testing.T) {
	t.Parallel()
	conn, _, _ := startMicro(t, microTestServer(""), WithMicroDiscovery(MicroConfig{
		Version:     "1.2.3",
		Description: "test service",
	}))
	raw := microRequest(t, conn, "$SRV.INFO."+microTestService)
	var info micro.Info
	if err := json.Unmarshal(raw, &info); err != nil {
		t.Fatalf("decode INFO: %v", err)
	}
	if info.Type != micro.InfoResponseType {
		t.Errorf("type = %q, want %q", info.Type, micro.InfoResponseType)
	}
	if info.Description != "test service" {
		t.Errorf("description = %q, want %q", info.Description, "test service")
	}
	if info.Metadata == nil || len(info.Metadata) != 0 {
		t.Errorf("metadata = %v, want an empty object", info.Metadata)
	}
	if !bytes.Contains(raw, []byte(`"metadata":{}`)) {
		t.Errorf("service metadata is not an object: %s", raw)
	}
	if !bytes.Contains(raw, []byte(`"metadata":null`)) {
		t.Errorf("endpoint metadata is not null: %s", raw)
	}
	names := make([]string, 0, len(info.Endpoints))
	for _, endpoint := range info.Endpoints {
		names = append(names, endpoint.Name)
	}
	if want := []string{"Cancel", "Count", "Deadline", "Echo", "Fail", "Slow"}; !reflect.DeepEqual(names, want) {
		t.Fatalf("endpoint names = %v, want %v", names, want)
	}
	for _, endpoint := range info.Endpoints {
		if endpoint.Subject != "connect.rpc."+microTestService+"."+endpoint.Name {
			t.Errorf("endpoint %q subject = %q", endpoint.Name, endpoint.Subject)
		}
		if endpoint.QueueGroup != "connectnats-"+microTestService {
			t.Errorf("endpoint %q queue group = %q", endpoint.Name, endpoint.QueueGroup)
		}
	}
}

func TestMicroStatsZero(t *testing.T) {
	t.Parallel()
	conn, service, _ := startMicro(t, microTestServer(""), WithMicroDiscovery(MicroConfig{Version: "1.2.3"}))
	stats := fetchMicroStats(t, conn, "$SRV.STATS")
	if stats.Type != micro.StatsResponseType {
		t.Errorf("type = %q, want %q", stats.Type, micro.StatsResponseType)
	}
	if !stats.Started.Equal(service.started) {
		t.Errorf("started = %v, want %v", stats.Started, service.started)
	}
	if len(stats.Endpoints) != 6 {
		t.Fatalf("endpoints = %d, want 6", len(stats.Endpoints))
	}
	for _, endpoint := range stats.Endpoints {
		if endpoint.NumRequests != 0 || endpoint.NumErrors != 0 {
			t.Errorf("%s has counts %d/%d before any call", endpoint.Name, endpoint.NumRequests, endpoint.NumErrors)
		}
		if endpoint.ProcessingTime != 0 || endpoint.AverageProcessingTime != 0 {
			t.Errorf("%s has times %v/%v before any call", endpoint.Name, endpoint.ProcessingTime, endpoint.AverageProcessingTime)
		}
	}
}

func TestMicroStatsCountsStreams(t *testing.T) {
	t.Parallel()
	conn, _, transport := startMicro(t, microTestServer(""), WithMicroDiscovery(MicroConfig{Version: "1.2.3"}))
	if err := callMicroUnary(t, transport, microEchoProc, "hello"); err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	callMicroServerStream(t, transport)
	if err := callMicroUnary(t, transport, microSlowProc, "slow"); err != nil {
		t.Fatalf("CallUnary Slow: %v", err)
	}

	eventually(t, 5*time.Second, "each endpoint counted once", func() bool {
		stats := fetchMicroStats(t, conn, "$SRV.STATS")
		return microEndpointStats(t, stats, "Echo").NumRequests == 1 &&
			microEndpointStats(t, stats, "Count").NumRequests == 1 &&
			microEndpointStats(t, stats, "Slow").NumRequests == 1
	})
	stats := fetchMicroStats(t, conn, "$SRV.STATS")
	for _, name := range []string{"Echo", "Count", "Slow"} {
		endpoint := microEndpointStats(t, stats, name)
		if endpoint.NumErrors != 0 {
			t.Errorf("%s errors = %d, want 0", name, endpoint.NumErrors)
		}
		if want := endpoint.ProcessingTime / time.Duration(endpoint.NumRequests); endpoint.AverageProcessingTime != want {
			t.Errorf("%s average = %v, want %v", name, endpoint.AverageProcessingTime, want)
		}
	}
	if slow := microEndpointStats(t, stats, "Slow"); slow.ProcessingTime < microSlowDelay*3/4 {
		t.Errorf("Slow processing time = %v, want at least %v", slow.ProcessingTime, microSlowDelay*3/4)
	}
	// Control requests are not data-plane streams and must not move the counts.
	for _, subject := range []string{"$SRV.PING", "$SRV.INFO", "$SRV.STATS"} {
		microRequest(t, conn, subject)
	}
	stats = fetchMicroStats(t, conn, "$SRV.STATS")
	if got := microEndpointStats(t, stats, "Echo").NumRequests; got != 1 {
		t.Errorf("Echo requests after control traffic = %d, want 1", got)
	}
}

func TestMicroStatsErrors(t *testing.T) {
	t.Parallel()
	failMessage := strings.Repeat("x", 1500)
	conn, _, transport := startMicro(t, microTestServer(failMessage), WithMicroDiscovery(MicroConfig{Version: "1.2.3"}))
	natstest.RequireCode(t, callMicroUnary(t, transport, microFailProc, "x"), connect.CodeInvalidArgument)
	natstest.RequireCode(t, callMicroUnary(t, transport, microCancelProc, "x"), connect.CodeCanceled)
	natstest.RequireCode(t, callMicroUnary(t, transport, microDeadlineProc, "x"), connect.CodeDeadlineExceeded)
	if err := callMicroUnary(t, transport, microEchoProc, "ok"); err != nil {
		t.Fatalf("CallUnary: %v", err)
	}

	eventually(t, 5*time.Second, "terminal codes recorded", func() bool {
		stats := fetchMicroStats(t, conn, "$SRV.STATS")
		return microEndpointStats(t, stats, "Fail").NumRequests == 1 &&
			microEndpointStats(t, stats, "Cancel").NumRequests == 1 &&
			microEndpointStats(t, stats, "Deadline").NumRequests == 1 &&
			microEndpointStats(t, stats, "Echo").NumRequests == 1
	})
	stats := fetchMicroStats(t, conn, "$SRV.STATS")
	fail := microEndpointStats(t, stats, "Fail")
	if fail.NumErrors != 1 {
		t.Errorf("Fail errors = %d, want 1", fail.NumErrors)
	}
	if want := failMessage[:microLastErrorMax]; fail.LastError != want {
		t.Errorf("Fail last_error length = %d, want %d", len(fail.LastError), len(want))
	}
	for _, name := range []string{"Cancel", "Deadline", "Echo"} {
		endpoint := microEndpointStats(t, stats, name)
		if endpoint.NumErrors != 0 {
			t.Errorf("%s errors = %d, want 0", name, endpoint.NumErrors)
		}
		if endpoint.LastError != "" {
			t.Errorf("%s last_error = %q, want empty", name, endpoint.LastError)
		}
	}
}

func TestMicroDisabledAddsNoSubscriptions(t *testing.T) {
	t.Parallel()
	conn, service, _ := startMicro(t, microTestServer(""))
	if got := service.SubscriptionCount(); got != 3 {
		t.Errorf("subscription count = %d, want 3", got)
	}
	if _, err := conn.Request("$SRV.PING."+microTestService, nil, microMissTimeout); !errors.Is(err, nats.ErrNoResponders) {
		t.Errorf("PING without the adapter = %v, want no responders", err)
	}
}

func TestMicroShutdownRemovesSubscriptions(t *testing.T) {
	t.Parallel()
	conn, service, _ := startMicro(t, microTestServer(""), WithMicroDiscovery(MicroConfig{Version: "1.2.3"}))
	if got := service.SubscriptionCount(); got != 4 {
		t.Fatalf("subscription count = %d, want 4", got)
	}
	if err := service.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if got := service.SubscriptionCount(); got != 0 {
		t.Errorf("subscription count after Shutdown = %d, want 0", got)
	}
	if _, err := conn.Request("$SRV.PING."+microTestService, nil, microMissTimeout); !errors.Is(err, nats.ErrNoResponders) {
		t.Errorf("PING after Shutdown = %v, want no responders", err)
	}
}

func TestMicroIgnoresForeignNames(t *testing.T) {
	t.Parallel()
	conn, service, _ := startMicro(t, microTestServer(""), WithMicroDiscovery(MicroConfig{Version: "1.2.3"}))
	for _, subject := range []string{
		"$SRV.PING.other",
		"$SRV.PING." + microTestService + ".wrongid",
		"$SRV.INFO.other",
		"$SRV.STATS.other",
		"$SRV.NOPE",
		"$SRV.NOPE." + microTestService,
		"$SRV.PING." + microTestService + "." + service.microID + ".extra",
	} {
		if _, err := conn.Request(subject, nil, microMissTimeout); !errors.Is(err, nats.ErrTimeout) {
			t.Errorf("%s = %v, want a timeout", subject, err)
		}
	}
	// A control message without a reply inbox must be dropped, not published
	// somewhere else, and must not break later requests.
	if err := conn.Publish("$SRV.PING", nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if err := conn.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	microRequest(t, conn, "$SRV.PING."+microTestService)
}

func TestMicroComposesMetrics(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	conn, _, transport := startMicro(
		t,
		microTestServer(""),
		WithMetrics(recorder.metrics()),
		WithMicroDiscovery(MicroConfig{Version: "1.2.3"}),
	)
	if err := callMicroUnary(t, transport, microEchoProc, "hello"); err != nil {
		t.Fatalf("CallUnary: %v", err)
	}
	eventually(t, 5*time.Second, "one started and one ended callback", func() bool {
		started, ended, _ := recorder.snapshot()
		return len(started) == 1 && len(ended) == 1
	})
	started, ended, _ := recorder.snapshot()
	if !started[0].Server {
		t.Errorf("StreamStarted.Server = false, want true")
	}
	if ended[0].err != nil {
		t.Errorf("StreamEnded error = %v, want nil", ended[0].err)
	}
	eventually(t, 5*time.Second, "STATS counted the call", func() bool {
		return microEndpointStats(t, fetchMicroStats(t, conn, "$SRV.STATS"), "Echo").NumRequests == 1
	})
}

func TestMicroRejectsInvalidConfig(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	if _, err := Mount(conn, microTestServer(""), WithMicroDiscovery(MicroConfig{})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("empty version error = %v, want InvalidArgument", err)
	}
	if _, err := Mount(conn, microTestServer(""), WithMicroDiscovery(MicroConfig{
		Version:  "1.2.3",
		Services: map[string]MicroServiceInfo{"missing": {Version: "2.0.0"}},
	})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("unknown service error = %v, want InvalidArgument", err)
	}
	// An override is the only way to publish a name that is not one token.
	if _, err := Mount(conn, microTestServer(""), WithMicroDiscovery(MicroConfig{
		Version:  "1.2.3",
		Services: map[string]MicroServiceInfo{microTestService: {Name: "still.dotted"}},
	})); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Errorf("dotted override error = %v, want InvalidArgument", err)
	}
}

// TestMicroDerivesDashedServiceName covers generated procedures. A protobuf
// service token is "package.Service", so the adapter publishes the dash-joined
// token instead of demanding a per-service override.
func TestMicroDerivesDashedServiceName(t *testing.T) {
	t.Parallel()
	const (
		token = "acme.files.v1.FileService"
		want  = "acme-files-v1-FileService"
	)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: microSpec("/"+token+"/Put", connect.StreamTypeUnary),
		Handler: func(_ context.Context, _ connect.Spec, _ connect.ServerStream) error {
			return nil
		},
	})
	conn, service, _ := startMicro(t, server, WithMicroDiscovery(MicroConfig{Version: "1.0.0"}))

	var ping micro.Ping
	if err := json.Unmarshal(microRequest(t, conn, "$SRV.PING."+want), &ping); err != nil {
		t.Fatalf("decode PING: %v", err)
	}
	if ping.Name != want {
		t.Errorf("PING name = %q, want %q", ping.Name, want)
	}
	if ping.ID != service.microID {
		t.Errorf("PING id = %q, want %q", ping.ID, service.microID)
	}

	var info micro.Info
	if err := json.Unmarshal(microRequest(t, conn, "$SRV.INFO."+want), &info); err != nil {
		t.Fatalf("decode INFO: %v", err)
	}
	if len(info.Endpoints) != 1 {
		t.Fatalf("INFO endpoints = %d, want 1", len(info.Endpoints))
	}
	endpoint := info.Endpoints[0]
	if endpoint.Name != "Put" {
		t.Errorf("endpoint name = %q, want Put", endpoint.Name)
	}
	if endpoint.Subject != "connect.rpc."+token+".Put" {
		t.Errorf("endpoint subject = %q, want the data-plane subject", endpoint.Subject)
	}

	// The procedure token itself is not a published name and has too many
	// tokens to address; the adapter must stay silent rather than answer.
	for _, subject := range []string{"$SRV.PING." + token, "$SRV.STATS." + token} {
		if _, err := conn.Request(subject, nil, microMissTimeout); !errors.Is(err, nats.ErrTimeout) {
			t.Errorf("%s = %v, want a timeout", subject, err)
		}
	}
}

// TestMicroRejectsDuplicatePublishedName keeps $SRV.PING.<name> unambiguous.
// Dots become dashes, so two tokens can collide even with no overrides.
func TestMicroRejectsDuplicatePublishedName(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	for _, procedure := range []string{"/a.b.Svc/Ping", "/a-b.Svc/Ping"} {
		server.Register(connect.Method{
			Spec: microSpec(procedure, connect.StreamTypeUnary),
			Handler: func(_ context.Context, _ connect.Spec, _ connect.ServerStream) error {
				return nil
			},
		})
	}
	conn, _ := natstest.RunServer(t)
	_, err := Mount(conn, server, WithMicroDiscovery(MicroConfig{Version: "1.2.3"}))
	if connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("duplicate name error = %v, want InvalidArgument", err)
	}
	if !strings.Contains(err.Error(), "a-b-Svc") {
		t.Errorf("error = %v, want it to name the collision", err)
	}
}

// TestMicroRenamesService checks the override path: the published name changes
// while the endpoint subject keeps pointing at the data plane.
func TestMicroRenamesService(t *testing.T) {
	t.Parallel()
	conn, _, _ := startMicro(t, microTestServer(""), WithMicroDiscovery(MicroConfig{
		Version: "1.2.3",
		Services: map[string]MicroServiceInfo{
			microTestService: {Name: "ping"},
		},
	}))
	var ping micro.Ping
	if err := json.Unmarshal(microRequest(t, conn, "$SRV.PING.ping"), &ping); err != nil {
		t.Fatalf("decode PING: %v", err)
	}
	if ping.Name != "ping" {
		t.Errorf("PING name = %q, want ping", ping.Name)
	}
	if _, err := conn.Request("$SRV.PING."+microTestService, nil, microMissTimeout); !errors.Is(err, nats.ErrTimeout) {
		t.Errorf("old name = %v, want a timeout", err)
	}
}

// TestMicroRenamesDottedService covers the real use of the override: shortening
// a generated name while the token keeps its dots.
func TestMicroRenamesDottedService(t *testing.T) {
	t.Parallel()
	const token = "acme.ping.v1.PingService"
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: microSpec("/"+token+"/Ping", connect.StreamTypeUnary),
		Handler: func(_ context.Context, _ connect.Spec, _ connect.ServerStream) error {
			return nil
		},
	})
	conn, _, _ := startMicro(t, server, WithMicroDiscovery(MicroConfig{
		Version:  "1.2.3",
		Services: map[string]MicroServiceInfo{token: {Name: "ping"}},
	}))
	var ping micro.Ping
	if err := json.Unmarshal(microRequest(t, conn, "$SRV.PING.ping"), &ping); err != nil {
		t.Fatalf("decode PING: %v", err)
	}
	if ping.Name != "ping" {
		t.Errorf("PING name = %q, want ping", ping.Name)
	}
	for _, subject := range []string{"$SRV.PING." + microServiceName(token), "$SRV.PING." + token} {
		if _, err := conn.Request(subject, nil, microMissTimeout); !errors.Is(err, nats.ErrTimeout) {
			t.Errorf("%s = %v, want a timeout", subject, err)
		}
	}
}

// TestMicroReplyInSystemNamespaceIsDropped is E-7: a discovery request can name
// any reply subject, and without a filter one tiny PING would make the server
// publish INFO/STATS JSON into $SYS or another control namespace.
func TestMicroReplyInSystemNamespaceIsDropped(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	logs := &syncBuffer{}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	service, err := Mount(conn, microTestServer(""),
		WithMicroDiscovery(MicroConfig{Version: "1.2.3"}),
		WithLogger(logger),
	)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	victim, err := conn.SubscribeSync("$SYS.microtest.pwned")
	if err != nil {
		t.Fatalf("subscribe victim subject: %v", err)
	}
	t.Cleanup(func() { _ = victim.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush victim subscription: %v", err)
	}

	if err := conn.PublishMsg(&nats.Msg{
		Subject: "$SRV.PING." + microTestService,
		Reply:   "$SYS.microtest.pwned",
	}); err != nil {
		t.Fatalf("publish discovery request: %v", err)
	}
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush discovery request: %v", err)
	}
	if msg, err := victim.NextMsg(150 * time.Millisecond); err == nil {
		t.Fatalf("server published into $SYS: %q", msg.Data)
	}
	eventually(t, 5*time.Second, "the rejected micro reply to be logged", func() bool {
		return strings.Contains(logs.String(), msgMicroError)
	})
	requireLogged(t, logs.String(),
		`msg="`+msgMicroError+`"`,
		"subject=$SRV.PING."+microTestService,
		"system namespace",
	)
}
