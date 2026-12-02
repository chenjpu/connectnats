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
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/micro"
)

// This file pins the on-the-wire bytes of the $SRV control responses. The
// adapter reuses the nats.go/micro structs so field order, null-vs-object
// shapes, and integer encodings come from the upstream types; these tests spell
// the expected payloads out as literals instead of re-marshaling the same
// structs, so an upstream change (or a switch to a hand-written encoder) fails
// here loudly rather than silently diverging from nats.go tooling.

// microWireEndpoints is the endpoint order the plan produces: sorted by method
// name. The subject and queue group are the ones the data plane uses.
var microWireEndpoints = []string{"Cancel", "Count", "Deadline", "Echo", "Fail", "Slow"}

// requireMicroKeyOrder checks that every key appears once, in the given order,
// in payload. Callers pass the whole response or the first endpoint object so
// the same helper covers both levels.
func requireMicroKeyOrder(t *testing.T, payload []byte, keys []string, what string) {
	t.Helper()
	previous := -1
	for _, key := range keys {
		index := bytes.Index(payload, []byte(`"`+key+`":`))
		if index < 0 {
			t.Fatalf("%s has no %q key: %s", what, key, payload)
		}
		if index <= previous {
			t.Fatalf("%s has %q out of order: %s", what, key, payload)
		}
		previous = index
	}
}

// TestMicroWireShapePing checks the PING payload byte for byte. PING is the
// smallest response and the one nats micro tooling parses first.
func TestMicroWireShapePing(t *testing.T) {
	t.Parallel()
	conn, service, _ := startMicro(t, microTestServer(""), WithMicroDiscovery(MicroConfig{
		Version:  "1.2.3",
		Metadata: map[string]string{"team": "rpc"},
	}))
	got := microRequest(t, conn, "$SRV.PING."+microTestService)
	want := fmt.Sprintf(
		`{"name":"%s","id":"%s","version":"1.2.3","metadata":{"team":"rpc"},"type":"%s"}`,
		microTestService, service.instanceID, micro.PingResponseType,
	)
	if string(got) != want {
		t.Errorf("PING payload = %s\nwant            %s", got, want)
	}
}

// TestMicroWireShapePingEmptyMetadata checks that an unset metadata map is
// normalized to {} rather than null, matching AddService.
func TestMicroWireShapePingEmptyMetadata(t *testing.T) {
	t.Parallel()
	conn, service, _ := startMicro(t, microTestServer(""), WithMicroDiscovery(MicroConfig{Version: "1.2.3"}))
	got := microRequest(t, conn, "$SRV.PING."+microTestService)
	want := fmt.Sprintf(
		`{"name":"%s","id":"%s","version":"1.2.3","metadata":{},"type":"%s"}`,
		microTestService, service.instanceID, micro.PingResponseType,
	)
	if string(got) != want {
		t.Errorf("PING payload = %s\nwant            %s", got, want)
	}
}

// TestMicroWireShapeInfo checks the INFO payload byte for byte, including the
// endpoint array order and the null endpoint metadata that AddService emits.
func TestMicroWireShapeInfo(t *testing.T) {
	t.Parallel()
	conn, service, _ := startMicro(t, microTestServer(""), WithMicroDiscovery(MicroConfig{
		Version:     "1.2.3",
		Description: "test service",
	}))
	got := microRequest(t, conn, "$SRV.INFO."+microTestService)

	var endpoints strings.Builder
	for index, name := range microWireEndpoints {
		if index > 0 {
			endpoints.WriteByte(',')
		}
		fmt.Fprintf(
			&endpoints,
			`{"name":"%s","subject":"connect.rpc.%s.%s","queue_group":"connectnats-%s","metadata":null}`,
			name, microTestService, name, microTestService,
		)
	}
	want := fmt.Sprintf(
		`{"name":"%s","id":"%s","version":"1.2.3","metadata":{},"type":"%s","description":"test service","endpoints":[%s]}`,
		microTestService, service.instanceID, micro.InfoResponseType, endpoints.String(),
	)
	if string(got) != want {
		t.Errorf("INFO payload = %s\nwant            %s", got, want)
	}
}

// TestMicroWireShapeStats checks the STATS layout: key order at both levels,
// zero-valued integers (not strings), an RFC 3339 nanosecond timestamp, the
// empty last_error, and the omitted data field. Values move between requests,
// so this test pins shape rather than whole bytes.
func TestMicroWireShapeStats(t *testing.T) {
	t.Parallel()
	conn, _, _ := startMicro(t, microTestServer(""), WithMicroDiscovery(MicroConfig{Version: "1.2.3"}))
	raw := microRequest(t, conn, "$SRV.STATS."+microTestService)

	requireMicroKeyOrder(t, raw, []string{
		"name", "id", "version", "metadata", "type", "started", "endpoints",
	}, "STATS")
	endpoints := bytes.Index(raw, []byte(`"endpoints":[`))
	if endpoints < 0 {
		t.Fatalf("STATS has no endpoints array: %s", raw)
	}
	requireMicroKeyOrder(t, raw[endpoints:], []string{
		"name", "subject", "queue_group", "num_requests", "num_errors",
		"last_error", "processing_time", "average_processing_time",
	}, "STATS endpoint")
	if bytes.Contains(raw, []byte(`"data":`)) {
		t.Errorf("STATS endpoint carries an empty data field: %s", raw)
	}
	for _, fragment := range []string{
		`"metadata":{}`,
		`"num_requests":0`,
		`"num_errors":0`,
		`"last_error":""`,
		`"processing_time":0`,
		`"average_processing_time":0`,
	} {
		if !bytes.Contains(raw, []byte(fragment)) {
			t.Errorf("STATS is missing %s: %s", fragment, raw)
		}
	}

	var started struct {
		Started string `json:"started"`
	}
	if err := json.Unmarshal(raw, &started); err != nil {
		t.Fatalf("decode STATS: %v", err)
	}
	if _, err := time.Parse(time.RFC3339Nano, started.Started); err != nil {
		t.Errorf("started = %q, want an RFC 3339 timestamp: %v", started.Started, err)
	}
}
