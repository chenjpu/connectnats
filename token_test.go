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
	"encoding/json"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go/micro"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// tokenPrefixLength is the length of the fixed prefix nuid.Next() shipped: all
// tokens from one process shared it, so observing a single token constrained
// every later one to a small ordered range. Two independent 128-bit draws
// collide on a 12-character prefix with probability below 2^-59 per pair.
const tokenPrefixLength = 12

// TestTokenShape pins the contract randomToken has to satisfy for the subject
// grammar: long enough to carry real entropy, and made only of characters that
// survive inside one NATS subject token and inside our inbox validator.
func TestTokenShape(t *testing.T) {
	t.Parallel()
	for i := 0; i < 1024; i++ {
		token := randomToken()
		if len(token) < 22 {
			t.Fatalf("randomToken() = %q, only %d characters; protocol.md requires at least 22", token, len(token))
		}
		for _, r := range token {
			switch {
			case r >= 'A' && r <= 'Z':
			case r >= 'a' && r <= 'z':
			case r >= '0' && r <= '9':
			case r == '_' || r == '-':
			default:
				t.Fatalf("randomToken() = %q contains %q, which is not safe in one subject token", token, r)
			}
		}
	}
}

// TestTokenNoCollision is the birthday check a router depends on: a repeated
// token would let one call's inbox answer another call's traffic.
func TestTokenNoCollision(t *testing.T) {
	t.Parallel()
	seen := make(map[string]struct{}, 4096)
	for i := 0; i < 4096; i++ {
		token := randomToken()
		if _, duplicate := seen[token]; duplicate {
			t.Fatalf("randomToken() returned %q twice within %d draws", token, i+1)
		}
		seen[token] = struct{}{}
	}
}

// TestTokensNotPredictableFromSamples is the end-to-end half of C-1: every
// identifier a peer can observe — the StreamID it receives, the route token a
// ready frame names, the pool prefix in a subject, the service instance token,
// and the discovery id — has to look independent. Under nuid every one of them
// shared the same 12-character prefix and differed by a counter step, so this
// assertion fails on the first sample pair.
func TestTokensNotPredictableFromSamples(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(cumSumMethod())
	service, err := Mount(conn, server, WithMicroDiscovery(MicroConfig{Version: "1.0.0"}))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	const samples = 16
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	client := connect.NewClient(transport)
	for i := 0; i < samples; i++ {
		stream, err := client.CallClientStream(ctx, bidiSpec())
		if err != nil {
			t.Fatalf("CallClientStream %d: %v", i, err)
		}
		// The first Send carries the open frame, and the open is what makes the
		// server mint a route token.
		if err := stream.Send(&wrapperspb.Int32Value{Value: 1}); err != nil {
			t.Fatalf("Send %d: %v", i, err)
		}
	}
	eventually(t, 5*time.Second, "the server to accept every open", func() bool {
		service.mu.Lock()
		defer service.mu.Unlock()
		return len(service.streams) == samples
	})

	// The values an attacker sees: stream tokens in metrics and the ready
	// frame, route tokens in the request inbox, and the pool prefix.
	transport.mu.Lock()
	streamTokens := make([]string, 0, len(transport.streams))
	for token := range transport.streams {
		streamTokens = append(streamTokens, token)
	}
	transport.mu.Unlock()

	service.mu.Lock()
	routeTokens := make([]string, 0, len(service.streams))
	for stream := range service.streams {
		routeTokens = append(routeTokens, stream.routeToken)
	}
	service.mu.Unlock()

	poolTokens := []string{poolToken(transport.poolPrefix)}
	for i := 0; i < 3; i++ {
		other, err := NewTransport(conn)
		if err != nil {
			t.Fatalf("NewTransport %d: %v", i, err)
		}
		t.Cleanup(func() { _ = other.Close() })
		poolTokens = append(poolTokens, poolToken(other.poolPrefix))
	}
	if got := poolToken(service.poolPrefix); got != service.instanceID {
		t.Fatalf("poolPrefix %q does not carry instanceID %q", service.poolPrefix, service.instanceID)
	}

	for name, tokens := range map[string][]string{
		"stream": streamTokens,
		"route":  routeTokens,
		"pool":   poolTokens,
	} {
		assertNoSharedPrefix(t, name, tokens)
	}

	// All five generators draw from one CSPRNG, so tokens from different
	// families must also look independent of each other.
	all := append(append(append([]string{}, streamTokens...), routeTokens...), poolTokens...)
	all = append(all, service.instanceID, service.microID)
	assertNoSharedPrefix(t, "all", all)
}

// TestMicroIDIsNotARoutingToken pins C-2: the id a monitor reads from a $SRV
// reply must not name an inbox. Sharing the instance token with routing would
// hand an attacker the pool prefix from unauthenticated discovery traffic.
func TestMicroIDIsNotARoutingToken(t *testing.T) {
	t.Parallel()
	conn, service, _ := startMicro(t, microTestServer(""), WithMicroDiscovery(MicroConfig{
		Version: "1.2.3",
	}))
	if service.microID == "" {
		t.Fatal("the discovery adapter has no id")
	}
	if service.microID == service.instanceID {
		t.Fatal("the discovery id is the routing instance token")
	}
	if strings.Contains(service.poolPrefix, service.microID) {
		t.Fatalf("pool prefix %q contains the discovery id %q", service.poolPrefix, service.microID)
	}
	raw := microRequest(t, conn, "$SRV.PING."+microTestService+"."+service.microID)
	var ping micro.Ping
	if err := json.Unmarshal(raw, &ping); err != nil {
		t.Fatalf("decode PING: %v", err)
	}
	if ping.ID != service.microID {
		t.Fatalf("PING id = %q, want %q", ping.ID, service.microID)
	}
}

// assertNoSharedPrefix fails when any two tokens agree on their first
// tokenPrefixLength characters, which is the signature of a shared generator
// prefix plus a counter.
func assertNoSharedPrefix(t *testing.T, family string, tokens []string) {
	t.Helper()
	if len(tokens) < 2 {
		t.Fatalf("%s: need at least two samples, have %d", family, len(tokens))
	}
	unique := make(map[string]struct{}, len(tokens))
	prefixes := make(map[string]int, len(tokens))
	for _, token := range tokens {
		if len(token) < tokenPrefixLength {
			t.Fatalf("%s: token %q is shorter than %d characters", family, token, tokenPrefixLength)
		}
		if _, seen := unique[token]; seen {
			t.Fatalf("%s: token %q repeated", family, token)
		}
		unique[token] = struct{}{}
		prefixes[token[:tokenPrefixLength]]++
	}
	if len(prefixes) == len(tokens) {
		return
	}
	var shared []string
	for prefix, count := range prefixes {
		if count > 1 {
			shared = append(shared, prefix)
		}
	}
	t.Fatalf(
		"%s: %d tokens share only %d distinct %d-character prefixes (%v); the generator repeats a prefix and walks a counter",
		family, len(tokens), len(prefixes), tokenPrefixLength, shared,
	)
}

// poolToken returns the random segment of an inbox pool prefix,
// <inboxPrefix>.<token>.
func poolToken(prefix string) string {
	trimmed := strings.TrimSuffix(prefix, ".")
	if index := strings.LastIndex(trimmed, "."); index >= 0 {
		return trimmed[index+1:]
	}
	return trimmed
}
