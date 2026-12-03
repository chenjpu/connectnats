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

package natstest_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
)

// TestMain turns a leaked in-process NATS server into a package failure. The
// server holds a loopback listener until it shuts down, and repeated test runs
// on one machine can exhaust the ephemeral port range.
func TestMain(m *testing.M) {
	natstest.Main(m)
}

// TestLiveServersFollowsShutdown checks the registry behind that gate: a
// running server is reported, and shutting it down removes it immediately
// rather than waiting for the test's cleanup.
func TestLiveServersFollowsShutdown(t *testing.T) {
	t.Parallel()
	_, srv := natstest.RunServer(t)
	addr := srv.Addr().String()
	if !slices.Contains(natstest.LiveServers(), addr) {
		t.Fatalf("LiveServers() = %v, want it to contain %q", natstest.LiveServers(), addr)
	}

	srv.Shutdown()
	srv.WaitForShutdown()
	deadline := time.Now().Add(5 * time.Second)
	for slices.Contains(natstest.LiveServers(), addr) {
		if time.Now().After(deadline) {
			t.Fatalf("LiveServers() still reports %q after shutdown", addr)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestCheckCleanReportsLiveServer checks the failure path the TestMain gate
// uses. Other tests may run servers concurrently, but the address of this
// test's server must always appear in the report.
func TestCheckCleanReportsLiveServer(t *testing.T) {
	t.Parallel()
	_, srv := natstest.RunServer(t)
	addr := srv.Addr().String()
	err := natstest.CheckClean()
	if err == nil {
		t.Fatal("CheckClean accepted a live server")
	}
	if !strings.Contains(err.Error(), addr) {
		t.Fatalf("CheckClean error = %v, want it to mention %q", err, addr)
	}
}

func TestRunServerPubSubWithHeaders(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	subscription, err := conn.SubscribeSync("smoke")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	t.Cleanup(func() { _ = subscription.Unsubscribe() })

	sent := &nats.Msg{
		Subject: "smoke",
		Header: nats.Header{
			"X-Test":      []string{"a", "b"},
			"X-Case-Test": []string{"mixed"},
		},
		Data: []byte("hello"),
	}
	if err := conn.PublishMsg(sent); err != nil {
		t.Fatalf("publish: %v", err)
	}
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	received, err := subscription.NextMsg(time.Second)
	if err != nil {
		t.Fatalf("next message: %v", err)
	}
	if string(received.Data) != "hello" {
		t.Fatalf("data = %q, want hello", received.Data)
	}
	if got := received.Header.Values("X-Test"); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("X-Test = %v, want [a b]", got)
	}
	// nats.Header is case-sensitive and the server preserves the key case as
	// published. This is why the wire layer canonicalizes every key on both
	// sides instead of trusting map lookup.
	if got := received.Header.Get("x-case-test"); got != "" {
		t.Fatalf("nats.Header lookup is expected to be case-sensitive, got %q", got)
	}
	if got := received.Header.Get("X-Case-Test"); got != "mixed" {
		t.Fatalf("X-Case-Test = %q, want mixed", got)
	}
}

func TestRunServerNoResponders(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	_, err := conn.Request("nobody.listens", nil, time.Second)
	if err == nil {
		t.Fatal("want no-responders error, got nil")
	}
}
