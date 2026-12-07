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
	"testing"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
)

// TestOpeningCancelReleasesSlot checks that a call canceled during the opening
// handshake returns its concurrency slot at once, even though protocol.md §10.5
// keeps the response route for a short grace period. With one slot, the second
// call must not be rejected as ResourceExhausted.
func TestOpeningCancelReleasesSlot(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	spec := connect.Spec{
		Procedure:  "/acme.missing.v1.Missing/Missing",
		StreamType: connect.StreamTypeBidi,
	}
	// A bare subscription keeps the procedure subject "answered" without ever
	// sending ready, so the call stays in the opening handshake. Without it NATS
	// would deliver a no-responders status to the reply inbox and end the call.
	subject, err := subjectForProcedure(testSubjectPrefix, spec.Procedure)
	if err != nil {
		t.Fatalf("subjectForProcedure: %v", err)
	}
	swallow, err := conn.SubscribeSync(subject)
	if err != nil {
		t.Fatalf("SubscribeSync: %v", err)
	}
	t.Cleanup(func() { _ = swallow.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	transport, err := NewTransport(conn, WithMaxConcurrentCalls(1))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	client := connect.NewClient(transport)

	first, err := client.CallClientStream(context.Background(), spec)
	if err != nil {
		t.Fatalf("first CallClientStream: %v", err)
	}
	if err := first.SendHeaders(); err != nil {
		t.Fatalf("SendHeaders: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	second, err := client.CallClientStream(context.Background(), spec)
	if err != nil {
		t.Fatalf("CallClientStream after an opening-phase cancel: %v", err)
	}
	if err := second.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}
