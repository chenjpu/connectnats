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
	"testing"

	"connectrpc.com/connect/v2"
)

func TestSendWindow(t *testing.T) {
	t.Parallel()
	window := sendWindow{limit: 2}
	if !window.canSend() {
		t.Fatal("empty window should allow a send")
	}
	window.recordSent()
	window.recordSent()
	if window.canSend() {
		t.Fatal("window of 2 should be full after two sends")
	}
	if !window.recordConsumed(1) {
		t.Fatal("recordConsumed(1) should report progress")
	}
	if !window.canSend() {
		t.Fatal("one consumed message should free one slot")
	}
	if window.recordConsumed(1) {
		t.Fatal("recordConsumed with a stale value must not report progress")
	}
	if window.recordConsumed(0) {
		t.Fatal("recordConsumed(0) must not report progress")
	}
	window.recordSent()
	window.recordSent()
	if window.canSend() {
		t.Fatal("window should be full again")
	}
	window.recordConsumed(3) // cumulative value, not a delta
	if !window.canSend() {
		t.Fatal("cumulative credit should free a slot")
	}

	unlimited := sendWindow{limit: 0}
	for i := 0; i < 100; i++ {
		if !unlimited.canSend() {
			t.Fatal("window 0 must be unlimited")
		}
		unlimited.recordSent()
	}
}

func TestRecvWindow(t *testing.T) {
	t.Parallel()
	window := recvWindow{limit: 4}
	for i := 0; i < 4; i++ {
		if err := window.accept(); err != nil {
			t.Fatalf("accept %d: %v", i, err)
		}
	}
	err := window.accept()
	requireCode(t, err, connect.CodeDataLoss)

	window.dequeue()
	if _, ok := window.creditDue(); ok {
		t.Fatal("one dequeue below the threshold must not trigger a credit frame")
	}
	if !window.outstandingCredit() {
		t.Fatal("credit below the threshold must ride on the next outbound frame")
	}
	if got, ok := window.creditDue(); ok || got != 0 {
		t.Fatalf("creditDue value = %d, %v; want 0, false", got, ok)
	}
	window.dequeue()
	credit, ok := window.creditDue()
	if !ok || credit != 2 {
		t.Fatalf("creditDue = %d, %v; want 2, true", credit, ok)
	}
	window.markCredited(credit)
	if _, ok := window.creditDue(); ok {
		t.Fatal("credit must not be re-sent before another dequeue")
	}

	unlimited := recvWindow{limit: 0}
	for i := 0; i < 100; i++ {
		if err := unlimited.accept(); err != nil {
			t.Fatalf("unlimited accept: %v", err)
		}
	}
	unlimited.dequeue()
	if _, ok := unlimited.creditDue(); ok {
		t.Fatal("an unlimited window must not send credit frames")
	}
	if unlimited.outstandingCredit() {
		t.Fatal("an unlimited window must not piggyback Connect-Consumed")
	}
}

func TestSeqGate(t *testing.T) {
	t.Parallel()
	gate := newSeqGate(1)
	for _, seq := range []int64{1, 2, 3} {
		if err := gate.check(seq); err != nil {
			t.Fatalf("check(%d): %v", seq, err)
		}
	}
	err := gate.check(5)
	requireCode(t, err, connect.CodeDataLoss)

	embedded := newSeqGate(2)
	if err := embedded.check(1); err == nil {
		t.Fatal("the message embedded in open occupies sequence 1, so msg must start at 2")
	}
	if err := embedded.check(2); err != nil {
		t.Fatalf("check(2): %v", err)
	}
}
