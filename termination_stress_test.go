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
	"fmt"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
)

// TestConcurrentTerminationCausesStress races several ways a call can end on
// the same call and pins the invariants the single-cause matrix proves one at
// a time: the caller receives one of the documented terminal codes, a frame
// stream repeats the same code on a second Receive, each side reports
// StreamStarted and StreamEnded exactly once, the handler stops, and
// Service.Shutdown plus Transport.Close drain every registry and subscription.
//
// The race window is real rather than staged: cancel, Shutdown, Transport.Close
// and, in the deadline cells, the context timer are started from separate
// goroutines, so the scheduler picks the winner on each run. Running the cells
// under -race and -count stresses the first-terminal-decision rule without
// changing production code.
func TestConcurrentTerminationCausesStress(t *testing.T) {
	streamTypes := []struct {
		name       string
		streamType connect.StreamType
	}{
		{name: "unary", streamType: connect.StreamTypeUnary},
		{name: "client_stream", streamType: connect.StreamTypeClient},
		{name: "server_stream", streamType: connect.StreamTypeServer},
		{name: "bidi", streamType: connect.StreamTypeBidi},
	}
	const rounds = 3
	for _, streamType := range streamTypes {
		for round := 0; round < rounds; round++ {
			deadlineCell := round == rounds-1
			name := fmt.Sprintf("%s/cancel_round%d", streamType.name, round)
			if deadlineCell {
				name = fmt.Sprintf("%s/deadline_round%d", streamType.name, round)
			}
			t.Run(name, func(t *testing.T) {
				testConcurrentTerminationRound(t, streamType.streamType, deadlineCell)
			})
		}
	}
}

func testConcurrentTerminationRound(t *testing.T, streamType connect.StreamType, deadlineCell bool) {
	t.Helper()
	h := startTerminationHarness(t, streamType)
	var ctx context.Context
	var cancel context.CancelFunc
	if deadlineCell {
		// The context budget is long enough to establish the call, then the
		// cell sleeps until the timer is imminent and fires Shutdown so the
		// local deadline and the server's abort race at the same instant.
		ctx, cancel = context.WithTimeout(context.Background(), 150*time.Millisecond)
	} else {
		ctx, cancel = context.WithCancel(context.Background())
	}
	defer cancel()

	call := h.open(ctx)
	h.awaitEstablished(ctx)

	acceptClient := []connect.Code{connect.CodeCanceled, connect.CodeUnavailable}
	acceptServer := []connect.Code{connect.CodeCanceled, connect.CodeUnavailable}
	if deadlineCell {
		acceptClient = append(acceptClient, connect.CodeDeadlineExceeded)
		acceptServer = append(acceptServer, connect.CodeDeadlineExceeded)
	}

	var triggers sync.WaitGroup
	var shutdownErr error
	trigger := func(run func()) {
		triggers.Add(1)
		go func() {
			defer triggers.Done()
			run()
		}()
	}
	if deadlineCell {
		// Wake just before the timer so Shutdown and the local deadline reach
		// the stream together; whichever the scheduler runs first wins.
		if deadline, ok := ctx.Deadline(); ok {
			if wait := time.Until(deadline) - 5*time.Millisecond; wait > 0 {
				time.Sleep(wait)
			}
		}
	} else {
		trigger(cancel)
	}
	trigger(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		shutdownErr = h.service.Shutdown(shutdownCtx)
	})
	trigger(func() {
		if err := h.transport.Close(); err != nil {
			t.Errorf("Transport.Close: %v", err)
		}
	})
	trigger(func() {
		h.clientConn.Close()
	})

	result := make(chan error, 1)
	go func() { result <- call.finish() }()
	var err error
	select {
	case err = <-result:
	case <-time.After(5 * time.Second):
		t.Fatal("the call did not finish after concurrent termination causes")
	}
	triggers.Wait()
	cancel()

	if shutdownErr != nil {
		t.Fatalf("Service.Shutdown: %v", shutdownErr)
	}
	if err == nil {
		t.Fatal("the call finished with a nil error")
	}
	code := connect.CodeOf(err)
	if !containsCode(acceptClient, code) {
		t.Fatalf("client termination = %v (code %v), want one of %v", err, code, acceptClient)
	}
	if call.again != nil {
		if again := call.again(); connect.CodeOf(again) != code {
			t.Fatalf("second Receive = %v, want the same code %v", again, code)
		}
	}

	eventually(t, 5*time.Second, "the handler and both StreamEnded callbacks to run once", func() bool {
		return channelClosed(h.sig.done) &&
			h.clientEnded.Load() == 1 &&
			h.serverEnded.Load() == 1
	})
	if got := h.clientStarted.Load(); got != 1 {
		t.Fatalf("client StreamStarted count = %d, want 1", got)
	}
	if got := h.serverStarted.Load(); got != 1 {
		t.Fatalf("server StreamStarted count = %d, want 1", got)
	}
	if got := connect.Code(h.clientCode.Load()); got != code {
		t.Fatalf("client StreamEnded code = %v, want %v", got, code)
	}
	if got := connect.Code(h.serverCode.Load()); !containsCode(acceptServer, got) {
		t.Fatalf("server StreamEnded code = %v, want one of %v", got, acceptServer)
	}

	// A second Shutdown and Close must be harmless after the race.
	h.shutdownAndDrain()
}

func containsCode(codes []connect.Code, want connect.Code) bool {
	for _, code := range codes {
		if code == want {
			return true
		}
	}
	return false
}
