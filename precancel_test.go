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
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
)

// TestPrecanceledContextDoesNotPublishOpen pins F-003: the context watcher is
// asynchronous, so the first Send can reach publishOpenLocked after the call's
// context already ended but before the stream is marked terminal. Holding mu
// keeps the watcher out of the way deterministically and calls the same
// sendLocked path Send uses. An ended call must return its context error
// without publishing open or starting the remote handler.
func TestPrecanceledContextDoesNotPublishFrameOpen(t *testing.T) {
	tests := []struct {
		name  string
		code  connect.Code
		cause error
	}{
		{name: "canceled", code: connect.CodeCanceled, cause: context.Canceled},
		{name: "deadline exceeded", code: connect.CodeDeadlineExceeded, cause: context.DeadlineExceeded},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			conn, _ := natstest.RunServer(t)
			invoked := make(chan struct{}, 1)
			rpcServer := connect.NewServer()
			rpcServer.Register(connect.Method{
				Spec: bidiSpec(),
				Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
					select {
					case invoked <- struct{}{}:
					default:
					}
					return nil
				},
			})
			service, err := Mount(conn, rpcServer)
			if err != nil {
				t.Fatalf("Mount: %v", err)
			}
			t.Cleanup(func() { _ = service.Shutdown(context.Background()) })
			transport, err := NewTransport(conn)
			if err != nil {
				t.Fatalf("NewTransport: %v", err)
			}
			t.Cleanup(func() { _ = transport.Close() })

			var ctx context.Context
			var cancel context.CancelFunc
			if testCase.code == connect.CodeCanceled {
				ctx, cancel = context.WithCancel(context.Background())
			} else {
				ctx, cancel = context.WithTimeout(context.Background(), 150*time.Millisecond)
			}
			defer cancel()
			stream, err := connect.NewClient(transport).CallClientStream(ctx, bidiSpec())
			if err != nil {
				t.Fatalf("CallClientStream: %v", err)
			}
			state, ok := stream.(*clientStream)
			if !ok {
				t.Fatalf("stream type = %T, want *clientStream", stream)
			}

			state.mu.Lock()
			if testCase.code == connect.CodeCanceled {
				cancel()
			} else {
				deadline, ok := ctx.Deadline()
				if !ok {
					state.mu.Unlock()
					t.Fatal("deadline context has no deadline")
				}
				// Let the deadline pass while mu keeps watchContext out.
				time.Sleep(time.Until(deadline) + 10*time.Millisecond)
			}
			sendErr := state.sendLocked([]byte("first"), connect.MessageStats{Size: 5})
			state.mu.Unlock()
			if sendErr == nil {
				t.Fatalf("sendLocked succeeded for an ended context")
			}
			if got := connect.CodeOf(sendErr); got != testCase.code {
				t.Fatalf("sendLocked code = %v (err = %v), want %v", got, sendErr, testCase.code)
			}
			if !errors.Is(sendErr, testCase.cause) {
				t.Fatalf("sendLocked err = %v, want it to match %v", sendErr, testCase.cause)
			}
			if state.opened {
				t.Fatal("open was published for an ended context")
			}
			select {
			case <-invoked:
				t.Fatal("server handler ran for an ended context")
			case <-time.After(100 * time.Millisecond):
			}
			_ = stream.Close()
			eventually(t, 2*time.Second, "the pre-canceled stream to release its route", func() bool {
				return transport.routeCount() == 0 && transportLiveStreams(transport) == 0
			})
		})
	}
}
