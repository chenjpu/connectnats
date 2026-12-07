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
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestMountConcurrentOpenRace mounts services while clients keep opening
// calls. Every dispatch reads opts.metrics (via stream.metricsInfo ->
// SubscriptionCount), so Mount must finish composing opts.metrics and appending
// subs/poolSub under the service lock before any subscription can deliver a
// request. Run with -race; the loop exists because the window is short.
func TestMountConcurrentOpenRace(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	client := connect.NewClient(transport)

	stop := make(chan struct{})
	var publishers sync.WaitGroup
	for i := 0; i < 8; i++ {
		publishers.Add(1)
		go func() {
			defer publishers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
				var res wrapperspb.StringValue
				_ = client.CallUnary(ctx, testSpec(), wrapperspb.String("hi"), &res)
				cancel()
			}
		}()
	}

	deadline := time.Now().Add(3 * time.Second)
	for i := 0; i < 500 && time.Now().Before(deadline); i++ {
		service, mountErr := Mount(conn, server, WithMicroDiscovery(MicroConfig{Version: "1.0.0"}))
		if mountErr != nil {
			close(stop)
			publishers.Wait()
			t.Fatalf("Mount: %v", mountErr)
		}
		if shutdownErr := service.Shutdown(context.Background()); shutdownErr != nil {
			close(stop)
			publishers.Wait()
			t.Fatalf("Shutdown: %v", shutdownErr)
		}
	}
	close(stop)
	publishers.Wait()
}
