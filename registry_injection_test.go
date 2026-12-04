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
	"context"
	"errors"
	"fmt"
	"io"
	"runtime"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// registryInjectionTokens is the number of bogus names sent to each pooled
// entry point. The three entry points are the server request pool, the client
// response pool, and the service cancel subtree.
const registryInjectionTokens = 10_000

// TestUnknownTokensDoNotGrowRegistries pins the read-only property of the
// three network entry points. A peer can publish any token it likes; an
// unknown token must be dropped after a map lookup, not inserted and not
// turned into a goroutine.
func TestUnknownTokensDoNotGrowRegistries(t *testing.T) {
	conn, srv := natstest.RunServer(t)
	raw, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatalf("connect raw client: %v", err)
	}
	t.Cleanup(raw.Close)

	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(wrapperspb.String("pong:" + req.Value))
		},
	})
	server.Register(cumSumMethod())

	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := service.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
		if err := transport.Close(); err != nil {
			t.Errorf("Transport.Close: %v", err)
		}
	})

	client := connect.NewClient(transport)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Warm both forms so the pools, the service routes, and the client route
	// table exist before the snapshot.
	var warm wrapperspb.StringValue
	if err := client.CallUnary(ctx, testSpec(), wrapperspb.String("warm"), &warm); err != nil {
		t.Fatalf("warm unary: %v", err)
	}
	warmStream, err := client.CallClientStream(ctx, bidiSpec())
	if err != nil {
		t.Fatalf("warm bidi: %v", err)
	}
	if err := warmStream.Send(wrapperspb.Int32(1)); err != nil {
		t.Fatalf("warm bidi Send: %v", err)
	}
	var warmEcho wrapperspb.Int32Value
	if err := warmStream.Receive(&warmEcho); err != nil {
		t.Fatalf("warm bidi Receive: %v", err)
	}
	if err := warmStream.CloseSend(); err != nil {
		t.Fatalf("warm bidi CloseSend: %v", err)
	}
	for {
		var drop wrapperspb.Int32Value
		err := warmStream.Receive(&drop)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("warm bidi drain: %v", err)
		}
	}

	before := registrySnapshotOf(service, transport)
	goroutinesBefore := runtime.NumGoroutine()

	subjects := make([]string, 0, 3*registryInjectionTokens)
	for i := 0; i < registryInjectionTokens; i++ {
		token := fmt.Sprintf("ghost-%05d", i)
		subjects = append(subjects,
			service.poolPrefix+token+"."+inboxRequestSuffix,
			transport.poolPrefix+token+"."+inboxResponseSuffix,
			cancelCallSubject(testSubjectPrefix, cancelPingService, token),
		)
	}
	for _, subject := range subjects {
		if err := raw.Publish(subject, nil); err != nil {
			t.Fatalf("publish %q: %v", subject, err)
		}
	}
	if err := raw.FlushTimeout(10 * time.Second); err != nil {
		t.Fatalf("flush injected tokens: %v", err)
	}
	// The subscriptions are served asynchronously. Let the demultiplexers drain
	// the batch before checking that nothing was retained.
	time.Sleep(250 * time.Millisecond)

	if after := registrySnapshotOf(service, transport); after != before {
		t.Fatalf("registries changed after injected tokens: before=%+v after=%+v", before, after)
	}
	eventually(t, 5*time.Second, "goroutines return to the pre-injection count", func() bool {
		return runtime.NumGoroutine() <= goroutinesBefore+32
	})

	// Legal calls must still work after the batch.
	var got wrapperspb.StringValue
	if err := client.CallUnary(ctx, testSpec(), wrapperspb.String("after"), &got); err != nil {
		t.Fatalf("unary after injection: %v", err)
	}
	if got.Value != "pong:after" {
		t.Fatalf("unary after injection = %q, want pong:after", got.Value)
	}
	stream, err := client.CallClientStream(ctx, bidiSpec())
	if err != nil {
		t.Fatalf("bidi after injection: %v", err)
	}
	if err := stream.Send(wrapperspb.Int32(2)); err != nil {
		t.Fatalf("bidi Send after injection: %v", err)
	}
	var echo wrapperspb.Int32Value
	if err := stream.Receive(&echo); err != nil {
		t.Fatalf("bidi Receive after injection: %v", err)
	}
	if echo.Value != 2 {
		t.Fatalf("bidi echo after injection = %d, want 2", echo.Value)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("bidi CloseSend after injection: %v", err)
	}
}

// registrySnapshot is the cardinality of every table that must not grow when
// an unknown token arrives.
type registrySnapshot struct {
	serverPool   int
	serverCancel int
	serverStream int
	unaryLive    int
	clientRoutes int
	clientStream int
}

func registrySnapshotOf(service *Service, transport *Transport) registrySnapshot {
	service.mu.Lock()
	serverStream := len(service.streams)
	unaryLive := service.unaryLive
	service.mu.Unlock()
	transport.mu.Lock()
	clientStream := len(transport.streams)
	transport.mu.Unlock()
	return registrySnapshot{
		serverPool:   syncMapLen(&service.poolRoutes),
		serverCancel: syncMapLen(&service.cancelRoutes),
		serverStream: serverStream,
		unaryLive:    unaryLive,
		clientRoutes: syncMapLen(&transport.routes),
		clientStream: clientStream,
	}
}
