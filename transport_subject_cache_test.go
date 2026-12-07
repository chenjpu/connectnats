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

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestProcedureCacheIsBounded pins ADR-033: a generated client fixes the
// procedure per RPC, but a transport can also be driven with names taken from
// outside. Past maxSubjectCache new procedures stop being cached, while lookup
// and the data path keep working by recomputing the subject.
func TestProcedureCacheIsBounded(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	for i := 0; i < 10_000; i++ {
		procedure := fmt.Sprintf("/gateway.v1.Gateway/Call%d", i)
		if _, err := transport.subjectFor(procedure); err != nil {
			t.Fatalf("subjectFor(%q): %v", procedure, err)
		}
	}
	if got := cachedSubjectCount(transport); got > maxSubjectCache {
		t.Fatalf("cached subjects = %d, want at most %d", got, maxSubjectCache)
	}

	// A procedure that was never admitted still resolves to the same subject
	// it would have without a cache.
	const beyond = "/gateway.v1.Gateway/BeyondCap"
	want, err := subjectForProcedure(transport.opts.subjectPrefix, beyond)
	if err != nil {
		t.Fatalf("subjectForProcedure: %v", err)
	}
	got, err := transport.subjectFor(beyond)
	if err != nil {
		t.Fatalf("subjectFor(%q) past the cap: %v", beyond, err)
	}
	if got != want {
		t.Fatalf("subject past the cap = %q, want %q", got, want)
	}

	// The cap is not a functional limit: a normal call still succeeds even
	// though its procedure cannot be admitted to the full cache.
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: testSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: req.Value})
		},
	})
	service, err := Mount(conn, server)
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	client := connect.NewClient(transport)
	var res wrapperspb.StringValue
	if err := client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "still works"}, &res); err != nil {
		t.Fatalf("CallUnary with a full cache: %v", err)
	}
	if res.Value != "still works" {
		t.Fatalf("response = %q, want %q", res.Value, "still works")
	}
}

// cachedSubjectCount reports how many entries the transport has admitted.
func cachedSubjectCount(transport *Transport) int {
	count := 0
	transport.subjects.Range(func(_, _ any) bool {
		count++
		return true
	})
	return count
}

// TestSubjectCacheConcurrentBound pins the admission invariant of the
// procedure cache: an entry is admitted at most once, and the entry count never
// passes maxSubjectCache.
//
// Two bursts exercise it. The first has every worker ask for the same small set
// of new names, which is where a check-then-store admission counts one entry
// once per worker. The second has 64 workers walk 2000 distinct names each, so
// the cache crosses the cap while every worker is inserting, which is where a
// non-serialised check admits several entries for the last slot.
func TestSubjectCacheConcurrentBound(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	transport, err := NewTransport(conn)
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	balance := func(phase string) {
		t.Helper()
		count := int(transport.subjectCount.Load())
		cached := cachedSubjectCount(transport)
		if count != cached {
			t.Fatalf("%s: subjectCount = %d but the cache holds %d entries", phase, count, cached)
		}
		if count > maxSubjectCache {
			t.Fatalf("%s: cache holds %d entries, want at most %d", phase, count, maxSubjectCache)
		}
	}

	// Phase 1: the same names from every worker.
	const duplicates = 64
	var wg sync.WaitGroup
	for worker := 0; worker < 64; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < duplicates; i++ {
				procedure := fmt.Sprintf("/gateway.v1.Gateway/Shared%d", i)
				if _, err := transport.subjectFor(procedure); err != nil {
					t.Errorf("subjectFor(%q): %v", procedure, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	balance("duplicate lookups")

	// Phase 2: enough distinct names to cross the cap while all workers insert.
	var crossing sync.WaitGroup
	for worker := 0; worker < 64; worker++ {
		first := worker * 2000
		crossing.Add(1)
		go func() {
			defer crossing.Done()
			for i := 0; i < 2000; i++ {
				procedure := fmt.Sprintf("/gateway.v1.Gateway/Cross%d-%d", first, i)
				if _, err := transport.subjectFor(procedure); err != nil {
					t.Errorf("subjectFor(%q): %v", procedure, err)
					return
				}
			}
		}()
	}
	crossing.Wait()
	balance("cap crossing")
}
