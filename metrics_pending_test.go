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
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// waitForSideEnd waits for the StreamEnded callback of one side.
func (r *metricsRecorder) waitForSideEnd(t *testing.T, server bool) metricsEnd {
	t.Helper()
	var found metricsEnd
	eventually(t, 5*time.Second, "the stream to end", func() bool {
		_, ended, _ := r.snapshot()
		for _, end := range ended {
			if end.info.Server == server {
				found = end
				return true
			}
		}
		return false
	})
	return found
}

// TestMetricsPendingSnapshotClient checks that StreamEnded reports the
// responses the client dropped when its byte budget failed the stream.
func TestMetricsPendingSnapshotClient(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	const (
		messageSize = 500 << 10
		budget      = 1 << 20
	)
	sent := make(chan struct{})
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			defer close(sent)
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			for i := 0; i < 3; i++ {
				if err := stream.Send(&wrapperspb.StringValue{
					Value: strings.Repeat("x", messageSize),
				}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	transport := startService(t, server,
		WithWindow(0),
		WithStreamMaxBytes(budget),
		WithCompressMinBytes(1<<30),
		WithMetrics(recorder.metrics()),
	)
	stream, err := connect.NewClient(transport).CallServerStream(
		context.Background(),
		serverStreamSpec(),
		&wrapperspb.StringValue{Value: "hi"},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	defer func() { _ = stream.Close() }()

	// Two messages fit the budget; the third aborts the stream before the test
	// consumes anything.
	<-sent
	end := recorder.waitForSideEnd(t, false)
	if connect.CodeOf(end.err) != connect.CodeResourceExhausted {
		t.Fatalf("client end error = %v, want resource_exhausted", end.err)
	}
	if end.info.PendingMessages != 2 {
		t.Errorf("pending messages = %d, want 2", end.info.PendingMessages)
	}
	if end.info.PendingBytes <= 0 || end.info.PendingBytes > budget {
		t.Errorf("pending bytes = %d, want (0, %d]", end.info.PendingBytes, budget)
	}
}

// TestMetricsPendingSnapshotServer checks the server half: a handler that
// never reads leaves the request buffered, and StreamEnded reports it.
func TestMetricsPendingSnapshotServer(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	const requestSize = 64 << 10
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(context.Context, connect.Spec, connect.ServerStream) error {
			// Deliberately ignore the request: it stays queued until the
			// stream ends, which is exactly what StreamEnded reports.
			return connect.NewError(connect.CodeInvalidArgument, "rejected")
		},
	})
	transport := startService(t, server,
		WithCompressMinBytes(1<<30),
		WithMetrics(recorder.metrics()),
	)
	stream, err := connect.NewClient(transport).CallServerStream(
		context.Background(),
		serverStreamSpec(),
		&wrapperspb.StringValue{Value: strings.Repeat("x", requestSize)},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	defer func() { _ = stream.Close() }()
	var res wrapperspb.StringValue
	if err := stream.Receive(&res); connect.CodeOf(err) != connect.CodeInvalidArgument {
		t.Fatalf("Receive error = %v, want invalid_argument", err)
	}

	end := recorder.waitForSideEnd(t, true)
	if end.info.PendingMessages != 1 {
		t.Errorf("pending messages = %d, want 1", end.info.PendingMessages)
	}
	if end.info.PendingBytes <= requestSize {
		t.Errorf("pending bytes = %d, want more than the %d-byte payload", end.info.PendingBytes, requestSize)
	}
}
