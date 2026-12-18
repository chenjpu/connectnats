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
	"log/slog"
	"sync"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
)

// TestMetricsPublishFailuresFrameStream checks the server StreamEnded mapping
// for frame streams: a failed terminal publish is counted, a delivered one is
// not, and clients never report the server-only field.
func TestMetricsPublishFailuresFrameStream(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)

	t.Run("failed end", func(t *testing.T) {
		recorder := newMetricsRecorder()
		stream := &serverStream{
			conn: conn,
			opts: &options{metrics: recorder.metrics()},
			// An empty publish subject makes the end publish fail
			// deterministically before it reaches NATS.
			service:        &Service{},
			info:           &connect.CallInfo{},
			streamID:       "metrics-end-failed",
			spec:           connect.Spec{Procedure: testPingProcedure},
			respInbox:      "",
			headersFlushed: true,
			queue:          newFrameQueue(1),
			ctx:            context.Background(),
			cancel:         func() {},
		}
		stream.finalize(nil)
		stream.service.finish(stream)

		ended := recorder.waitForEnds(t, 1)
		if got := ended[0].info.PublishFailures; got != 1 {
			t.Fatalf("StreamEnded PublishFailures = %d, want 1: %+v", got, ended[0].info)
		}
	})

	t.Run("delivered end", func(t *testing.T) {
		recorder := newMetricsRecorder()
		const inbox = "test.metrics.frame.end"
		sub, err := conn.SubscribeSync(inbox)
		if err != nil {
			t.Fatalf("SubscribeSync: %v", err)
		}
		t.Cleanup(func() { _ = sub.Unsubscribe() })

		stream := &serverStream{
			conn:           conn,
			opts:           &options{metrics: recorder.metrics()},
			service:        &Service{},
			info:           &connect.CallInfo{},
			streamID:       "metrics-end-delivered",
			spec:           connect.Spec{Procedure: testPingProcedure},
			respInbox:      inbox,
			headersFlushed: true,
			queue:          newFrameQueue(1),
			ctx:            context.Background(),
			cancel:         func() {},
		}
		stream.finalize(nil)
		if _, err := sub.NextMsg(2 * time.Second); err != nil {
			t.Fatalf("end frame was not delivered: %v", err)
		}
		stream.service.finish(stream)

		ended := recorder.waitForEnds(t, 1)
		if got := ended[0].info.PublishFailures; got != 0 {
			t.Fatalf("StreamEnded PublishFailures = %d, want 0: %+v", got, ended[0].info)
		}
	})
}

// TestMetricsPublishFailuresCountsFailedAttempts pins the documented
// semantics: PublishFailures counts failed terminal publish attempts, not
// distinct frames. abortWith publishes an end frame and, if that fails,
// finalize retries it; when both attempts fail the same end contributes 2.
func TestMetricsPublishFailuresCountsFailedAttempts(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	recorder := newMetricsRecorder()
	stream := &serverStream{
		conn:           conn,
		opts:           &options{metrics: recorder.metrics()},
		service:        &Service{},
		info:           &connect.CallInfo{},
		streamID:       "metrics-end-failed-twice",
		spec:           connect.Spec{Procedure: testPingProcedure},
		respInbox:      "",
		headersFlushed: true,
		queue:          newFrameQueue(1),
		ctx:            context.Background(),
		cancel:         func() {},
	}
	stream.cond = sync.NewCond(&stream.mu)

	stream.abortWith(errorf(connect.CodeUnavailable, "server is shutting down"))
	stream.finalize(nil)
	stream.service.finish(stream)

	ended := recorder.waitForEnds(t, 1)
	if got := ended[0].info.PublishFailures; got != 2 {
		t.Fatalf("StreamEnded PublishFailures = %d, want 2 (one per failed publish attempt): %+v", got, ended[0].info)
	}
}

// TestMetricsPublishFailuresUnaryCall checks the single-message twin: only a
// status that never reached the peer is counted on StreamEnded.
func TestMetricsPublishFailuresUnaryCall(t *testing.T) {
	t.Parallel()

	t.Run("failed status", func(t *testing.T) {
		logs := &syncBuffer{}
		recorder := newMetricsRecorder()
		call := newUnaryCallForTest(t, "", logs)
		call.opts.metrics = recorder.metrics()
		call.service = &Service{unaryLive: 1}

		call.finish(errorf(connect.CodeInvalidArgument, "handler failed"))
		call.cleanup()

		ended := recorder.waitForEnds(t, 1)
		if got := ended[0].info.PublishFailures; got != 1 {
			t.Fatalf("StreamEnded PublishFailures = %d, want 1: %+v", got, ended[0].info)
		}
		if got := connect.CodeOf(ended[0].err); got != connect.CodeInvalidArgument {
			t.Fatalf("StreamEnded error code = %v, want invalid_argument", got)
		}
	})

	t.Run("delivered status", func(t *testing.T) {
		logs := &syncBuffer{}
		recorder := newMetricsRecorder()
		const inbox = "test.metrics.unary.delivered"
		call := newUnaryCallForTest(t, inbox, logs)
		sub, err := call.conn.SubscribeSync(inbox)
		if err != nil {
			t.Fatalf("SubscribeSync: %v", err)
		}
		t.Cleanup(func() { _ = sub.Unsubscribe() })
		call.opts.metrics = recorder.metrics()
		call.service = &Service{unaryLive: 1}

		call.finish(errorf(connect.CodeInvalidArgument, "handler failed"))
		if _, err := sub.NextMsg(2 * time.Second); err != nil {
			t.Fatalf("status was not delivered: %v", err)
		}
		call.cleanup()

		ended := recorder.waitForEnds(t, 1)
		if got := ended[0].info.PublishFailures; got != 0 {
			t.Fatalf("StreamEnded PublishFailures = %d, want 0: %+v", got, ended[0].info)
		}
	})
}

// blockingLogWriter stops a log write until release is closed, pinning the
// window after abortWith has counted a failed status publish and released
// cleanup but before its warning is written.
type blockingLogWriter struct {
	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (w *blockingLogWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.entered) })
	<-w.release
	return len(p), nil
}

// TestUnaryCleanupWaitsForAbortStatusPublish covers the abortWith/cleanup
// race: the handler goroutine may enter cleanup immediately after the context
// is canceled, while abortWith is still publishing the status. StreamEnded
// must wait for that publish so the count is final, and must not wait for the
// failure warning: a blocked log sink cannot hold the concurrency slot.
func TestUnaryCleanupWaitsForAbortStatusPublish(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	writer := &blockingLogWriter{
		entered: make(chan struct{}),
		release: make(chan struct{}),
	}
	call := newUnaryCallForTest(t, "", &syncBuffer{})
	call.opts.logger = slog.New(slog.NewTextHandler(writer, nil))
	call.opts.metrics = recorder.metrics()
	call.service = &Service{unaryLive: 1}

	aborted := make(chan struct{})
	go func() {
		call.abortWith(errorf(connect.CodeUnavailable, "server is shutting down"))
		close(aborted)
	}()
	select {
	case <-writer.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("abortWith never reached the publish-failure log")
	}

	cleaned := make(chan struct{})
	go func() {
		call.cleanup()
		close(cleaned)
	}()
	select {
	case <-cleaned:
	case <-time.After(5 * time.Second):
		t.Fatal("cleanup waited for the blocked publish-failure log")
	}
	// The publish failure was counted before cleanup unblocked, even though
	// abortWith itself is still stuck writing the warning.
	_, ended, _ := recorder.snapshot()
	if len(ended) != 1 {
		t.Fatalf("StreamEnded calls = %d, want 1", len(ended))
	}
	if got := ended[0].info.PublishFailures; got != 1 {
		t.Fatalf("StreamEnded PublishFailures = %d, want 1", got)
	}
	if got := connect.CodeOf(ended[0].err); got != connect.CodeUnavailable {
		t.Fatalf("StreamEnded error code = %v, want unavailable", got)
	}
	select {
	case <-aborted:
		t.Fatal("abortWith returned before its log write completed")
	default:
	}

	close(writer.release)
	select {
	case <-aborted:
	case <-time.After(5 * time.Second):
		t.Fatal("abortWith did not return after the log was released")
	}
	if got := call.publishFailures.Load(); got != 1 {
		t.Fatalf("publishFailures after late log = %d, want 1", got)
	}
	if _, ended, _ := recorder.snapshot(); len(ended) != 1 {
		t.Fatalf("StreamEnded calls after late log = %d, want 1", len(ended))
	}
}
