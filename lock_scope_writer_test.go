//go:build c6proto

package connectnats

import (
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// This file is the prototype behind ADR-055, and it is deliberately tagged so
// it never runs in CI: it compares the reader's progress under two ways of
// publishing the same blocked frame, and only the second is hypothetical.
//
//	go test -tags c6proto -run TestWriterPrototypeUnblocksReader -v .
//
// It does not implement the writer design. A real one has to own the send
// state (seq, credit accounting, headersFlushed) and put terminal frames in the
// same order, which is the part ADR-055 says needs its own batch. What this
// measures is only the mechanism: with the publish outside mu, the per-stream
// reader keeps consuming frames while the socket is stalled.

// inboundBurst runs handleInbound on ping frames until it completes max of them
// or window elapses, and returns how many it completed. A ping is never
// terminal and never publishes back, so the count reflects only lock access.
func inboundBurst(stream *serverStream, max int32, window time.Duration) int32 {
	var done atomic.Int32
	deadline := time.Now().Add(window)
	go func() {
		frame := newFrame(framePing)
		msg := &nats.Msg{Header: nats.Header(frame.header)}
		for done.Load() < max && time.Now().Before(deadline) {
			stream.handleInbound(msg)
			done.Add(1)
		}
	}()
	time.Sleep(window)
	return done.Load()
}

// TestWriterPrototypeUnblocksReader is the A/B behind ADR-055. Both arms hold
// one 32 KiB publish against the same stalled socket for the same 400 ms write
// timeout; they differ only in whether that publish happens under mu.
func TestWriterPrototypeUnblocksReader(t *testing.T) {
	const (
		frames = 200
		window = 200 * time.Millisecond
	)

	t.Run("publish under mu (current)", func(t *testing.T) {
		stream := stalledStream(t)
		frame := newFrame(frameMsg)
		payload := make([]byte, 32*1024)

		locked := make(chan struct{})
		held := make(chan time.Duration, 1)
		go func() {
			stream.mu.Lock()
			close(locked)
			start := time.Now()
			_ = stream.publishRawLocked("connect.rpc.test.Service/Method", frame, payload)
			held <- time.Since(start)
			stream.mu.Unlock()
		}()
		<-locked
		time.Sleep(50 * time.Millisecond)

		kept := inboundBurst(stream, frames, window)
		blocked := <-held
		t.Logf("publish held mu for %v; reader completed %d/%d frames in %v", blocked, kept, frames, window)
		if kept != 0 {
			t.Fatalf("reader completed %d frames while mu was held by the publish; want 0", kept)
		}
	})

	t.Run("publish in a writer goroutine (prototype)", func(t *testing.T) {
		stream := stalledStream(t)
		frame := newFrame(frameMsg)
		payload := make([]byte, 32*1024)

		queue := make(chan *nats.Msg, 1)
		published := make(chan time.Duration, 1)
		go func() {
			msg := <-queue
			start := time.Now()
			_ = stream.conn.PublishMsg(msg)
			published <- time.Since(start)
		}()
		queue <- &nats.Msg{
			Subject: "connect.rpc.test.Service/Method",
			Header:  nats.Header(frame.header),
			Data:    payload,
		}
		time.Sleep(50 * time.Millisecond)

		kept := inboundBurst(stream, frames, window)
		blocked := <-published
		t.Logf("publish blocked %v off mu; reader completed %d/%d frames in %v", blocked, kept, frames, window)
		if blocked < streamProbeTimeout/2 {
			t.Fatalf("publish returned in %v, want it blocked on the socket; the comparison proves nothing", blocked)
		}
		if kept != frames {
			t.Fatalf("reader completed %d frames, want all %d: the writer must not serialise the reader", kept, frames)
		}
	})
}
