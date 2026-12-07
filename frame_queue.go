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
	"sync"
	"sync/atomic"

	"github.com/nats-io/nats.go"
)

// frameQueue is the per-call inbox that the pool demux writes into. Every
// stream owns one queue and the demux never blocks on it: a full queue fails
// this call with DataLoss instead of stalling every other call on the
// transport.
type frameQueue struct {
	frames    chan *nats.Msg
	overflow  chan struct{}
	closeOnce sync.Once
	// dropped counts the frames the demux discarded because frames was full.
	dropped atomic.Int64
}

// newFrameQueue returns a queue with room for capacity frames.
func newFrameQueue(capacity int) *frameQueue {
	return &frameQueue{
		frames:   make(chan *nats.Msg, capacity),
		overflow: make(chan struct{}),
	}
}

// deliver hands one frame to the reader without blocking. A full queue wakes
// the reader through overflow, which then fails the call, and counts the drop.
func (q *frameQueue) deliver(msg *nats.Msg) {
	select {
	case <-q.overflow:
		return
	default:
	}
	select {
	case q.frames <- msg:
	default:
		q.dropped.Add(1)
		q.closeOnce.Do(func() { close(q.overflow) })
	}
}
