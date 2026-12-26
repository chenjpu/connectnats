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
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// TestClientLateMetadataAfterTerminalIsInvisible pins that a locally
// terminated stream never mutates CallInfo fields the caller may read after
// Receive or Close returned. The opening grace period keeps the route alive,
// so a late ready can still be processed for cancel; its response metadata and
// CallInfo fields belong to a call that has already ended.
func TestClientLateMetadataAfterTerminalIsInvisible(t *testing.T) {
	t.Run("late ready", func(t *testing.T) {
		stream, info, conn := newMetadataClientStream(t)
		absorbOpen(t, conn, stream)
		if err := stream.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		publishMatrixFrame(t, conn, stream.respInbox, frameReady, func(headers map[string][]string) {
			setHeaderInt(headers, headerProtocolVersion, protocolVersion)
			setHeader(headers, headerCodec, "proto")
			setHeader(headers, headerContentEncoding, encodingIdentity)
			setHeaderInt(headers, headerWindow, 16)
			setHeader(headers, headerRequestSubject, nats.NewInbox()+".srv.req")
			setHeader(headers, headerResponsePrefix+"Late", "from-ready")
		}, nil)
		eventually(t, 5*time.Second, "the late ready to be processed for cancellation", func() bool {
			return sampleClient(stream).ready
		})
		if got := info.ResponseHeader().Get("Late"); got != "" {
			t.Fatalf("late ready metadata reached CallInfo: Late = %q", got)
		}
	})

	t.Run("headers after terminal", func(t *testing.T) {
		stream, info, conn := newMetadataClientStream(t)
		absorbOpen(t, conn, stream)
		publishMatrixReady(t, conn, stream.respInbox)
		eventually(t, 5*time.Second, "ready", func() bool {
			return sampleClient(stream).ready
		})
		if err := stream.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}

		raw := map[string][]string{}
		setHeader(raw, headerFrame, frameHeaders.String())
		setHeader(raw, headerResponsePrefix+"Late", "from-headers")
		late, err := parseFrame(raw, nil)
		if err != nil {
			t.Fatalf("parseFrame: %v", err)
		}
		if stream.handleHeaders(late) {
			t.Fatal("handleHeaders accepted a frame after terminal")
		}
		if got := info.ResponseHeader().Get("Late"); got != "" {
			t.Fatalf("late headers metadata reached CallInfo: Late = %q", got)
		}
	})
}
