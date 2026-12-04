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

import "testing"

// TestByteEnvelopeSentinel pins the derived buffering envelope from
// pool-registry-audit.md §4.5 as executable numbers. The point is not to
// re-test the defaults one by one (TestDefaultSizeLimits does that) but to
// fail when a default changes the published envelope, so the audit table and
// the back-calculation table in production-deployment.md §5 cannot drift
// silently. It uses NATS' default max_payload because that, not
// WithReadMaxBytes, is the limit a default deployment hits first.
func TestByteEnvelopeSentinel(t *testing.T) {
	t.Parallel()
	opts, err := newOptions(nil)
	if err != nil {
		t.Fatalf("newOptions: %v", err)
	}

	const natsDefaultMaxPayload = int64(1 << 20)
	effective := natsDefaultMaxPayload
	if int64(opts.readMaxBytes) < effective {
		effective = int64(opts.readMaxBytes)
	}

	perStream := int64(opts.window) * effective
	frameEnvelope := int64(opts.maxConcurrent) * perStream
	unaryEnvelope := int64(opts.maxConcurrent) * effective
	poolEnvelope := int64(max(opts.readBuffer, minPoolQueue)) * effective

	for _, tc := range []struct {
		name string
		got  int64
		want int64
	}{
		{"per-stream pending bytes", perStream, 16 << 20},
		{"server frame streams", frameEnvelope, 16 << 30},
		{"server unary calls", unaryEnvelope, 1 << 30},
		{"shared response pool", poolEnvelope, 1 << 30},
	} {
		if tc.got != tc.want {
			t.Errorf("%s = %d bytes, want %d: a default changed, so pool-registry-audit.md §4.5 and the production-deployment.md §5 back-calculation table must be re-derived",
				tc.name, tc.got, tc.want)
		}
	}

	// WithStreamMaxBytes is the only supported way to go below the window
	// product, so its default must stay disabled.
	if opts.streamMaxBytes != 0 {
		t.Errorf("streamMaxBytes = %d, want 0 (disabled)", opts.streamMaxBytes)
	}
}
