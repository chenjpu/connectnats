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

// callLimiter bounds how many calls one Service or Transport runs at once. A
// nil limiter is unlimited, so the zero value and WithMaxConcurrentCalls(0)
// both disable the bound.
//
// acquire never blocks. Neither a NATS dispatch callback nor a client-side
// stream constructor has a useful place to wait, so a call that finds every
// slot taken must fail and let the caller decide whether to retry.
type callLimiter chan struct{}

// newCallLimiter returns a limiter for limit concurrent calls, or nil for no
// limit.
func newCallLimiter(limit int) callLimiter {
	if limit <= 0 {
		return nil
	}
	return make(callLimiter, limit)
}

// acquire takes one slot without blocking and reports whether it succeeded.
func (l callLimiter) acquire() bool {
	if l == nil {
		return true
	}
	select {
	case l <- struct{}{}:
		return true
	default:
		return false
	}
}

// release returns one slot. It is a no-op on an unlimited limiter.
func (l callLimiter) release() {
	if l != nil {
		<-l
	}
}
