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

import "runtime/debug"

// recoverCallback is deferred by the function that invokes a user-supplied
// Metrics callback. NATS has no net/http-style recovery layer, and a callback
// often runs on a goroutine this package owns, so an unrecovered panic would
// either take down the process or exit a reader loop and leave the call
// hanging. Recovering at the invocation keeps the failure local: it is logged
// with the callback name and stack, and one internal counter records it. The
// operation that reported the callback then continues.
//
// The defer must sit in the invoking helper, not around a whole goroutine: a
// goroutine-level recover would also swallow panics from the library's own
// code and turn a bug into a call that never finishes.
func (o *options) recoverCallback(where string) {
	recovered := recover()
	if recovered == nil {
		return
	}
	if o == nil {
		return
	}
	o.callbackPanics.Add(1)
	o.logCallbackPanic(where, recovered, debug.Stack())
}

// panicCleaner is a client call that can end itself after a panic in
// user-supplied codec or compressor code.
type panicCleaner interface {
	abortPanic()
}

// recoverClientPanic is deferred by a helper that invokes user-supplied codec
// or compressor code. The panic still reaches the caller, but the call must not
// stay attached without a terminal state: release it first, then re-panic with
// the original value. The defer must sit in a helper that holds no call lock,
// because abortPanic takes the call's lock to record the terminal state.
func recoverClientPanic(call panicCleaner) {
	recovered := recover()
	if recovered == nil {
		return
	}
	call.abortPanic()
	panic(recovered)
}
