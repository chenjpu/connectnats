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

package natstest

import (
	"context"
	"errors"
	"io"
	"testing"

	"connectrpc.com/connect/v2"
)

// RequireCode asserts that err is a *connect.Error with the wanted code.
func RequireCode(tb testing.TB, err error, want connect.Code) {
	tb.Helper()
	if err == nil {
		tb.Fatalf("natstest: want code %v, got nil error", want)
	}
	connectErr, ok := errors.AsType[*connect.Error](err)
	if !ok || connectErr == nil {
		// A typed nil stored in a non-nil interface satisfies ok but cannot be
		// dereferenced; report it as the mismatch it is instead of panicking.
		tb.Fatalf("natstest: want *connect.Error, got %T: %v", err, err)
	}
	if connectErr.Code() != want {
		tb.Fatalf("natstest: want code %v, got %v (%v)", want, connectErr.Code(), err)
	}
}

// RequireEOF asserts that err is io.EOF.
func RequireEOF(tb testing.TB, err error) {
	tb.Helper()
	if !errors.Is(err, io.EOF) {
		tb.Fatalf("natstest: want io.EOF, got %v", err)
	}
}

// RequireCanceled asserts that err is context.Canceled.
func RequireCanceled(tb testing.TB, err error) {
	tb.Helper()
	if !errors.Is(err, context.Canceled) {
		tb.Fatalf("natstest: want context.Canceled, got %v", err)
	}
}
