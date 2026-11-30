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

package natstest

import (
	"context"
	"errors"
	"io"
	"testing"

	"connectrpc.com/connect/v2"
)

// RequireCode asserts that err is a *connect.Error with the wanted code.
func RequireCode(t testing.TB, err error, want connect.Code) {
	t.Helper()
	if err == nil {
		t.Fatalf("natstest: want code %v, got nil error", want)
	}
	var connectErr *connect.Error
	if !errors.As(err, &connectErr) {
		t.Fatalf("natstest: want *connect.Error, got %T: %v", err, err)
	}
	if connectErr.Code() != want {
		t.Fatalf("natstest: want code %v, got %v (%v)", want, connectErr.Code(), err)
	}
}

// RequireEOF asserts that err is io.EOF.
func RequireEOF(t testing.TB, err error) {
	t.Helper()
	if !errors.Is(err, io.EOF) {
		t.Fatalf("natstest: want io.EOF, got %v", err)
	}
}

// RequireCanceled asserts that err is context.Canceled.
func RequireCanceled(t testing.TB, err error) {
	t.Helper()
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("natstest: want context.Canceled, got %v", err)
	}
}
