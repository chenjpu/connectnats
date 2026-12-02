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
	"strings"
	"testing"
	"unicode/utf8"
)

func TestTruncateUTF8(t *testing.T) {
	t.Parallel()
	// Three-byte runes: a cut at 1024 lands inside the 342nd rune.
	message := strings.Repeat("错", 400)
	got := truncateUTF8(message)
	if len(got) > errorFieldMaxBytes {
		t.Fatalf("length = %d, want at most %d", len(got), errorFieldMaxBytes)
	}
	if !utf8.ValidString(got) {
		t.Fatalf("truncated message is not valid UTF-8: %q", got)
	}
	if !strings.HasPrefix(message, got) {
		t.Fatalf("truncation changed the prefix: %q", got)
	}
	if short := truncateUTF8("short"); short != "short" {
		t.Fatalf("short message = %q, want unchanged", short)
	}
}
