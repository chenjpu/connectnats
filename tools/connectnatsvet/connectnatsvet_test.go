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

package connectnatsvet_test

import (
	"testing"

	"golang.org/x/tools/go/analysis/analysistest"

	"github.com/chenjpu/connectnats/tools/connectnatsvet"
)

// Each rule has its own fixture package: analysistest matches every want
// comment in the package against the analyzer under test, so mixing the rules
// in one package would leave the other rules' wants unmatched.
func TestHandlerContext(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), connectnatsvet.HandlerContext, "example.com/handler")
}

func TestStreamClose(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), connectnatsvet.StreamClose, "example.com/stream")
}

func TestUnaryContext(t *testing.T) {
	analysistest.Run(t, analysistest.TestData(), connectnatsvet.UnaryContext, "example.com/unary")
}
