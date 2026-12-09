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

// Command connectnats-vet runs this module's checks as a go vet tool.
//
// It carries only the checks in connectnatsvet: -vettool replaces the default
// analyzer set rather than extending it, so the standard checks stay on their
// own command. Run both:
//
//	go vet ./...
//	go vet -vettool=$(which connectnats-vet) ./...
package main

import (
	"golang.org/x/tools/go/analysis/unitchecker"

	"github.com/chenjpu/connectnats/tools/connectnatsvet"
)

func main() {
	unitchecker.Main(connectnatsvet.Analyzers...)
}
