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
	"context"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestUnaryDeadlineRequired pins the opt-in strict mode: without a deadline the
// call is rejected before it publishes, and the transport stays usable, so a
// rejected call cannot have consumed a route or a concurrency slot.
func TestUnaryDeadlineRequired(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	transport := startService(t, server, WithUnaryDeadlineRequired())
	client := connect.NewClient(transport)

	var res wrapperspb.StringValue
	err := client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res)
	if got := connect.CodeOf(err); got != connect.CodeInvalidArgument {
		t.Fatalf("CallUnary without a deadline: code = %v (err = %v), want %v", got, err, connect.CodeInvalidArgument)
	}

	// The same transport must still serve a call that carries a deadline; if
	// the rejected call had left a slot or a cancel route behind, this fails.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res = wrapperspb.StringValue{}
	if err := client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res); err != nil {
		t.Fatalf("CallUnary with a deadline: %v", err)
	}
	if res.Value != "pong:hi" {
		t.Fatalf("value = %q, want %q", res.Value, "pong:hi")
	}
}

// TestUnaryDeadlineOptionalByDefault pins that the strict check is opt-in: the
// default transport still serves a deadline-less call that the server answers.
func TestUnaryDeadlineOptionalByDefault(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(echoMethod(testPingProcedure, "pong:"))
	transport := startService(t, server)
	client := connect.NewClient(transport)

	var res wrapperspb.StringValue
	if err := client.CallUnary(context.Background(), testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res); err != nil {
		t.Fatalf("CallUnary without a deadline: %v", err)
	}
	if res.Value != "pong:hi" {
		t.Fatalf("value = %q, want %q", res.Value, "pong:hi")
	}
}
