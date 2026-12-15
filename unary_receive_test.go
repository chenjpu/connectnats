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

	"connectrpc.com/connect/v2"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestUnaryReceiveReleasesTheRequestPayload pins the lifetime the Receive
// comment promises: once the single request has been decoded, neither the
// pointer nor the inline field still references the payload, so a large body is
// collectable while a slow handler is still running. requestData is a field of
// the call rather than a separate allocation, so nil-ing request alone would
// keep the body alive until the call ended.
func TestUnaryReceiveReleasesTheRequestPayload(t *testing.T) {
	t.Parallel()
	opts, err := newOptions(nil)
	if err != nil {
		t.Fatalf("newOptions: %v", err)
	}
	call := &serverUnaryCall{
		opts:          opts,
		info:          &connect.CallInfo{},
		codec:         opts.codec(opts.sendCodec),
		requestCoding: encodingIdentity,
		ctx:           context.Background(),
	}
	// wrapperspb.Int32Value{Value: 42} on the wire.
	call.requestData = streamMessage{raw: []byte{0x08, 0x2a}}
	call.request = &call.requestData

	var got wrapperspb.Int32Value
	if err := call.Receive(&got); err != nil {
		t.Fatalf("Receive: %v", err)
	}
	if got.Value != 42 {
		t.Fatalf("value = %d, want 42", got.Value)
	}
	if call.request != nil {
		t.Fatal("call.request still points at the consumed request")
	}
	if call.requestData.raw != nil {
		t.Fatalf("call.requestData.raw still holds %d bytes after Receive", len(call.requestData.raw))
	}
}

// TestUnaryReceiveEarlyReturnReleasesTheRequestPayload covers the other exit
// from Receive: when the call was aborted or the peer canceled it before the
// handler read the request, the early return must release the buffered body
// just like the decode path does.
func TestUnaryReceiveEarlyReturnReleasesTheRequestPayload(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name         string
		aborted      bool
		peerCanceled bool
	}{
		{name: "aborted", aborted: true},
		{name: "peer canceled", peerCanceled: true},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			opts, err := newOptions(nil)
			if err != nil {
				t.Fatalf("newOptions: %v", err)
			}
			call := &serverUnaryCall{
				opts:          opts,
				info:          &connect.CallInfo{},
				codec:         opts.codec(opts.sendCodec),
				requestCoding: encodingIdentity,
				ctx:           context.Background(),
				aborted:       testCase.aborted,
				peerCanceled:  testCase.peerCanceled,
				err:           errorf(connect.CodeCanceled, "call is over"),
			}
			call.requestData = streamMessage{raw: []byte{0x08, 0x2a}}
			call.request = &call.requestData

			var got wrapperspb.Int32Value
			err = call.Receive(&got)
			if connect.CodeOf(err) != connect.CodeCanceled {
				t.Fatalf("Receive error = %v, want canceled", err)
			}
			if call.request != nil {
				t.Fatal("call.request still points at the buffered request")
			}
			if call.requestData.raw != nil {
				t.Fatalf("call.requestData.raw still holds %d bytes after the early return", len(call.requestData.raw))
			}
		})
	}
}
