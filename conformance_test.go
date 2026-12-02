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
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectinprocess"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// conformanceCase is one behavior every transport must reproduce. The server is
// fresh per case, so cases may reuse procedures without interfering.
type conformanceCase struct {
	name     string
	register func(*connect.Server)
	run      func(*testing.T, *connect.Client)
}

// transportFactory builds one transport around an already-configured server.
// connectinprocess wires the server directly; the NATS transport mounts it and
// dials back over a per-case NATS server.
type transportFactory struct {
	name string
	new  func(*testing.T, *connect.Server) connect.Transport
}

// TestConformance runs the same behavioral cases against connectinprocess and
// connectnats. A disagreement means the NATS transport drifted from connect's
// semantics, not that the wire format differs.
func TestConformance(t *testing.T) {
	t.Parallel()
	factories := []transportFactory{
		{
			name: "inprocess",
			new: func(_ *testing.T, server *connect.Server) connect.Transport {
				return connectinprocess.New(server)
			},
		},
		{
			name: "nats",
			new: func(t *testing.T, server *connect.Server) connect.Transport {
				t.Helper()
				return startService(t, server)
			},
		},
	}
	cases := []conformanceCase{
		{
			name:     "unary_receive_eof",
			register: func(server *connect.Server) { server.Register(echoMethod(testPingProcedure, "pong:")) },
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				stream, err := client.CallClientStream(context.Background(), testSpec())
				if err != nil {
					t.Fatalf("CallClientStream: %v", err)
				}
				if err := stream.Send(&wrapperspb.StringValue{Value: "hi"}); err != nil {
					t.Fatalf("Send: %v", err)
				}
				if err := stream.CloseSend(); err != nil {
					t.Fatalf("CloseSend: %v", err)
				}
				var res wrapperspb.StringValue
				if err := stream.Receive(&res); err != nil {
					t.Fatalf("Receive: %v", err)
				}
				if res.Value != "pong:hi" {
					t.Errorf("response = %q, want pong:hi", res.Value)
				}
				var second wrapperspb.StringValue
				if err := stream.Receive(&second); !errors.Is(err, io.EOF) {
					t.Errorf("second Receive = %v, want io.EOF", err)
				}
			},
		},
		{
			name: "unary_error_details",
			register: func(server *connect.Server) {
				server.Register(connect.Method{
					Spec: testSpec(),
					Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
						var req wrapperspb.StringValue
						if err := stream.Receive(&req); err != nil {
							return err
						}
						payload, err := proto.Marshal(&wrapperspb.StringValue{Value: "why"})
						if err != nil {
							return err
						}
						return connect.NewError(connect.CodeNotFound, "missing").
							WithDetail(&connect.ErrorDetail{
								Type:  "google.protobuf.StringValue",
								Value: payload,
							})
					},
				})
			},
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				var res wrapperspb.StringValue
				err := client.CallUnary(
					context.Background(),
					testSpec(),
					&wrapperspb.StringValue{Value: "hi"},
					&res,
				)
				if connect.CodeOf(err) != connect.CodeNotFound {
					t.Fatalf("error = %v, want not_found", err)
				}
				connectErr, ok := errors.AsType[*connect.Error](err)
				if !ok {
					t.Fatalf("error %v is not a *connect.Error", err)
				}
				if connectErr.Message() != "missing" {
					t.Errorf("message = %q, want missing", connectErr.Message())
				}
				details := connectErr.Details()
				if len(details) != 1 {
					t.Fatalf("details = %d, want 1", len(details))
				}
				if details[0].Type != "google.protobuf.StringValue" {
					t.Errorf("detail type = %q", details[0].Type)
				}
				var value wrapperspb.StringValue
				if err := proto.Unmarshal(details[0].Value, &value); err != nil {
					t.Fatalf("unmarshal detail: %v", err)
				}
				if value.Value != "why" {
					t.Errorf("detail value = %q, want why", value.Value)
				}
			},
		},
		{
			name: "headers_and_trailers",
			register: func(server *connect.Server) {
				server.Register(connect.Method{
					Spec: testSpec(),
					Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
						info, ok := connect.CallInfoForServerContext(ctx)
						if !ok {
							return connect.NewError(connect.CodeInternal, "missing CallInfo")
						}
						if got := info.RequestHeader().Get("X-Req"); got != "v" {
							return connect.NewError(connect.CodeInvalidArgument, "missing request header")
						}
						info.ResponseHeader().Set("X-Res", "h")
						info.ResponseTrailer().Set("X-Trailer", "t")
						var req wrapperspb.StringValue
						if err := stream.Receive(&req); err != nil {
							return err
						}
						return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
					},
				})
			},
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				ctx, info := connect.NewClientContext(context.Background())
				info.RequestHeader().Set("X-Req", "v")
				stream, err := client.CallClientStream(ctx, testSpec())
				if err != nil {
					t.Fatalf("CallClientStream: %v", err)
				}
				if err := stream.Send(&wrapperspb.StringValue{Value: "hi"}); err != nil {
					t.Fatalf("Send: %v", err)
				}
				if err := stream.CloseSend(); err != nil {
					t.Fatalf("CloseSend: %v", err)
				}
				var res wrapperspb.StringValue
				if err := stream.Receive(&res); err != nil {
					t.Fatalf("Receive: %v", err)
				}
				var end wrapperspb.StringValue
				if err := stream.Receive(&end); !errors.Is(err, io.EOF) {
					t.Fatalf("Receive after the response = %v, want io.EOF", err)
				}
				if got := info.ResponseHeader().Get("X-Res"); got != "h" {
					t.Errorf("response header = %q, want h", got)
				}
				if got := info.ResponseTrailer().Get("X-Trailer"); got != "t" {
					t.Errorf("response trailer = %q, want t", got)
				}
			},
		},
		{
			name: "server_stream",
			register: func(server *connect.Server) {
				server.Register(connect.Method{
					Spec: serverStreamSpec(),
					Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
						var req wrapperspb.StringValue
						if err := stream.Receive(&req); err != nil {
							return err
						}
						for i := 0; i < 3; i++ {
							if err := stream.Send(&wrapperspb.StringValue{Value: req.Value}); err != nil {
								return err
							}
						}
						return nil
					},
				})
			},
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				stream, err := client.CallServerStream(
					context.Background(),
					serverStreamSpec(),
					&wrapperspb.StringValue{Value: "tick"},
				)
				if err != nil {
					t.Fatalf("CallServerStream: %v", err)
				}
				for i := 0; i < 3; i++ {
					var res wrapperspb.StringValue
					if err := stream.Receive(&res); err != nil {
						t.Fatalf("Receive %d: %v", i, err)
					}
					if res.Value != "tick" {
						t.Errorf("response %d = %q, want tick", i, res.Value)
					}
				}
				var end wrapperspb.StringValue
				if err := stream.Receive(&end); !errors.Is(err, io.EOF) {
					t.Errorf("Receive after the responses = %v, want io.EOF", err)
				}
			},
		},
		{
			name: "client_stream",
			register: func(server *connect.Server) {
				server.Register(connect.Method{
					Spec: clientStreamSpec(),
					Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
						var sum int32
						for {
							var req wrapperspb.Int32Value
							err := stream.Receive(&req)
							if errors.Is(err, io.EOF) {
								break
							}
							if err != nil {
								return err
							}
							sum += req.Value
						}
						return stream.Send(&wrapperspb.Int32Value{Value: sum})
					},
				})
			},
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				stream, err := client.CallClientStream(context.Background(), clientStreamSpec())
				if err != nil {
					t.Fatalf("CallClientStream: %v", err)
				}
				for _, v := range []int32{1, 2, 3} {
					if err := stream.Send(&wrapperspb.Int32Value{Value: v}); err != nil {
						t.Fatalf("Send(%d): %v", v, err)
					}
				}
				if err := stream.CloseSend(); err != nil {
					t.Fatalf("CloseSend: %v", err)
				}
				var res wrapperspb.Int32Value
				if err := stream.Receive(&res); err != nil {
					t.Fatalf("Receive: %v", err)
				}
				if res.Value != 6 {
					t.Errorf("sum = %d, want 6", res.Value)
				}
				var end wrapperspb.Int32Value
				if err := stream.Receive(&end); !errors.Is(err, io.EOF) {
					t.Errorf("Receive after the response = %v, want io.EOF", err)
				}
			},
		},
		{
			name: "bidi",
			register: func(server *connect.Server) {
				server.Register(connect.Method{
					Spec: bidiSpec(),
					Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
						for {
							var req wrapperspb.Int32Value
							err := stream.Receive(&req)
							if errors.Is(err, io.EOF) {
								return nil
							}
							if err != nil {
								return err
							}
							if err := stream.Send(&wrapperspb.Int32Value{Value: req.Value * 2}); err != nil {
								return err
							}
						}
					},
				})
			},
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				stream, err := client.CallClientStream(context.Background(), bidiSpec())
				if err != nil {
					t.Fatalf("CallClientStream: %v", err)
				}
				for _, v := range []int32{1, 2, 3} {
					if err := stream.Send(&wrapperspb.Int32Value{Value: v}); err != nil {
						t.Fatalf("Send(%d): %v", v, err)
					}
					var res wrapperspb.Int32Value
					if err := stream.Receive(&res); err != nil {
						t.Fatalf("Receive: %v", err)
					}
					if res.Value != v*2 {
						t.Errorf("response = %d, want %d", res.Value, v*2)
					}
				}
				if err := stream.CloseSend(); err != nil {
					t.Fatalf("CloseSend: %v", err)
				}
				var end wrapperspb.Int32Value
				if err := stream.Receive(&end); !errors.Is(err, io.EOF) {
					t.Errorf("Receive after the responses = %v, want io.EOF", err)
				}
			},
		},
		{
			name: "unary_plain_error_scrubbed",
			register: func(server *connect.Server) {
				server.Register(connect.Method{
					Spec: testSpec(),
					Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
						var req wrapperspb.StringValue
						if err := stream.Receive(&req); err != nil {
							return err
						}
						return errors.New("boom: secret detail")
					},
				})
			},
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				var res wrapperspb.StringValue
				err := client.CallUnary(
					context.Background(),
					testSpec(),
					&wrapperspb.StringValue{Value: "hi"},
					&res,
				)
				if connect.CodeOf(err) != connect.CodeUnknown {
					t.Fatalf("error = %v, want unknown", err)
				}
				connectErr, ok := errors.AsType[*connect.Error](err)
				if !ok {
					t.Fatalf("error %v is not a *connect.Error", err)
				}
				if connectErr.Message() != "" {
					t.Errorf("message = %q, want empty", connectErr.Message())
				}
			},
		},
		{
			name: "unary_remote_error_scrubbed",
			register: func(server *connect.Server) {
				server.Register(connect.Method{
					Spec: testSpec(),
					Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
						var req wrapperspb.StringValue
						if err := stream.Receive(&req); err != nil {
							return err
						}
						return connect.NewError(connect.CodePermissionDenied, "upstream").WithRemote()
					},
				})
			},
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				var res wrapperspb.StringValue
				err := client.CallUnary(
					context.Background(),
					testSpec(),
					&wrapperspb.StringValue{Value: "hi"},
					&res,
				)
				if connect.CodeOf(err) != connect.CodeInternal {
					t.Fatalf("error = %v, want internal", err)
				}
				connectErr, ok := errors.AsType[*connect.Error](err)
				if !ok {
					t.Fatalf("error %v is not a *connect.Error", err)
				}
				if connectErr.Message() != "" {
					t.Errorf("message = %q, want empty", connectErr.Message())
				}
			},
		},
		{
			name: "unary_context_error_scrubbed",
			register: func(server *connect.Server) {
				server.Register(connect.Method{
					Spec: testSpec(),
					Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
						var req wrapperspb.StringValue
						if err := stream.Receive(&req); err != nil {
							return err
						}
						return context.DeadlineExceeded
					},
				})
			},
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				var res wrapperspb.StringValue
				err := client.CallUnary(
					context.Background(),
					testSpec(),
					&wrapperspb.StringValue{Value: "hi"},
					&res,
				)
				if connect.CodeOf(err) != connect.CodeDeadlineExceeded {
					t.Fatalf("error = %v, want deadline_exceeded", err)
				}
				connectErr, ok := errors.AsType[*connect.Error](err)
				if !ok {
					t.Fatalf("error %v is not a *connect.Error", err)
				}
				if connectErr.Message() != "" {
					t.Errorf("message = %q, want empty", connectErr.Message())
				}
			},
		},
		{
			name: "unary_zero_response",
			register: func(server *connect.Server) {
				server.Register(connect.Method{
					Spec: testSpec(),
					Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
						var req wrapperspb.StringValue
						if err := stream.Receive(&req); err != nil {
							return err
						}
						return nil
					},
				})
			},
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				var res wrapperspb.StringValue
				err := client.CallUnary(
					context.Background(),
					testSpec(),
					&wrapperspb.StringValue{Value: "hi"},
					&res,
				)
				if connect.CodeOf(err) != connect.CodeUnimplemented {
					t.Fatalf("error = %v, want unimplemented", err)
				}
			},
		},
		{
			name:     "unary_empty_message",
			register: func(server *connect.Server) { server.Register(echoMethod(testPingProcedure, "pong:")) },
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				var res wrapperspb.StringValue
				if err := client.CallUnary(
					context.Background(),
					testSpec(),
					&wrapperspb.StringValue{},
					&res,
				); err != nil {
					t.Fatalf("CallUnary: %v", err)
				}
				if res.Value != "pong:" {
					t.Errorf("response = %q, want pong:", res.Value)
				}
			},
		},
		{
			name:     "unary_large_message",
			register: func(server *connect.Server) { server.Register(echoMethod(testPingProcedure, "pong:")) },
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				payload := strings.Repeat("x", 128<<10)
				var res wrapperspb.StringValue
				if err := client.CallUnary(
					context.Background(),
					testSpec(),
					&wrapperspb.StringValue{Value: payload},
					&res,
				); err != nil {
					t.Fatalf("CallUnary: %v", err)
				}
				if res.Value != "pong:"+payload {
					t.Errorf("response length = %d, want %d", len(res.Value), len(payload)+5)
				}
			},
		},
		{
			name: "unary_long_error_message",
			register: func(server *connect.Server) {
				server.Register(connect.Method{
					Spec: testSpec(),
					Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
						var req wrapperspb.StringValue
						if err := stream.Receive(&req); err != nil {
							return err
						}
						return connect.NewError(connect.CodeInvalidArgument, strings.Repeat("m", 4096))
					},
				})
			},
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				var res wrapperspb.StringValue
				err := client.CallUnary(
					context.Background(),
					testSpec(),
					&wrapperspb.StringValue{Value: "hi"},
					&res,
				)
				if connect.CodeOf(err) != connect.CodeInvalidArgument {
					t.Fatalf("error = %v, want invalid_argument", err)
				}
				connectErr, ok := errors.AsType[*connect.Error](err)
				if !ok {
					t.Fatalf("error %v is not a *connect.Error", err)
				}
				if got := len(connectErr.Message()); got != 4096 {
					t.Errorf("message length = %d, want 4096", got)
				}
			},
		},
		{
			name: "unary_deadline",
			register: func(server *connect.Server) {
				server.Register(connect.Method{
					Spec: testSpec(),
					Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
						var req wrapperspb.StringValue
						if err := stream.Receive(&req); err != nil {
							return err
						}
						<-ctx.Done()
						return ctx.Err()
					},
				})
			},
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
				defer cancel()
				var res wrapperspb.StringValue
				err := client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res)
				if connect.CodeOf(err) != connect.CodeDeadlineExceeded {
					t.Fatalf("error = %v, want deadline_exceeded", err)
				}
			},
		},
		{
			name: "unary_cancel",
			register: func(server *connect.Server) {
				server.Register(connect.Method{
					Spec: testSpec(),
					Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
						var req wrapperspb.StringValue
						if err := stream.Receive(&req); err != nil {
							return err
						}
						<-ctx.Done()
						return ctx.Err()
					},
				})
			},
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				go func() {
					time.Sleep(50 * time.Millisecond)
					cancel()
				}()
				var res wrapperspb.StringValue
				err := client.CallUnary(ctx, testSpec(), &wrapperspb.StringValue{Value: "hi"}, &res)
				if connect.CodeOf(err) != connect.CodeCanceled {
					t.Fatalf("error = %v, want canceled", err)
				}
			},
		},
		{
			name: "server_stream_zero_messages",
			register: func(server *connect.Server) {
				server.Register(connect.Method{
					Spec: serverStreamSpec(),
					Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
						var req wrapperspb.StringValue
						if err := stream.Receive(&req); err != nil {
							return err
						}
						return nil
					},
				})
			},
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				stream, err := client.CallServerStream(
					context.Background(),
					serverStreamSpec(),
					&wrapperspb.StringValue{Value: "hi"},
				)
				if err != nil {
					t.Fatalf("CallServerStream: %v", err)
				}
				var res wrapperspb.StringValue
				if err := stream.Receive(&res); !errors.Is(err, io.EOF) {
					t.Fatalf("Receive = %v, want io.EOF", err)
				}
			},
		},
		{
			name: "server_stream_error_after_messages",
			register: func(server *connect.Server) {
				server.Register(connect.Method{
					Spec: serverStreamSpec(),
					Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
						var req wrapperspb.StringValue
						if err := stream.Receive(&req); err != nil {
							return err
						}
						for i := 0; i < 2; i++ {
							if err := stream.Send(&wrapperspb.StringValue{Value: "tick"}); err != nil {
								return err
							}
						}
						return connect.NewError(connect.CodeNotFound, "gone")
					},
				})
			},
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				stream, err := client.CallServerStream(
					context.Background(),
					serverStreamSpec(),
					&wrapperspb.StringValue{Value: "hi"},
				)
				if err != nil {
					t.Fatalf("CallServerStream: %v", err)
				}
				for i := 0; i < 2; i++ {
					var res wrapperspb.StringValue
					if err := stream.Receive(&res); err != nil {
						t.Fatalf("Receive %d: %v", i, err)
					}
				}
				var res wrapperspb.StringValue
				err = stream.Receive(&res)
				if connect.CodeOf(err) != connect.CodeNotFound {
					t.Fatalf("error = %v, want not_found", err)
				}
				if connectErr, ok := errors.AsType[*connect.Error](err); ok && connectErr.Message() != "gone" {
					t.Errorf("message = %q, want gone", connectErr.Message())
				}
			},
		},
		{
			name: "bidi_send_after_close_send",
			register: func(server *connect.Server) {
				server.Register(connect.Method{
					Spec: bidiSpec(),
					Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
						for {
							var req wrapperspb.Int32Value
							err := stream.Receive(&req)
							if errors.Is(err, io.EOF) {
								return nil
							}
							if err != nil {
								return err
							}
						}
					},
				})
			},
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				stream, err := client.CallClientStream(context.Background(), bidiSpec())
				if err != nil {
					t.Fatalf("CallClientStream: %v", err)
				}
				if err := stream.Send(&wrapperspb.Int32Value{Value: 1}); err != nil {
					t.Fatalf("Send: %v", err)
				}
				if err := stream.CloseSend(); err != nil {
					t.Fatalf("CloseSend: %v", err)
				}
				if err := stream.Send(&wrapperspb.Int32Value{Value: 2}); !errors.Is(err, io.EOF) {
					t.Fatalf("Send after CloseSend = %v, want io.EOF", err)
				}
				var res wrapperspb.Int32Value
				if err := stream.Receive(&res); !errors.Is(err, io.EOF) {
					t.Errorf("Receive = %v, want io.EOF", err)
				}
			},
		},
		{
			name: "client_stream_many_messages",
			register: func(server *connect.Server) {
				server.Register(connect.Method{
					Spec: clientStreamSpec(),
					Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
						var sum int32
						for {
							var req wrapperspb.Int32Value
							err := stream.Receive(&req)
							if errors.Is(err, io.EOF) {
								break
							}
							if err != nil {
								return err
							}
							sum += req.Value
						}
						return stream.Send(&wrapperspb.Int32Value{Value: sum})
					},
				})
			},
			run: func(t *testing.T, client *connect.Client) {
				t.Helper()
				stream, err := client.CallClientStream(context.Background(), clientStreamSpec())
				if err != nil {
					t.Fatalf("CallClientStream: %v", err)
				}
				var want int32
				for i := int32(1); i <= 200; i++ {
					if err := stream.Send(&wrapperspb.Int32Value{Value: i}); err != nil {
						t.Fatalf("Send(%d): %v", i, err)
					}
					want += i
				}
				if err := stream.CloseSend(); err != nil {
					t.Fatalf("CloseSend: %v", err)
				}
				var res wrapperspb.Int32Value
				if err := stream.Receive(&res); err != nil {
					t.Fatalf("Receive: %v", err)
				}
				if res.Value != want {
					t.Errorf("sum = %d, want %d", res.Value, want)
				}
				var end wrapperspb.Int32Value
				if err := stream.Receive(&end); !errors.Is(err, io.EOF) {
					t.Errorf("Receive after the response = %v, want io.EOF", err)
				}
			},
		},
	}

	for _, factory := range factories {
		for _, testCase := range cases {
			t.Run(factory.name+"/"+testCase.name, func(t *testing.T) {
				t.Parallel()
				server := connect.NewServer()
				testCase.register(server)
				client := connect.NewClient(factory.new(t, server))
				testCase.run(t, client)
			})
		}
	}
}
