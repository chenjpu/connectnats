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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	testServerStreamProcedure = "/acme.ping.v1.PingService/Count"
	testClientStreamProcedure = "/acme.ping.v1.PingService/Sum"
)

func serverStreamSpec() connect.Spec {
	return connect.Spec{Procedure: testServerStreamProcedure, StreamType: connect.StreamTypeServer}
}

func clientStreamSpec() connect.Spec {
	return connect.Spec{Procedure: testClientStreamProcedure, StreamType: connect.StreamTypeClient}
}

// TestServerStreamMessages drains a server-streaming response one message at a
// time and checks both sides' stats. count=1000 also covers the credit path
// when the window is unlimited, which is M4's focus.
func TestServerStreamMessages(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		name    string
		count   int
		options []Option
	}{
		{name: "one", count: 1, options: []Option{WithWindow(0), WithStreamMaxBytes(64 << 20)}},
		{name: "many", count: 1000, options: []Option{WithWindow(0), WithStreamMaxBytes(64 << 20)}},
		{name: "windowed", count: 100, options: []Option{WithWindow(2)}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			stats := make(chan connect.MessageStats, 1)
			server := connect.NewServer()
			server.Register(connect.Method{
				Spec: serverStreamSpec(),
				Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
					var req wrapperspb.StringValue
					if err := stream.Receive(&req); err != nil {
						return err
					}
					for i := 0; i < testCase.count; i++ {
						if err := stream.Send(&wrapperspb.StringValue{
							Value: fmt.Sprintf("%s/%d", req.Value, i),
						}); err != nil {
							return err
						}
					}
					info, _ := connect.CallInfoForServerContext(ctx)
					stats <- info.SendStats
					return nil
				},
			})
			transport := startService(t, server, testCase.options...)
			client := connect.NewClient(transport)

			ctx, info := connect.NewClientContext(context.Background())
			stream, err := client.CallServerStream(
				ctx,
				serverStreamSpec(),
				&wrapperspb.StringValue{Value: "req"},
			)
			if err != nil {
				t.Fatalf("CallServerStream: %v", err)
			}
			defer func() { _ = stream.Close() }()

			for i := 0; i < testCase.count; i++ {
				var msg wrapperspb.StringValue
				if err := stream.Receive(&msg); err != nil {
					t.Fatalf("Receive %d: %v", i, err)
				}
				if want := fmt.Sprintf("req/%d", i); msg.Value != want {
					t.Fatalf("message %d = %q, want %q", i, msg.Value, want)
				}
			}
			var extra wrapperspb.StringValue
			if err := stream.Receive(&extra); !errors.Is(err, io.EOF) {
				t.Fatalf("Receive after the stream ended = %v, want io.EOF", err)
			}
			select {
			case got := <-stats:
				if got.Size == 0 {
					t.Errorf("server SendStats = %+v, want a non-zero size", got)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("handler did not report SendStats")
			}
			if info.SendStats.Size == 0 {
				t.Errorf("client SendStats = %+v, want a non-zero size", info.SendStats)
			}
			if info.ReceiveStats.Size == 0 {
				t.Errorf("client ReceiveStats = %+v, want a non-zero size", info.ReceiveStats)
			}
		})
	}
}

// TestServerStreamSendHeaders covers an explicit SendHeaders: the response
// headers travel on their own frame, before the first message.
func TestServerStreamSendHeaders(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			info, _ := connect.CallInfoForServerContext(ctx)
			info.ResponseHeader().Set("x-stream-header", "yes")
			info.ResponseTrailer().Set("x-stream-trailer", "done")
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			if err := stream.SendHeaders(); err != nil {
				return err
			}
			// SendHeaders is idempotent and Send must not flush again.
			if err := stream.SendHeaders(); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "body"})
		},
	})
	client := connect.NewClient(startService(t, server))

	ctx, info := connect.NewClientContext(context.Background())
	stream, err := client.CallServerStream(
		ctx,
		serverStreamSpec(),
		&wrapperspb.StringValue{Value: "req"},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	defer func() { _ = stream.Close() }()

	var msg wrapperspb.StringValue
	if err := stream.Receive(&msg); err != nil {
		t.Fatalf("Receive: %v", err)
	}
	if msg.Value != "body" {
		t.Errorf("message = %q, want body", msg.Value)
	}
	if got := info.ResponseHeader().Get("x-stream-header"); got != "yes" {
		t.Errorf("header = %q, want yes", got)
	}
	if err := stream.Receive(&msg); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive after end = %v, want io.EOF", err)
	}
	if got := info.ResponseTrailer().Get("x-stream-trailer"); got != "done" {
		t.Errorf("trailer = %q, want done", got)
	}
}

// TestServerStreamDropsUnrepresentableTrailer checks the frame path mirrors the
// unary one: a trailer value containing CR/LF cannot ride in the end payload
// (decodeEndStream rejects it with InvalidArgument), so it is dropped with a
// warning and the handler's status still reaches the caller.
func TestServerStreamDropsUnrepresentableTrailer(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			info, _ := connect.CallInfoForServerContext(ctx)
			info.ResponseTrailer().Set("x-good", "kept")
			info.ResponseTrailer().SetValues("x-crlf", []string{"a\r\nb"})
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return connect.NewError(connect.CodeAborted, "handler failed")
		},
	})
	logs := &syncBuffer{}
	client := connect.NewClient(startService(t, server, WithLogger(slog.New(slog.NewTextHandler(logs, nil)))))

	ctx, info := connect.NewClientContext(context.Background())
	stream, err := client.CallServerStream(
		ctx,
		serverStreamSpec(),
		&wrapperspb.StringValue{Value: "req"},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	defer func() { _ = stream.Close() }()

	var msg wrapperspb.StringValue
	receiveErr := stream.Receive(&msg)
	if connect.CodeOf(receiveErr) != connect.CodeAborted {
		t.Fatalf("Receive = %v, want aborted", receiveErr)
	}
	if got := receiveErr.Error(); !strings.Contains(got, "handler failed") {
		t.Fatalf("error = %q, want the handler message", got)
	}
	if got := info.ResponseTrailer().Get("x-good"); got != "kept" {
		t.Errorf("trailer x-good = %q, want kept", got)
	}
	if info.ResponseTrailer().Has("x-crlf") {
		t.Errorf("trailer x-crlf survived: %v", info.ResponseTrailer().All())
	}
	requireLogged(t, logs.String(),
		`msg="`+msgDroppedMetadata+`"`,
		"kind=trailer",
		"name=X-Crlf",
	)
}

// TestServerStreamEarlyError checks that messages sent before a handler error
// still arrive, in order, ahead of the terminal error.
func TestServerStreamEarlyError(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			for i := 0; i < 3; i++ {
				if err := stream.Send(&wrapperspb.StringValue{Value: fmt.Sprint(i)}); err != nil {
					return err
				}
			}
			return connect.NewError(connect.CodePermissionDenied, "stop early")
		},
	})
	client := connect.NewClient(startService(t, server))

	stream, err := client.CallServerStream(
		context.Background(),
		serverStreamSpec(),
		&wrapperspb.StringValue{Value: "req"},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	defer func() { _ = stream.Close() }()

	for i := 0; i < 3; i++ {
		var msg wrapperspb.StringValue
		if err := stream.Receive(&msg); err != nil {
			t.Fatalf("Receive %d: %v", i, err)
		}
		if want := fmt.Sprint(i); msg.Value != want {
			t.Fatalf("message %d = %q, want %q", i, msg.Value, want)
		}
	}
	var msg wrapperspb.StringValue
	err = stream.Receive(&msg)
	natstest.RequireCode(t, err, connect.CodePermissionDenied)
	if !strings.Contains(err.Error(), "stop early") {
		t.Errorf("error = %q, want it to mention stop early", err)
	}
	// The terminal error of a streaming response is sticky.
	err = stream.Receive(&msg)
	natstest.RequireCode(t, err, connect.CodePermissionDenied)
}

// TestServerStreamTrailers checks that trailers survive the end payload with
// multiple values, binary values, and an empty value.
func TestServerStreamTrailers(t *testing.T) {
	t.Parallel()
	binary := []byte{0x00, 0xff, 0x10, 0x7f}
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			info, _ := connect.CallInfoForServerContext(ctx)
			info.ResponseTrailer().Add("x-multi", "a")
			info.ResponseTrailer().Add("x-multi", "b")
			info.ResponseTrailer().Set("x-binary-bin", connect.EncodeBinaryHeader(binary))
			info.ResponseTrailer().Set("x-empty", "")
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return stream.Send(&wrapperspb.StringValue{Value: "body"})
		},
	})
	client := connect.NewClient(startService(t, server))

	ctx, info := connect.NewClientContext(context.Background())
	stream, err := client.CallServerStream(
		ctx,
		serverStreamSpec(),
		&wrapperspb.StringValue{Value: "req"},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	defer func() { _ = stream.Close() }()

	var msg wrapperspb.StringValue
	if err := stream.Receive(&msg); err != nil {
		t.Fatalf("Receive: %v", err)
	}
	if err := stream.Receive(&msg); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive after end = %v, want io.EOF", err)
	}
	if got := info.ResponseTrailer().Values("x-multi"); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Errorf("x-multi = %v, want [a b]", got)
	}
	decoded, err := connect.DecodeBinaryHeader(info.ResponseTrailer().Get("x-binary-bin"))
	if err != nil {
		t.Fatalf("DecodeBinaryHeader: %v", err)
	}
	if !bytes.Equal(decoded, binary) {
		t.Errorf("binary trailer = %v, want %v", decoded, binary)
	}
	if !info.ResponseTrailer().Has("x-empty") {
		t.Error("empty trailer value was dropped")
	}
	for key := range info.ResponseHeader().All() {
		if strings.HasPrefix(key, "Connect-Trailer-") {
			t.Errorf("header carries trailer key %q", key)
		}
	}
}

// TestClientStreamMessages sends N requests, closes the send side, and reads
// the single response.
func TestClientStreamMessages(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		name    string
		count   int
		options []Option
	}{
		{name: "one", count: 1, options: []Option{WithWindow(0), WithStreamMaxBytes(64 << 20)}},
		{name: "many", count: 1000, options: []Option{WithWindow(0), WithStreamMaxBytes(64 << 20)}},
		{name: "windowed", count: 20, options: []Option{WithWindow(2)}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			received := make(chan connect.MessageStats, 1)
			server := connect.NewServer()
			server.Register(connect.Method{
				Spec: clientStreamSpec(),
				Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
					count := 0
					for {
						var req wrapperspb.Int32Value
						err := stream.Receive(&req)
						if errors.Is(err, io.EOF) {
							break
						}
						if err != nil {
							return err
						}
						count += int(req.Value)
					}
					info, _ := connect.CallInfoForServerContext(ctx)
					received <- info.ReceiveStats
					return stream.Send(&wrapperspb.Int32Value{Value: int32(count)})
				},
			})
			transport := startService(t, server, testCase.options...)
			client := connect.NewClient(transport)

			ctx, info := connect.NewClientContext(context.Background())
			stream, err := client.CallClientStream(ctx, clientStreamSpec())
			if err != nil {
				t.Fatalf("CallClientStream: %v", err)
			}
			defer func() { _ = stream.Close() }()

			for i := 0; i < testCase.count; i++ {
				if err := stream.Send(&wrapperspb.Int32Value{Value: 1}); err != nil {
					var terminal wrapperspb.Int32Value
					terminalErr := stream.Receive(&terminal)
					t.Fatalf("Send %d: %v (terminal: %v)", i, err, terminalErr)
				}
			}
			if err := stream.CloseSend(); err != nil {
				t.Fatalf("CloseSend: %v", err)
			}
			if err := stream.CloseSend(); err != nil {
				t.Fatalf("second CloseSend: %v", err)
			}
			var res wrapperspb.Int32Value
			if err := stream.Receive(&res); err != nil {
				t.Fatalf("Receive: %v", err)
			}
			if want := int32(testCase.count); res.Value != want {
				t.Errorf("response = %d, want %d", res.Value, want)
			}
			if info.SendStats.Size == 0 || info.ReceiveStats.Size == 0 {
				t.Errorf("stats = %+v/%+v, want non-zero sizes", info.SendStats, info.ReceiveStats)
			}
			select {
			case got := <-received:
				if got.Size == 0 {
					t.Errorf("server ReceiveStats = %+v, want a non-zero size", got)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("handler did not report ReceiveStats")
			}
			// Sending after the send side closed is an io.EOF, and a second
			// Receive is done too.
			if err := stream.Send(&wrapperspb.Int32Value{Value: 1}); !errors.Is(err, io.EOF) {
				t.Errorf("Send after CloseSend = %v, want io.EOF", err)
			}
			if err := stream.Receive(&res); !errors.Is(err, io.EOF) {
				t.Errorf("second Receive = %v, want io.EOF", err)
			}
		})
	}
}

// TestClientStreamEarlyError checks the response side of a client stream that
// the server rejects: the request direction reports io.EOF, and Receive keeps
// returning the server's error.
func TestClientStreamEarlyError(t *testing.T) {
	t.Parallel()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: clientStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.Int32Value
			if err := stream.Receive(&req); err != nil {
				return err
			}
			return connect.NewError(connect.CodePermissionDenied, "not allowed")
		},
	})
	client := connect.NewClient(startService(t, server))

	stream, err := client.CallClientStream(context.Background(), clientStreamSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	defer func() { _ = stream.Close() }()
	// The first message rides on open, which is what lets the handler run.
	if err := stream.Send(&wrapperspb.Int32Value{Value: 1}); err != nil {
		t.Fatalf("Send: %v", err)
	}

	var res wrapperspb.Int32Value
	err = stream.Receive(&res)
	natstest.RequireCode(t, err, connect.CodePermissionDenied)
	if !strings.Contains(err.Error(), "not allowed") {
		t.Errorf("error = %q, want it to mention not allowed", err)
	}
	// A client stream's terminal error stays sticky.
	err = stream.Receive(&res)
	natstest.RequireCode(t, err, connect.CodePermissionDenied)
	if err := stream.Send(&wrapperspb.Int32Value{Value: 1}); !errors.Is(err, io.EOF) {
		t.Errorf("Send after the server ended = %v, want io.EOF", err)
	}
}

// TestClientStreamResponseCardinality applies the exactly-one-response rule to
// client-streaming RPCs.
func TestClientStreamResponseCardinality(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		name      string
		responses int
		want      string
	}{
		{name: "zero", responses: 0, want: "zero messages"},
		{name: "two", responses: 2, want: "multiple messages"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			server := connect.NewServer()
			server.Register(connect.Method{
				Spec: clientStreamSpec(),
				Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
					for {
						var req wrapperspb.Int32Value
						err := stream.Receive(&req)
						if errors.Is(err, io.EOF) {
							break
						}
						if err != nil {
							return err
						}
					}
					for i := 0; i < testCase.responses; i++ {
						if err := stream.Send(&wrapperspb.Int32Value{Value: int32(i)}); err != nil {
							return err
						}
					}
					return nil
				},
			})
			client := connect.NewClient(startService(t, server))

			stream, err := client.CallClientStream(context.Background(), clientStreamSpec())
			if err != nil {
				t.Fatalf("CallClientStream: %v", err)
			}
			defer func() { _ = stream.Close() }()
			if err := stream.Send(&wrapperspb.Int32Value{Value: 1}); err != nil {
				t.Fatalf("Send: %v", err)
			}
			if err := stream.CloseSend(); err != nil {
				t.Fatalf("CloseSend: %v", err)
			}
			var res wrapperspb.Int32Value
			err = stream.Receive(&res)
			natstest.RequireCode(t, err, connect.CodeUnimplemented)
			if !strings.Contains(err.Error(), testCase.want) {
				t.Errorf("error = %q, want it to mention %q", err, testCase.want)
			}
		})
	}
}

// TestServerStreamCanceledMidStream checks that Close reaches the handler: its
// Send fails instead of blocking until the keepalive timeout.
func TestServerStreamCanceledMidStream(t *testing.T) {
	t.Parallel()
	sendErr := make(chan error, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			for i := 0; ; i++ {
				if err := stream.Send(&wrapperspb.StringValue{Value: fmt.Sprint(i)}); err != nil {
					sendErr <- err
					return err
				}
			}
		},
	})
	client := connect.NewClient(startService(t, server))

	stream, err := client.CallServerStream(
		context.Background(),
		serverStreamSpec(),
		&wrapperspb.StringValue{Value: "req"},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	var msg wrapperspb.StringValue
	if err := stream.Receive(&msg); err != nil {
		t.Fatalf("Receive: %v", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case err := <-sendErr:
		if err == nil {
			t.Fatal("handler Send returned nil after the client closed the stream")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler Send did not fail after the client closed the stream")
	}
}
