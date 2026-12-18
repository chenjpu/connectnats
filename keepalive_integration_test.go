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
	"errors"
	"io"
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nuid"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestKeepaliveValidatesOptions(t *testing.T) {
	t.Parallel()
	for _, testCase := range []struct {
		name     string
		interval time.Duration
		timeout  time.Duration
	}{
		{name: "interval only", interval: 10 * time.Millisecond},
		{name: "timeout only", timeout: 10 * time.Millisecond},
		{name: "negative interval", interval: -1, timeout: 10 * time.Millisecond},
		{name: "timeout below interval", interval: 100 * time.Millisecond, timeout: 50 * time.Millisecond},
		{name: "timeout below twice the interval", interval: 30 * time.Second, timeout: 31 * time.Second},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			if _, err := newOptions([]Option{WithKeepalive(testCase.interval, testCase.timeout)}); err == nil {
				t.Fatal("want an error, got nil")
			}
		})
	}
	if _, err := newOptions([]Option{WithKeepalive(0, 0)}); err != nil {
		t.Fatalf("WithKeepalive(0, 0) should be valid: %v", err)
	}
	if _, err := newOptions([]Option{WithKeepalive(30*time.Second, 60*time.Second)}); err != nil {
		t.Fatalf("WithKeepalive(30s, 60s) should be valid: %v", err)
	}
}

// TestClientKeepaliveExpiresSilentServer is M6-T6 on the client: after the
// handshake a server that publishes nothing is declared dead once the timeout
// passes. The failure is sticky Unavailable on both Receive and Send, and the
// client's pings were reaching the server in the meantime.
func TestClientKeepaliveExpiresSilentServer(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	subject, err := subjectForProcedure(testSubjectPrefix, testBidiProcedure)
	if err != nil {
		t.Fatalf("subjectForProcedure: %v", err)
	}
	opens := make(chan *nats.Msg, 1)
	openSub, err := conn.ChanSubscribe(subject, opens)
	if err != nil {
		t.Fatalf("subscribe open subject: %v", err)
	}
	t.Cleanup(func() { _ = openSub.Unsubscribe() })
	// The fake server must be visible to NATS before the client may publish.
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush open subscription: %v", err)
	}

	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	pings := make(chan struct{}, 32)
	go func() {
		// Fake server: answer open with ready, then never send again.
		var open *nats.Msg
		select {
		case open = <-opens:
		case <-done:
			return
		}
		// The fake server owns the request inbox in the frame form: it picks the
		// subject, subscribes to it, and returns it in ready.
		reqInbox := "_INBOX." + nuid.Next() + "." + nuid.Next() + ".req"
		frames := make(chan *nats.Msg, 32)
		inboxSub, subErr := conn.ChanSubscribe(reqInbox, frames)
		if subErr != nil {
			return
		}
		defer func() { _ = inboxSub.Unsubscribe() }()
		if flushErr := conn.Flush(); flushErr != nil {
			return
		}
		readyHeaders := readyFrameHeaders(16)
		setHeader(readyHeaders, headerRequestSubject, reqInbox)
		if publishErr := conn.PublishMsg(&nats.Msg{
			Subject: open.Reply,
			Header:  nats.Header(readyHeaders),
		}); publishErr != nil {
			return
		}
		for {
			select {
			case msg, ok := <-frames:
				if !ok {
					return
				}
				frame, parseErr := parseFrame(msg.Header, msg.Data)
				if parseErr == nil && frame.kind == framePing {
					select {
					case pings <- struct{}{}:
					default:
					}
				}
			case <-done:
				return
			}
		}
	}()

	transport, err := NewTransport(conn, WithKeepalive(50*time.Millisecond, 250*time.Millisecond))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	client := connect.NewClient(transport)
	stream, err := client.CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	defer func() { _ = stream.Close() }()

	start := time.Now()
	var msg wrapperspb.StringValue
	err = stream.Receive(&msg)
	elapsed := time.Since(start)
	natstest.RequireCode(t, err, connect.CodeUnavailable)
	if elapsed < 100*time.Millisecond || elapsed > 3*time.Second {
		t.Fatalf("Receive failed after %v (%v), want roughly the keepalive timeout", elapsed, err)
	}
	if sendErr := stream.Send(&wrapperspb.StringValue{Value: "late"}); errors.Is(sendErr, io.EOF) {
		t.Fatal("Send after a keepalive failure returned io.EOF, want the sticky Unavailable")
	} else {
		natstest.RequireCode(t, sendErr, connect.CodeUnavailable)
	}
	eventually(t, time.Second, "a keepalive ping", func() bool { return len(pings) > 0 })
}

// TestServerKeepaliveExpiresSilentClient is M6-T6 on the server: an idle
// handler is released when the client stops sending, and no end frame is
// published to a peer that is presumed dead.
func TestServerKeepaliveExpiresSilentClient(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	handlerErr := make(chan error, 1)
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: connect.Spec{Procedure: testPingProcedure, StreamType: connect.StreamTypeBidi},
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			err := stream.Receive(&req)
			handlerErr <- err
			return err
		},
	})
	service, err := Mount(conn, server, WithKeepalive(50*time.Millisecond, 250*time.Millisecond))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	call := newRawCall(t, conn, testPingProcedure, "bidi")
	call.open(nil, nil)
	call.expect(frameReady)
	// The server pings before it gives up on the silent peer.
	call.expect(framePing)

	select {
	case err := <-handlerErr:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("handler Receive = %v, want context.Canceled", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("handler was not released after the keepalive timeout")
	}
	for {
		frame := nextFrameWithin(t, call, 200*time.Millisecond)
		if frame == nil {
			return
		}
		if frame.kind == frameEnd {
			t.Fatal("server published an end frame for a peer it declared dead")
		}
	}
}

// TestKeepaliveOneSidedDisableKillsTheEnabledSide pins the deployment rule that
// keepalive must be enabled on both peers. The server disables it and stays
// idle; the client keeps the default behaviour. Because the disabled server
// never pings, the client's last-seen time stops advancing and the client
// declares a healthy stream dead. This is not a bug the library can detect at
// runtime: there is no keepalive capability bit in the handshake.
func TestKeepaliveOneSidedDisableKillsTheEnabledSide(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	const interval = 50 * time.Millisecond
	const timeout = 250 * time.Millisecond

	handlerRelease := make(chan struct{})
	t.Cleanup(func() { close(handlerRelease) })
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			// Stay idle: the server sends nothing, not even a ping.
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-handlerRelease:
				return nil
			}
		},
	})
	service, err := Mount(conn, server, WithKeepalive(0, 0))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn, WithKeepalive(interval, timeout))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })
	client := connect.NewClient(transport)

	// The deadline is far beyond the keepalive timeout, so it only fires when
	// the expiry path is broken; then the code is DeadlineExceeded and the
	// assertion below still fails fast instead of hanging the gate.
	ctx, cancel := context.WithTimeout(context.Background(), 8*timeout)
	defer cancel()
	stream, err := client.CallServerStream(
		ctx,
		serverStreamSpec(),
		&wrapperspb.StringValue{Value: "silent server"},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })

	start := time.Now()
	var msg wrapperspb.StringValue
	err = stream.Receive(&msg)
	elapsed := time.Since(start)
	natstest.RequireCode(t, err, connect.CodeUnavailable)
	if elapsed < timeout/2 || elapsed > 5*timeout {
		t.Fatalf("Receive failed after %v, want roughly the keepalive timeout %v", elapsed, timeout)
	}
}

// TestKeepaliveIdleStreamSurvivesManyIntervals is the other half of the
// false-positive boundary: a stream with no data for twenty ping intervals is
// not silent, because ping frames refresh the peer's last-seen time. Only a
// peer that stops sending every frame at all is declared dead.
func TestKeepaliveIdleStreamSurvivesManyIntervals(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	const interval = 50 * time.Millisecond
	timeout := 10 * interval
	idle := 20 * interval // twice the timeout: only pings can bridge it

	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			time.Sleep(idle)
			return stream.Send(&wrapperspb.StringValue{Value: "alive"})
		},
	})
	service, err := Mount(conn, server, WithKeepalive(interval, timeout))
	if err != nil {
		t.Fatalf("Mount: %v", err)
	}
	t.Cleanup(func() { _ = service.Shutdown(context.Background()) })

	transport, err := NewTransport(conn, WithKeepalive(interval, timeout))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	t.Cleanup(func() { _ = transport.Close() })

	client := connect.NewClient(transport)
	stream, err := client.CallServerStream(
		context.Background(),
		serverStreamSpec(),
		&wrapperspb.StringValue{Value: "idle"},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })

	var msg wrapperspb.StringValue
	if err := stream.Receive(&msg); err != nil {
		t.Fatalf("idle stream was declared dead: %v", err)
	}
	if msg.Value != "alive" {
		t.Fatalf("response = %q, want %q", msg.Value, "alive")
	}
}
