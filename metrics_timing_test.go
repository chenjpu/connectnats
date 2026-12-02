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
	"testing"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats/internal/natstest"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// TestMetricsTimingAndReady checks the timing fields of one server-streaming
// call whose handler is slow enough to be measured on every platform: both sides
// report a start time, a ready latency, and a duration that covers the handshake.
func TestMetricsTimingAndReady(t *testing.T) {
	t.Parallel()
	const handlerDelay = 20 * time.Millisecond
	recorder := newMetricsRecorder()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: serverStreamSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			var req wrapperspb.StringValue
			if err := stream.Receive(&req); err != nil {
				return err
			}
			time.Sleep(handlerDelay)
			return stream.Send(&wrapperspb.StringValue{Value: "pong:" + req.Value})
		},
	})
	transport := startService(t, server, WithMetrics(recorder.metrics()))

	stream, err := connect.NewClient(transport).CallServerStream(
		context.Background(),
		serverStreamSpec(),
		&wrapperspb.StringValue{Value: "hi"},
	)
	if err != nil {
		t.Fatalf("CallServerStream: %v", err)
	}
	var res wrapperspb.StringValue
	if err := stream.Receive(&res); err != nil {
		t.Fatalf("Receive: %v", err)
	}
	if err := stream.Receive(&wrapperspb.StringValue{}); !errors.Is(err, io.EOF) {
		t.Fatalf("second Receive = %v, want io.EOF", err)
	}
	_ = stream.Close()

	started, _, _ := recorder.snapshot()
	if len(started) != 2 {
		t.Fatalf("started callbacks = %d, want 2", len(started))
	}
	startedBySide := make(map[bool]time.Time, 2)
	streamID := started[0].StreamID
	for _, info := range started {
		if info.StreamID != streamID {
			t.Errorf("started stream IDs = %q and %q, want one ID", info.StreamID, streamID)
		}
		if info.StartedAt.IsZero() {
			t.Errorf("StreamStarted started at zero: %+v", info)
		}
		if info.Duration != 0 || info.OpenLatency != 0 || info.SendWait != 0 {
			t.Errorf("started callback carries end timing: %+v", info)
		}
		startedBySide[info.Server] = info.StartedAt
	}
	if startedBySide[true].Before(startedBySide[false]) {
		t.Errorf("server accepted at %v before the client created the call at %v", startedBySide[true], startedBySide[false])
	}

	ready := recorder.waitForReady(t, 2)
	if len(ready) != 2 {
		t.Fatalf("ready callbacks = %d, want 2", len(ready))
	}
	if ready[0].info.Server == ready[1].info.Server {
		t.Errorf("ready callbacks have the same side: %+v", ready)
	}
	latencyBySide := make(map[bool]time.Duration, 2)
	for _, event := range ready {
		if event.info.StreamID != streamID {
			t.Errorf("ready stream ID = %q, want %q", event.info.StreamID, streamID)
		}
		if !event.info.StartedAt.Equal(startedBySide[event.info.Server]) {
			t.Errorf("ready started at %v, want %v", event.info.StartedAt, startedBySide[event.info.Server])
		}
		if event.latency < 0 {
			t.Errorf("%+v reported negative ready latency %v", event.info, event.latency)
		}
		latencyBySide[event.info.Server] = event.latency
	}

	ended := recorder.waitForEnds(t, 2)
	for _, end := range ended[:2] {
		if !end.info.StartedAt.Equal(startedBySide[end.info.Server]) {
			t.Errorf("ended started at %v, want %v", end.info.StartedAt, startedBySide[end.info.Server])
		}
		if end.info.Duration < handlerDelay*3/4 {
			t.Errorf("%+v duration = %v, want at least %v", end.info, end.info.Duration, handlerDelay*3/4)
		}
		if end.info.OpenLatency != latencyBySide[end.info.Server] {
			t.Errorf(
				"%+v open latency = %v, want the StreamReady value %v",
				end.info,
				end.info.OpenLatency,
				latencyBySide[end.info.Server],
			)
		}
		if end.info.Duration < end.info.OpenLatency {
			t.Errorf("%+v duration %v is shorter than its open latency", end.info, end.info.Duration)
		}
		if end.info.SendWait != 0 {
			t.Errorf("%+v sent no blocking message, wait = %v", end.info, end.info.SendWait)
		}
	}
}

// TestMetricsClientOpenLatency measures a handshake that the test delays: a
// raw subscription answers the open with a ready frame after a pause, so the
// latency is observable on any clock.
func TestMetricsClientOpenLatency(t *testing.T) {
	t.Parallel()
	const readyDelay = 50 * time.Millisecond
	conn, _ := natstest.RunServer(t)
	recorder := newMetricsRecorder()
	transport, err := NewTransport(conn, WithMetrics(recorder.metrics()))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}
	subject, err := subjectForProcedure(testSubjectPrefix, bidiSpec().Procedure)
	if err != nil {
		t.Fatalf("subjectForProcedure: %v", err)
	}
	sub, err := conn.SubscribeSync(subject)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := conn.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	stream, err := transport.NewClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("NewClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	if err := stream.SendHeaders(); err != nil {
		t.Fatalf("SendHeaders: %v", err)
	}
	open, err := sub.NextMsg(5 * time.Second)
	if err != nil {
		t.Fatalf("receive open: %v", err)
	}

	// The client measured its latency from creation; answering only after the
	// pause makes the value clearly larger than a clock tick.
	time.Sleep(readyDelay)
	ready := map[string][]string{}
	setHeader(ready, headerFrame, string(frameReady))
	setHeaderInt(ready, headerProtocolVersion, protocolVersion)
	setHeader(ready, headerCodec, connect.CodecNameProto)
	setHeader(ready, headerContentEncoding, encodingIdentity)
	setHeaderInt(ready, headerWindow, 16)
	setHeader(ready, headerRequestSubject, nats.NewInbox()+".req")
	if err := conn.PublishMsg(&nats.Msg{
		Subject: open.Reply,
		Header:  nats.Header(ready),
	}); err != nil {
		t.Fatalf("publish ready: %v", err)
	}
	if err := conn.PublishMsg(&nats.Msg{
		Subject: open.Reply,
		Header:  nats.Header{headerFrame: {string(frameEnd)}},
	}); err != nil {
		t.Fatalf("publish end: %v", err)
	}

	var msg wrapperspb.StringValue
	if err := stream.Receive(&msg); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive = %v, want io.EOF", err)
	}
	readyEvents := recorder.waitForReady(t, 1)
	if readyEvents[0].info.Server {
		t.Errorf("ready callback came from the server: %+v", readyEvents[0].info)
	}
	if readyEvents[0].latency < readyDelay*3/4 {
		t.Errorf("ready latency = %v, want at least %v", readyEvents[0].latency, readyDelay*3/4)
	}
	for _, end := range recorder.waitForEnds(t, 1) {
		if end.info.OpenLatency != readyEvents[0].latency {
			t.Errorf("ended open latency = %v, want %v", end.info.OpenLatency, readyEvents[0].latency)
		}
		if end.info.Duration < end.info.OpenLatency {
			t.Errorf("duration %v is shorter than open latency %v", end.info.Duration, end.info.OpenLatency)
		}
	}
}

// TestMetricsOpenLatencyWithoutReady checks the documented zero: a call that
// ends before the handshake reports no open latency and no StreamReady event.
func TestMetricsOpenLatencyWithoutReady(t *testing.T) {
	t.Parallel()
	conn, _ := natstest.RunServer(t)
	recorder := newMetricsRecorder()
	transport, err := NewTransport(conn, WithMetrics(recorder.metrics()))
	if err != nil {
		t.Fatalf("NewTransport: %v", err)
	}

	var res wrapperspb.StringValue
	err = connect.NewClient(transport).CallUnary(
		context.Background(),
		testSpec(),
		&wrapperspb.StringValue{Value: "x"},
		&res,
	)
	natstest.RequireCode(t, err, connect.CodeUnavailable)

	ended := recorder.waitForEnds(t, 1)
	if ended[0].info.OpenLatency != 0 {
		t.Errorf("%+v open latency = %v, want zero without ready", ended[0].info, ended[0].info.OpenLatency)
	}
	if ended[0].info.StartedAt.IsZero() {
		t.Errorf("%+v started at zero", ended[0].info)
	}
	if ready := recorder.readySnapshot(); len(ready) != 0 {
		t.Errorf("ready callbacks = %d, want none", len(ready))
	}
}

// TestMetricsClientSendWait checks that Send reports how long it waited for the
// peer's window, on the client side.
func TestMetricsClientSendWait(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	release := make(chan struct{})
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			<-release
			for i := 0; i < 2; i++ {
				var req wrapperspb.StringValue
				if err := stream.Receive(&req); err != nil {
					return err
				}
			}
			return nil
		},
	})
	transport := startService(t, server, WithWindow(1), WithMetrics(recorder.metrics()))
	stream, err := connect.NewClient(transport).CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })

	if err := stream.Send(&wrapperspb.StringValue{Value: "one"}); err != nil {
		t.Fatalf("first Send: %v", err)
	}
	sendErr := make(chan error, 1)
	go func() {
		sendErr <- stream.Send(&wrapperspb.StringValue{Value: "two"})
	}()
	recorder.waitForBlocked(t)
	const pause = 20 * time.Millisecond
	time.Sleep(pause)
	close(release)
	if err := <-sendErr; err != nil {
		t.Fatalf("second Send: %v", err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("CloseSend: %v", err)
	}
	var end wrapperspb.StringValue
	if err := stream.Receive(&end); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive = %v, want io.EOF", err)
	}

	for _, report := range recorder.waitForEnds(t, 2)[:2] {
		if !report.info.Server {
			if report.info.SendWait < pause/2 {
				t.Errorf("client send wait = %v, want at least %v", report.info.SendWait, pause/2)
			}
			continue
		}
		if report.info.SendWait != 0 {
			t.Errorf("server send wait = %v, want zero", report.info.SendWait)
		}
	}
}

// TestMetricsServerSendWait checks the same measurement on the server side: the
// handler's second Send waits until the client consumes the first response.
func TestMetricsServerSendWait(t *testing.T) {
	t.Parallel()
	recorder := newMetricsRecorder()
	server := connect.NewServer()
	server.Register(connect.Method{
		Spec: bidiSpec(),
		Handler: func(_ context.Context, _ connect.Spec, stream connect.ServerStream) error {
			for _, value := range []string{"one", "two"} {
				if err := stream.Send(&wrapperspb.StringValue{Value: value}); err != nil {
					return err
				}
			}
			return nil
		},
	})
	transport := startService(t, server, WithWindow(1), WithMetrics(recorder.metrics()))
	stream, err := connect.NewClient(transport).CallClientStream(context.Background(), bidiSpec())
	if err != nil {
		t.Fatalf("CallClientStream: %v", err)
	}
	t.Cleanup(func() { _ = stream.Close() })
	if err := stream.SendHeaders(); err != nil {
		t.Fatalf("SendHeaders: %v", err)
	}
	recorder.waitForBlocked(t)
	const pause = 20 * time.Millisecond
	time.Sleep(pause)
	for _, value := range []string{"one", "two"} {
		var res wrapperspb.StringValue
		if err := stream.Receive(&res); err != nil {
			t.Fatalf("Receive: %v", err)
		}
		if res.Value != value {
			t.Fatalf("response = %q, want %q", res.Value, value)
		}
	}
	var end wrapperspb.StringValue
	if err := stream.Receive(&end); !errors.Is(err, io.EOF) {
		t.Fatalf("Receive after the responses = %v, want io.EOF", err)
	}

	for _, report := range recorder.waitForEnds(t, 2)[:2] {
		if report.info.Server {
			if report.info.SendWait < pause/2 {
				t.Errorf("server send wait = %v, want at least %v", report.info.SendWait, pause/2)
			}
			continue
		}
		if report.info.SendWait != 0 {
			t.Errorf("client send wait = %v, want zero", report.info.SendWait)
		}
	}
}
