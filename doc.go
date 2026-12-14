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

// Package connectnats provides a NATS transport for connect-go v2.
//
// The package implements version 1 of the Connect-over-NATS wire protocol, the
// only version 1.x speaks. The architecture is described in docs/design.md, the
// normative wire protocol in docs/protocol.md, and the implementation plan in
// docs/development-plan.md. The wire layer (frame parsing, header handling,
// subject mapping, end-stream messages, flow-control arithmetic), the server
// transport, and the client transport support unary, server-streaming,
// client-streaming, and bidirectional-streaming calls end to end. Unary calls
// are one request message and one response message; streaming calls use frames.
// A bidirectional stream allows one Send and one Receive to run concurrently, and
// CloseSend closes only the request direction: the handler may keep sending.
// Streaming calls of every shape use the same session, credit, and termination
// path. Trailing metadata travels in the end frame for streams and in the
// response header for unary calls, so no separate trailer frame exists.
//
// In short, the transport has two forms. A unary RPC publishes one request on a
// per-procedure subject, so queue groups can balance calls across service
// instances, and the server answers with one message on the caller's reply
// inbox; there is no open/ready handshake and no per-call request inbox. A
// streaming RPC is a session made of two NATS subjects: one for client-to-server
// frames and one for server-to-client frames. Its open frame is published on the
// per-procedure subject, and after that all frames stay on the two per-RPC
// subjects, which keeps a stream pinned to the instance that accepted it. Neither
// side subscribes per call for either form: the client pools every response inbox
// under one wildcard subscription per Transport, and the server pools every
// request inbox under one per Service, so the subscription footprint does not
// grow with concurrency. Unary calls reuse the streaming message codec,
// compression, deadline, and cancellation rules but terminate with a single
// response. Keepalive is shared: one loop covers every stream of a Transport or
// Service, so idle streams do not each own a timer goroutine. Termination of a
// stream uses connect's own end-stream message shape, carrying the error verdict
// and the response trailer in a single frame.
//
// Logging is opt-in: the transport is silent unless WithLogger supplies a
// logger, and then it records protocol violations, handler panics, and the
// residual calls of a shutdown that timed out.
//
// Discovery for NATS micro tooling is also opt-in: WithMicroDiscovery publishes
// every mounted service on $SRV.PING, $SRV.INFO, and $SRV.STATS with the
// io.nats.micro.v1 schema, under the service token with "." replaced by "-"
// ("/acme.ping.v1.PingService/Ping" becomes "acme-ping-v1-PingService"). It adds
// one $SRV.> subscription per Service, derives its request, error, and timing
// counters from the same Metrics stream lifecycle, and leaves the wire protocol
// unchanged. It is a server-side capability; a Transport ignores the option.
//
// Delivery is at-most-once: core NATS does not retransmit, so a gap in the
// per-direction sequence is reported as connect.CodeDataLoss, and a lost end
// frame leaves the caller unable to tell whether the handler ran. The transport
// never retries on its own and exposes no "safe to retry" signal; callers that
// need at-least-once delivery must use JetStream or their own idempotency keys.
// A unary call is one request and one response on the wire, so it has no
// keepalive frame to prove the server is still there: always pass a context
// with a deadline. Without one, a response lost after the request was published
// blocks Receive until the connection dies.
//
// The default receive limit is 4 MiB, but the effective limit is
// min(WithReadMaxBytes, the server's max_payload), and NATS defaults max_payload
// to 1 MiB. When a logger is configured with WithLogger, NewTransport and Mount
// log one warning if the configured limit cannot be reached; without a logger
// there is no log output.
package connectnats
