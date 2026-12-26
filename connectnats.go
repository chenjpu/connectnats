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
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync/atomic"
	"time"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectgzip"
	"connectrpc.com/connect/v2/connectproto"
	"github.com/nats-io/nats.go"
)

// Defaults. They mirror connect's HTTP transports wherever the concept is
// shared, and are documented per option below.
const (
	defaultQueueGroup         = "connectnats"
	defaultWindow             = 16
	defaultReadBuffer         = 1024
	defaultCompressMinBytes   = 1024
	defaultHeaderMaxBytes     = 64 << 10
	defaultReadMaxBytes       = 4 << 20
	defaultKeepaliveInterval  = 30 * time.Second
	defaultKeepaliveTimeout   = 90 * time.Second
	defaultMaxConcurrentCalls = 1024

	// controlSlack is extra subscription capacity reserved for control frames.
	// The data window bounds msg frames; cancel, ping, credit, and close-send
	// still have to fit even when the window is full.
	controlSlack = 8

	// maxBufferCount is the largest value WithWindow and WithReadBuffer accept.
	// Every per-stream queue holds window or readBuffer messages plus
	// controlSlack, and the sum must stay a positive int on every platform: with
	// a 32-bit int, maxFrameWindow + controlSlack wraps negative and
	// make(chan, negative) panics. maxFrameWindow is also the largest window a
	// peer may advertise, so it bounds the useful value as well.
	maxBufferCount = maxFrameWindow - controlSlack
)

// Option configures a client transport or a mounted service. Options that only
// apply to one side are ignored by the other.
type Option interface {
	apply(*options)
}

type optionFunc func(*options)

func (f optionFunc) apply(settings *options) {
	f(settings)
}

// options is the resolved configuration shared by both sides.
type options struct {
	subjectPrefix     string
	inboxPrefix       string
	queueGroup        string
	codecs            []connect.Codec
	compressors       []connect.Compressor
	sendCodec         string
	sendCodecSet      bool // set only by WithSendCodec; see validateEncoding
	sendCompression   string
	compressMinBytes  int
	readMaxBytes      int
	sendMaxBytes      int
	headerMaxBytes    int
	streamMaxBytes    int
	window            int
	readBuffer        int
	keepaliveInterval time.Duration
	keepaliveTimeout  time.Duration
	// maxCallDuration caps the deadline a mounted service gives a call, framed
	// or unary. Zero leaves the client's own deadline (or none) in place.
	maxCallDuration time.Duration
	// streamIdleTimeout ends a framed server call that accepts neither data
	// nor credit for this long. Zero disables the bound.
	streamIdleTimeout time.Duration
	maxConcurrent     int
	sendStallTimeout  time.Duration
	// unaryDeadlineRequired makes a unary client reject a call whose context
	// carries no deadline. Off by default so existing callers keep working.
	unaryDeadlineRequired bool
	logger                *slog.Logger
	metrics               Metrics
	micro                 *microConfig

	// codecList is derived once from codecs by newOptions. The unary request
	// path and every open frame both validate against the registered names, so
	// rebuilding the slice per request was pure garbage. Callers must treat it
	// as read-only.
	codecList []string
	// compressionList is derived once from compressors by newOptions. Every
	// publish advertises it and every open validates against it, so rebuilding
	// the slice per call was pure garbage. Callers must treat it as read-only.
	compressionList []string
	// acceptEncoding holds the pre-joined Connect-Accept-Encoding value, or nil
	// when compression is disabled. nats.go serializes a header synchronously
	// and only reads the values, so every publish can assign this one slice.
	acceptEncoding []string
	// sendCodecValue is the pre-built Connect-Codec value. The send codec is
	// fixed at construction, so rebuilding the slice per request was garbage.
	sendCodecValue []string
	// codecValues maps every registered codec name to its pre-built
	// Connect-Codec value. A stream answers the codec it negotiated from the
	// open frame, so the name is per stream but always one of these. Read-only.
	codecValues map[string][]string
	// codingValues maps every registered content-coding name (and the identity
	// coding) to its pre-built Connect-Content-Encoding value. The negotiated
	// response coding is per request but always one of these names, so the
	// lookup replaces a per-request slice allocation. Read-only.
	codingValues map[string][]string
	// callbackPanics counts panics recovered from user-supplied Metrics
	// callbacks. It is internal on purpose: the log record is the operator
	// interface, and 1.0 does not freeze a counter method.
	callbackPanics atomic.Int64
}

// newOptions applies opts on top of the defaults and validates the result.
func newOptions(opts []Option) (*options, error) {
	settings := &options{
		subjectPrefix:     defaultSubjectPrefix,
		inboxPrefix:       defaultInboxPrefix,
		queueGroup:        defaultQueueGroup,
		codecs:            []connect.Codec{connectproto.NewBinaryCodec(), connectproto.NewJSONCodec()},
		compressors:       []connect.Compressor{connectgzip.New()},
		sendCodec:         connect.CodecNameProto,
		sendCompression:   connect.CompressionNameIdentity,
		compressMinBytes:  defaultCompressMinBytes,
		readMaxBytes:      defaultReadMaxBytes,
		headerMaxBytes:    defaultHeaderMaxBytes,
		window:            defaultWindow,
		readBuffer:        defaultReadBuffer,
		keepaliveInterval: defaultKeepaliveInterval,
		keepaliveTimeout:  defaultKeepaliveTimeout,
		maxConcurrent:     defaultMaxConcurrentCalls,
	}
	for _, opt := range opts {
		if opt != nil {
			opt.apply(settings)
		}
	}
	if err := settings.validate(); err != nil {
		return nil, err
	}
	settings.codecList = settings.buildCodecNames()
	settings.compressionList = settings.buildCompressionNames()
	settings.sendCodecValue = []string{settings.sendCodec}
	settings.codecValues = buildNameValues(settings.codecList)
	settings.codingValues = buildCodingValues(settings.compressionList)
	if joined, ok := headerListValue(settings.compressionList); ok {
		settings.acceptEncoding = []string{joined}
	}
	return settings, nil
}

// buildCodingValues pre-builds one value slice per content-coding name,
// including identity. It is called once per options construction.
func buildCodingValues(names []string) map[string][]string {
	values := make(map[string][]string, len(names)+1)
	values[encodingIdentity] = []string{encodingIdentity}
	for _, name := range names {
		values[name] = []string{name}
	}
	return values
}

// buildNameValues pre-builds one single-valued header slice per name. It is
// called once per options construction.
func buildNameValues(names []string) map[string][]string {
	values := make(map[string][]string, len(names))
	for _, name := range names {
		values[name] = []string{name}
	}
	return values
}

// codecValue returns the shared Connect-Codec value for a registered codec.
func (o *options) codecValue(name string) []string {
	if values, ok := o.codecValues[name]; ok {
		return values
	}
	return []string{name}
}

// codingValue returns the shared header value for a content coding. Every
// coding reaching the wire comes from compressionList or is identity, so the
// fallback is only for a value injected by a test or a future option.
func (o *options) codingValue(coding string) []string {
	if values, ok := o.codingValues[coding]; ok {
		return values
	}
	return []string{coding}
}

// validate rejects option values and combinations that would otherwise surface
// as a runtime failure, after the option that caused it is no longer visible.
// The groups run in a fixed order and the first error wins, so a caller fixing
// one option at a time sees the next problem only once the previous one is gone.
func (o *options) validate() error {
	if err := o.validateSubjects(); err != nil {
		return err
	}
	if err := o.validateEncoding(); err != nil {
		return err
	}
	if err := o.validateBuffers(); err != nil {
		return err
	}
	return o.validateTimeouts()
}

// validateSubjects checks the three values that become NATS subjects or queue
// groups, so a malformed prefix fails here instead of at the first Subscribe.
func (o *options) validateSubjects() error {
	if err := validateSubjectPrefix(o.subjectPrefix); err != nil {
		return err
	}
	if err := validateInboxPrefix(o.inboxPrefix); err != nil {
		return fmt.Errorf("inbox prefix: %w", err)
	}
	if o.queueGroup != "" {
		if err := validateSubjectPrefix(o.queueGroup); err != nil {
			return fmt.Errorf("queue group: %w", err)
		}
	}
	return nil
}

// validateEncoding checks that the codec and compressor names resolve and that
// the compression threshold is not negative.
func (o *options) validateEncoding() error {
	if len(o.codecs) == 0 {
		return errors.New("connectnats: at least one codec is required")
	}
	// A nil element has no name, so it would panic the first time the codec or
	// compressor list is walked. WithCodecs(nil) is a caller mistake and must
	// surface here, before the option that caused it is out of reach.
	for i, codec := range o.codecs {
		if codec == nil {
			return fmt.Errorf("connectnats: codec %d is nil", i)
		}
		// Connect-Codec is a header token on every open/ready/request. A name
		// outside that grammar cannot round-trip: nats.go sanitizes CR/LF to
		// spaces, so the peer sees a different name than this side registered
		// (ADR-101).
		if name := codec.Name(); !validListElement(name) {
			return fmt.Errorf("connectnats: codec %d name %q is not a token", i, name)
		}
	}
	for i, compressor := range o.compressors {
		if compressor == nil {
			return fmt.Errorf("connectnats: compressor %d is nil", i)
		}
		// A compressor name is written as a Connect-Accept-Encoding list
		// element, so a name that is not a token would make every open frame
		// advertise a list the peer rejects. Refuse it at construction.
		name := compressor.Name()
		if !validListElement(name) {
			return fmt.Errorf("connectnats: compressor %d name %q is not a token", i, name)
		}
		// identity is the always-available "do not compress" coding with no
		// compressor. Registering one under that name makes the default request
		// coding compress data while still labelled identity, which the framed
		// path rejects as a protocol error (ADR-101).
		if name == encodingIdentity {
			return fmt.Errorf("connectnats: compressor %d name %q is reserved for no compression", i, name)
		}
	}
	// WithCodecs documents the first codec as the one used when the caller does
	// not choose. Without this fallback the default send codec stayed "proto",
	// so WithCodecs(JSON) - a configuration that follows the documentation -
	// failed with "send codec \"proto\" is not registered".
	if !o.sendCodecSet {
		o.sendCodec = o.codecs[0].Name()
	}
	if o.codec(o.sendCodec) == nil {
		return fmt.Errorf("connectnats: send codec %q is not registered", o.sendCodec)
	}
	// identity is always available: it means "do not compress" and has no
	// registered compressor.
	if o.sendCompression != connect.CompressionNameIdentity && o.compressor(o.sendCompression) == nil {
		return fmt.Errorf("connectnats: send compression %q is not registered", o.sendCompression)
	}
	if o.compressMinBytes < 0 {
		return errors.New("connectnats: minimum compressible size must not be negative")
	}
	return nil
}

// validateBuffers checks the receive window, its byte budgets, and the per-frame
// limits. Without a count window the byte budget is the only bound on pending
// messages, so an unlimited window must name one.
func (o *options) validateBuffers() error {
	if o.window < 0 {
		return errors.New("connectnats: window must not be negative")
	}
	if o.window > maxBufferCount {
		return fmt.Errorf("connectnats: window must not exceed %d", maxBufferCount)
	}
	if o.window == 0 && o.readBuffer < 1 {
		return errors.New("connectnats: read buffer must be positive when the window is unlimited")
	}
	if o.readBuffer > maxBufferCount {
		return fmt.Errorf("connectnats: read buffer must not exceed %d", maxBufferCount)
	}
	if o.readMaxBytes < 0 || o.sendMaxBytes < 0 || o.headerMaxBytes < 0 || o.streamMaxBytes < 0 {
		return errors.New("connectnats: size limits must not be negative")
	}
	if o.window == 0 && o.streamMaxBytes == 0 {
		return errors.New("connectnats: an unlimited window requires WithStreamMaxBytes")
	}
	return nil
}

// validateTimeouts checks the optional time bounds. The keepalive pair is
// all-or-nothing: a half-configured keepalive would either never ping or never
// reap a silent peer.
func (o *options) validateTimeouts() error {
	if o.keepaliveInterval != 0 || o.keepaliveTimeout != 0 {
		if o.keepaliveInterval <= 0 || o.keepaliveTimeout <= 0 {
			return errors.New("connectnats: keepalive interval and timeout must be positive, or both zero to disable")
		}
		if o.keepaliveTimeout/2 < o.keepaliveInterval {
			return errors.New("connectnats: keepalive timeout must be at least twice the interval")
		}
	}
	if o.maxConcurrent < 0 {
		return errors.New("connectnats: max concurrent calls must not be negative")
	}
	if o.sendStallTimeout < 0 {
		return errors.New("connectnats: send stall timeout must not be negative")
	}
	if o.maxCallDuration < 0 {
		return errors.New("connectnats: max call duration must not be negative")
	}
	if o.streamIdleTimeout < 0 {
		return errors.New("connectnats: stream idle timeout must not be negative")
	}
	return nil
}

// warnReadLimitAboveMaxPayload logs when the configured receive limit can never
// be reached. nats.go rejects a message larger than the server's max_payload
// before the peer publishes it, so the effective limit is
// min(WithReadMaxBytes, max_payload); an option above max_payload only misleads
// the operator. The library warns instead of failing because max_payload is a
// server-side setting the caller may be about to raise, and because a silent
// clamp would be a worse surprise than one log line.
func warnReadLimitAboveMaxPayload(conn *nats.Conn, opts *options) {
	if opts.logger == nil || opts.readMaxBytes <= 0 {
		return
	}
	maxPayload := conn.MaxPayload()
	if maxPayload <= 0 || int64(opts.readMaxBytes) <= maxPayload {
		return
	}
	opts.logWarn(
		"connectnats: WithReadMaxBytes exceeds the server max_payload, so max_payload is the effective receive limit",
		"readMaxBytes", opts.readMaxBytes,
		"maxPayload", maxPayload,
	)
}

// memoryBudgetWarnBytes is the per-process upper bound at which Mount logs a
// single warning. It is not a limit: the library never rejects a call because
// of this number, and the real footprint depends on how fast peers send and
// how fast handlers consume.
const memoryBudgetWarnBytes int64 = 1 << 30

// warnLargeMemoryBudget reports a configuration whose worst-case receive
// footprint is at least memoryBudgetWarnBytes. The default (1024 concurrent
// calls x window 16 x 1 MiB max_payload) is roughly 16 GiB, which is easy to
// read as "normal" and hard to notice until the process is under pressure.
//
// The estimate is deliberately an upper bound: bytes one stream may hold at
// the effective receive limit, times the number of calls that may exist at
// once. It ignores the fact that most streams never fill their window, and it
// is not an RSS prediction. Mount only warns; changing defaults in a preview
// release would alter documented behavior without evidence.
//
// An unlimited count window, an unlimited per-message limit, or unlimited
// concurrency used to skip the warning entirely, which left the riskiest
// configurations silent. Each now contributes the smallest bound it can name:
// the per-stream byte budget, the server's max_payload, and one warning that
// the total is unbounded, respectively.
func warnLargeMemoryBudget(conn *nats.Conn, opts *options) {
	if opts.logger == nil {
		return
	}
	effective := int64(opts.readMaxBytes)
	if effective <= 0 {
		// One message is still bounded by the server's max_payload, which is the
		// smallest honest estimate when the configured limit is unlimited.
		effective = conn.MaxPayload()
		if effective <= 0 {
			return
		}
	} else if maxPayload := conn.MaxPayload(); maxPayload > 0 && effective > maxPayload {
		effective = maxPayload
	}
	perStream := perStreamBudget(opts, effective)
	if opts.maxConcurrent <= 0 {
		opts.logWarn(
			msgMemoryBudgetUnbounded,
			"perStreamBytes", perStream,
			"effectiveReadMaxBytes", effective,
		)
		return
	}
	maxConcurrent := int64(opts.maxConcurrent)
	if perStream > math.MaxInt64/maxConcurrent {
		perStream = math.MaxInt64 / maxConcurrent
	}
	upper := perStream * maxConcurrent
	if upper < memoryBudgetWarnBytes {
		return
	}
	opts.logWarn(
		msgMemoryBudget,
		"maxConcurrentCalls", opts.maxConcurrent,
		"window", opts.window,
		"effectiveReadMaxBytes", effective,
		"upperBoundBytes", upper,
	)
}

// warnCallDurationUnbounded reports a Mount that enables neither server-side
// call bound. Keepalive detects a silent framed peer but caps neither a call's
// total duration nor a unary call, which has no keepalive; without a bound, a
// handler that never returns holds its concurrency slot until process exit.
// Mount only warns because the right duration depends on the service's
// legitimate call length, and forcing a default would break long calls.
func warnCallDurationUnbounded(opts *options) {
	if opts.logger == nil || opts.maxCallDuration > 0 || opts.streamIdleTimeout > 0 {
		return
	}
	opts.logWarn(
		msgCallDurationUnbounded,
		"maxCallDuration", opts.maxCallDuration,
		"streamIdleTimeout", opts.streamIdleTimeout,
	)
}

// perStreamBudget is the largest number of bytes one call can hold at once:
// the count window at the effective per-message limit, capped by the per-stream
// byte budget. With no count window the byte budget is the only bound, and
// validateBuffers requires one.
func perStreamBudget(opts *options, effective int64) int64 {
	var perStream int64
	if window := int64(opts.window); window > 0 {
		// Divide before multiplying so an extreme option value cannot overflow
		// into a negative total that silently skips the warning.
		if window > math.MaxInt64/effective {
			perStream = math.MaxInt64
		} else {
			perStream = window * effective
		}
	}
	if budget := int64(opts.streamMaxBytes); budget > 0 && (perStream <= 0 || budget < perStream) {
		perStream = budget
	}
	if perStream <= 0 {
		perStream = effective
	}
	return perStream
}

// codec returns the registered codec with the given name, or nil.
func (o *options) codec(name string) connect.Codec {
	for _, candidate := range o.codecs {
		if candidate.Name() == name {
			return candidate
		}
	}
	return nil
}

// codecNames returns the registered codec names in registration order. The
// result is precomputed by newOptions and shared, so callers must treat it as
// read-only.
func (o *options) codecNames() []string {
	return o.codecList
}

// buildCodecNames is the one-time construction behind codecNames.
func (o *options) buildCodecNames() []string {
	names := make([]string, 0, len(o.codecs))
	for _, codec := range o.codecs {
		names = append(names, codec.Name())
	}
	return names
}

// compressor returns the registered compressor with the given name, or nil.
// The identity coding has no compressor and is therefore never returned.
func (o *options) compressor(name string) connect.Compressor {
	for _, candidate := range o.compressors {
		if candidate.Name() == name {
			return candidate
		}
	}
	return nil
}

// compressionNames returns the registered compression names. identity is
// implicit and never listed. The result is precomputed by newOptions and
// shared, so callers must treat it as read-only.
func (o *options) compressionNames() []string {
	return o.compressionList
}

// buildCompressionNames is the one-time construction behind compressionNames.
func (o *options) buildCompressionNames() []string {
	names := make([]string, 0, len(o.compressors))
	for _, compressor := range o.compressors {
		names = append(names, compressor.Name())
	}
	return names
}

// openPolicy returns the wire-level validation policy for this configuration.
func (o *options) openPolicy() openPolicy {
	return openPolicy{
		subjectPrefix: o.subjectPrefix,
		inboxPrefix:   o.inboxPrefix,
		codecs:        o.codecNames(),
		encodings:     o.compressionNames(),
	}
}

// WithSubjectPrefix sets the root of the open-subject space. Default
// "connect.rpc".
func WithSubjectPrefix(prefix string) Option {
	return optionFunc(func(settings *options) { settings.subjectPrefix = prefix })
}

// WithInboxPrefix sets the root of the per-RPC inbox space. The client and the
// server must use the same value: the server validates a request's Reply against
// it, and the client expects the server's request inbox under it. Default
// "_INBOX".
func WithInboxPrefix(prefix string) Option {
	return optionFunc(func(settings *options) { settings.inboxPrefix = prefix })
}

// WithQueueGroup sets the NATS queue group used by mounted services. Instances
// in the same group share the call load; instances in different groups each
// receive a copy of every open frame. Default "connectnats".
func WithQueueGroup(group string) Option {
	return optionFunc(func(settings *options) { settings.queueGroup = group })
}

// WithCodecs replaces the supported codecs. The first is preferred when a
// client does not express a choice, and it is also the send codec unless
// WithSendCodec names another. Defaults to protobuf binary and JSON. Every
// codec name must be a non-empty HTTP token, because it travels in the
// Connect-Codec header.
func WithCodecs(codecs ...connect.Codec) Option {
	return optionFunc(func(settings *options) {
		settings.codecs = append([]connect.Codec(nil), codecs...)
	})
}

// WithCompressors replaces the supported compression algorithms. Compression
// is disabled when called with no arguments. Default gzip. Compressor names
// must be non-empty HTTP tokens; "identity" is reserved for "do not compress"
// and cannot name a compressor.
func WithCompressors(compressors ...connect.Compressor) Option {
	return optionFunc(func(settings *options) {
		settings.compressors = append([]connect.Compressor(nil), compressors...)
	})
}

// WithSendCodec sets the codec used by a client for its first request. The
// server's codec comes from the wire, so it ignores this option. Defaults to
// the first codec in WithCodecs, i.e. protobuf binary unless that list changed.
func WithSendCodec(name string) Option {
	return optionFunc(func(settings *options) {
		settings.sendCodec = name
		settings.sendCodecSet = true
	})
}

// WithSendCompression sets the compression a client applies to its request
// payloads. Default "identity"; the response coding follows the request.
func WithSendCompression(name string) Option {
	return optionFunc(func(settings *options) { settings.sendCompression = name })
}

// WithCompressMinBytes sets the smallest payload worth compressing. Payloads
// below it are sent uncompressed even when an encoding is negotiated, which
// mirrors connect's compressMinBytes. Default 1024.
func WithCompressMinBytes(size int) Option {
	return optionFunc(func(settings *options) { settings.compressMinBytes = size })
}

// WithReadMaxBytes limits the decompressed size of a received message. Zero
// means no limit. Default 4 MiB, matching connect's HTTP transports.
//
// The effective receive limit is min(this, conn.MaxPayload()): nats.go rejects
// a message larger than the server's max_payload before the peer publishes it,
// so a larger value here cannot be reached. NewTransport and Mount log one
// warning when that happens and a logger is configured; they do not fail,
// because the server setting may be about to change.
func WithReadMaxBytes(size int) Option {
	return optionFunc(func(settings *options) { settings.readMaxBytes = size })
}

// WithSendMaxBytes limits the uncompressed size of a sent message. Zero means
// no limit.
func WithSendMaxBytes(size int) Option {
	return optionFunc(func(settings *options) { settings.sendMaxBytes = size })
}

// WithHeaderMaxBytes bounds the total size of one received frame's headers: the
// sum of its keys and values, across every value. On the client it also bounds
// the sum of all Connect-Res-* entries copied into CallInfo.ResponseHeader over
// the life of a call: a headers frame carries no stream bytes and costs no
// credit, so without a running total that map would only be limited by the
// call's duration. A frame or a running total over the limit fails the call
// with CodeResourceExhausted: on the server when it arrives in the open frame,
// on the client when it arrives in any response frame. Zero means no limit;
// default 64 KiB, which bounds request and response metadata without being
// reached by normal RPCs.
//
// Trailers are not affected: they travel in the end frame's payload, not in
// headers.
func WithHeaderMaxBytes(size int) Option {
	return optionFunc(func(settings *options) { settings.headerMaxBytes = size })
}

// WithStreamMaxBytes bounds the payload bytes one stream may buffer before the
// application consumes them: responses waiting in a client's Receive queue and
// requests waiting in a server's Receive queue. Bytes are counted as they
// arrived on the wire, so a compressed message counts compressed and headers
// are not counted. A stream that would exceed the limit fails with
// CodeResourceExhausted and stops reading; other streams are unaffected.
//
// The check is off by default. With the default WithWindow(16) and the default
// 4 MiB WithReadMaxBytes, the message-count window already caps a stream at
// about 64 MiB; a smaller byte budget would fail streams that connect's HTTP
// transports serve, because HTTP applies backpressure instead of failing. Set
// this option for a tighter bound, or when the count window is disabled.
//
// With WithWindow(0) it is required: without a count window the byte budget is
// the only bound on pending messages.
func WithStreamMaxBytes(size int) Option {
	return optionFunc(func(settings *options) { settings.streamMaxBytes = size })
}

// WithWindow sets how many un-consumed messages this side is willing to buffer
// for one stream. Zero disables the count window and is intended for benchmark
// experiments; it requires WithStreamMaxBytes. Default 16. A value above the
// implementation limit (2^31 - 1 minus the control-frame slack) is rejected at
// construction, because queue capacities derived from it would overflow int on
// 32-bit platforms.
func WithWindow(size int) Option {
	return optionFunc(func(settings *options) { settings.window = size })
}

// WithReadBuffer sets the capacity of the shared pool subscription's queue
// (never below 256) and, when the window is unlimited (WithWindow(0)), the
// per-stream data capacity. With a finite window the per-stream queue follows
// the window instead. Default 1024. A value above the implementation limit is
// rejected at construction for the same reason as WithWindow.
func WithReadBuffer(size int) Option {
	return optionFunc(func(settings *options) { settings.readBuffer = size })
}

// WithKeepalive sets how often an idle stream sends a ping and how long it
// waits before declaring the peer dead. Default 30s/90s.
//
// The timeout must be at least twice the interval, so one delayed ping cannot
// mark a healthy peer dead; the default has a 3x margin. WithKeepalive(0, 0)
// disables keepalive; a peer that dies silently is then detected only by the
// call's context or by the NATS connection closing. The keepalive state is
// shared per Transport and per Service: one heap and at most one goroutine
// cover every stream.
func WithKeepalive(interval, timeout time.Duration) Option {
	return optionFunc(func(settings *options) {
		settings.keepaliveInterval = interval
		settings.keepaliveTimeout = timeout
	})
}

// WithMaxCallDuration caps how long a mounted service keeps a call alive.
// The handler context expires at min(the deadline the client asked for, d), and
// the server reports CodeDeadlineExceeded through the usual end frame. Both
// framed and single-message calls honour the cap, so a unary client that omits
// its timeout cannot hold a concurrency slot forever.
//
// Off by default (zero), because a transport cannot know how long a legitimate
// call lives; turn it on when a hung handler must not hold a concurrency slot
// forever. The client side ignores this option.
func WithMaxCallDuration(duration time.Duration) Option {
	return optionFunc(func(settings *options) { settings.maxCallDuration = duration })
}

// effectiveCallTimeout returns how long a service should let a call run: the
// client's requested deadline capped by WithMaxCallDuration. A non-positive
// result means no service-side deadline. Both the framed and the single-message
// path use it, so a client that omits its header cannot outlive the cap.
func effectiveCallTimeout(client, limit time.Duration) time.Duration {
	if limit > 0 && (client <= 0 || limit < client) {
		return limit
	}
	return client
}

// WithStreamIdleTimeout ends a framed server call when it makes no progress for
// d. Progress means a data frame or credit in either direction: client requests,
// client credit for consumed responses, and server responses all count; pings do
// not. Credit only counts when it advances the window, so a peer restating the
// same cumulative Connect-Consumed cannot keep the call alive forever. On expiry
// the server publishes CodeDeadlineExceeded with "stream made no progress", so a
// peer that only keeps its connection alive cannot hold a concurrency slot
// indefinitely.
//
// Off by default (zero). Pick a value comfortably above the normal gap between
// frames of the busiest stream type, and note that it applies only on the
// server: the client side ignores this option, and unary calls are unaffected.
// With an unlimited window (WithWindow(0)) there is no credit to observe, so a
// client that neither consumes nor sends anything is invisible to this bound.
// Neither bound verifies that a peer which keeps raising Connect-Consumed is
// actually consuming: pair it with WithMaxCallDuration when the caller is
// untrusted.
func WithStreamIdleTimeout(idle time.Duration) Option {
	return optionFunc(func(settings *options) { settings.streamIdleTimeout = idle })
}

// WithMaxConcurrentCalls bounds how many RPCs one mounted service handles at
// once and how many streams one Transport keeps open. Excess calls fail
// immediately with CodeResourceExhausted rather than queueing. Default 1024;
// zero disables the limit.
func WithMaxConcurrentCalls(limit int) Option {
	return optionFunc(func(settings *options) { settings.maxConcurrent = limit })
}

// WithUnaryDeadlineRequired makes a unary client reject a call whose context has
// no deadline, with CodeInvalidArgument. Off by default.
//
// A single-message unary call has no round trip that could reveal a lost
// response: without a deadline Receive waits forever, and the server handler
// keeps a concurrency slot. The transport does not add a watchdog of its own,
// because that would impose a hidden timeout on callers that already set one.
// Turn this on when every call site is expected to set a deadline; frame-based
// streaming calls are unaffected and rely on keepalive instead.
func WithUnaryDeadlineRequired() Option {
	return optionFunc(func(settings *options) { settings.unaryDeadlineRequired = true })
}

// WithLogger sets the logger used for protocol violations, handler panics, and
// a shutdown that could not drain its calls. A nil logger, the default, disables
// logging: the transport is silent on the happy path and does not log expected
// outcomes such as cancellation, an expired deadline, or a peer that closed its
// connection.
//
// Protocol records carry stream (Connect-Stream), procedure, subject (the open
// subject), code, and error. Panic records carry the panic value and stack
// instead of code. A shutdown record carries the residual stream, unary-call,
// and cancel-route counts. The logger must be safe for concurrent use, as the
// standard library's loggers are.
func WithLogger(logger *slog.Logger) Option {
	return optionFunc(func(settings *options) { settings.logger = logger })
}

// WithMetrics installs stream lifecycle callbacks. The zero Metrics value, the
// default, disables them. The callbacks report started and ended streams, the
// terminal code of each, and every Send that had to wait for the peer's
// receive window.
func WithMetrics(metrics Metrics) Option {
	return optionFunc(func(settings *options) { settings.metrics = metrics })
}

// WithSendStallTimeout bounds how long a Send may wait for the peer's receive
// window to open. When the window stays full for the whole timeout, Send
// returns CodeResourceExhausted instead of blocking until the peer consumes a
// message or the call context ends. Zero, the default, waits indefinitely.
//
// The limit applies to both client and server Send. It is a per-stream error,
// not a protocol failure: the stream stays open, and the caller decides whether
// to abandon it with Close or the call's context.
func WithSendStallTimeout(timeout time.Duration) Option {
	return optionFunc(func(settings *options) { settings.sendStallTimeout = timeout })
}
