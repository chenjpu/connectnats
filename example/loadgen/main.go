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

// Command loadgen drives the example PingService from N workers and reports
// throughput, latency, and errors per method.
//
// A worker is one concurrent caller; a connection carries its own Transport
// and is shared by a round-robin slice of the workers. With -conns unset the
// count equals the worker count, which is the shape the concurrency figures in
// the release checklist were produced with: 10, 50, and 100 clients, four
// methods rotated evenly. Setting -conns lower than the worker count measures
// the shared-Transport shape the deployment guidance recommends. The
// measurement time is split equally across the levels; warm-up is extra.
//
// The service must be running where the client can reach it; the load
// generator does not start or deploy anything. Point -url at the NATS
// endpoints and pass -user/-pass, -creds, or -token for the account. No
// endpoint or credential is compiled in; supply them per run:
//
//	go run ./loadgen -url nats://host:4222 -user <account> -pass <password> -duration 5m
//
// Every reported percentile is computed from a 1-in-16 sample of that
// method's calls (counter parity per method, not per worker). Throughput and
// error counts are exact.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	_ "net/http/pprof" //nolint:gosec // G108: the pprof endpoints are opt-in through -pprof and are never registered otherwise.
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"text/tabwriter"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
	v1 "github.com/chenjpu/connectnats/example/ping/v1"
	"github.com/chenjpu/connectnats/example/ping/v1/pingv1connect"
	"github.com/nats-io/nats.go"
)

// The four RPC shapes of the example service, rotated by worker and iteration
// so every worker sends every method.
const (
	methodPing = iota
	methodSum
	methodCountUp
	methodCumSum
	methodCount
)

var methodNames = [methodCount]string{"Ping", "Sum", "CountUp", "CumSum"}

// sampleEvery keeps one latency sample out of this many calls per method. The
// counter is per method, so the sampling cannot line up with the four-method
// rotation and lock onto one shape.
const sampleEvery = 16

type methodStats struct {
	calls   atomic.Int64
	errors  atomic.Int64
	max     atomic.Int64 // nanoseconds
	mu      sync.Mutex
	samples []time.Duration
	first   error
}

// record accounts one call. Throughput and errors are exact; latency samples
// are taken once per sampleEvery calls of this method.
func (s *methodStats) record(d time.Duration, err error) {
	n := s.calls.Add(1)
	if err != nil {
		s.errors.Add(1)
	}
	if ns := int64(d); ns > 0 {
		// Compare-and-swap, not Load-then-Store: with many workers a slower
		// caller can otherwise read an old ceiling and store a smaller maximum
		// over a larger one. Most calls are not a new maximum, so the first
		// load ends the loop.
		for {
			old := s.max.Load()
			if ns <= old || s.max.CompareAndSwap(old, ns) {
				break
			}
		}
	}
	// Only two things below need the lock: the first error and the sampled
	// durations. Taking it on every call would serialize the workers of one
	// method and make the measurement part of what it measures.
	if err == nil && n%sampleEvery != 0 {
		return
	}
	s.mu.Lock()
	if err != nil && s.first == nil {
		s.first = err
	}
	if n%sampleEvery == 0 {
		s.samples = append(s.samples, d)
	}
	s.mu.Unlock()
}

func (s *methodStats) reset() {
	s.calls.Store(0)
	s.errors.Store(0)
	s.max.Store(0)
	s.mu.Lock()
	s.samples = s.samples[:0]
	s.first = nil
	s.mu.Unlock()
}

// snapshot returns the latency samples sorted, so all percentiles of one level
// share a single sort.
func (s *methodStats) snapshot() []time.Duration {
	s.mu.Lock()
	out := append([]time.Duration(nil), s.samples...)
	s.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func (s *methodStats) firstError() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.first
}

type levelStats struct {
	byMethod    [methodCount]methodStats
	totalErrors atomic.Int64
}

func (l *levelStats) record(method int, d time.Duration, err error) {
	l.byMethod[method].record(d, err)
	if err != nil {
		l.totalErrors.Add(1)
	}
}

func (l *levelStats) reset() {
	for i := range l.byMethod {
		l.byMethod[i].reset()
	}
	l.totalErrors.Store(0)
}

// endpoint is one NATS connection and the Transport and client that ride on
// it. Several workers can share one endpoint.
type endpoint struct {
	conn      *nats.Conn
	transport *connectnats.Transport
	client    pingv1connect.PingServiceClient
}

func (e *endpoint) close() {
	_ = e.transport.Close()
	e.conn.Close()
}

type worker struct {
	index   int
	ep      *endpoint
	timeout time.Duration
}

// loop sends calls until the deadline, the level is cancelled, or the error
// budget is spent.
func (w *worker) loop(ctx context.Context, until time.Time, level *levelStats, maxErrors int64, cancel context.CancelFunc) {
	for i := 0; ; i++ {
		if ctx.Err() != nil || !time.Now().Before(until) {
			return
		}
		if level.totalErrors.Load() > maxErrors {
			cancel()
			return
		}
		method := (w.index + i) % methodCount
		start := time.Now()
		err := w.call(ctx, method)
		level.record(method, time.Since(start), err)
	}
}

func (w *worker) call(parent context.Context, method int) error {
	ctx, cancel := context.WithTimeout(parent, w.timeout)
	defer cancel()

	switch method {
	case methodPing:
		_, err := w.ep.client.Ping(ctx, &v1.PingRequest{Number: 42, Text: "hello"})
		return err

	case methodSum:
		stream, err := w.ep.client.Sum(ctx)
		if err != nil {
			return err
		}
		for i := int64(1); i <= 3; i++ {
			if err := stream.Send(&v1.SumRequest{Number: i}); err != nil {
				return err
			}
		}
		if _, err := stream.CloseAndReceive(); err != nil {
			return err
		}
		return nil

	case methodCountUp:
		stream, err := w.ep.client.CountUp(ctx, &v1.CountUpRequest{Number: 3})
		if err != nil {
			return err
		}
		for {
			_, err := stream.Receive()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				_ = stream.Close()
				return err
			}
		}
		return stream.Close()

	case methodCumSum:
		stream, err := w.ep.client.CumSum(ctx)
		if err != nil {
			return err
		}
		for i := int64(1); i <= 3; i++ {
			if err := stream.Send(&v1.CumSumRequest{Number: i}); err != nil {
				_ = stream.Close()
				return err
			}
			if _, err := stream.Receive(); err != nil {
				_ = stream.Close()
				return err
			}
		}
		if err := stream.CloseSend(); err != nil {
			_ = stream.Close()
			return err
		}
		// The contract after CloseSend is io.EOF; a message is a protocol
		// violation, counted as an error rather than accepted as a result.
		if _, err := stream.Receive(); err != nil {
			if !errors.Is(err, io.EOF) {
				_ = stream.Close()
				return err
			}
		} else {
			_ = stream.Close()
			return errors.New("cum-sum: got a message after close-send")
		}
		return stream.Close()
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	urlDefault := firstNonEmpty(os.Getenv("CONNECTNATS_LOAD_URL"), os.Getenv("NATS_URL"), nats.DefaultURL)
	userDefault := firstNonEmpty(os.Getenv("CONNECTNATS_LOAD_USER"), os.Getenv("NATS_USER"))
	passDefault := firstNonEmpty(os.Getenv("CONNECTNATS_LOAD_PASS"), os.Getenv("NATS_PASS"))
	credsDefault := firstNonEmpty(os.Getenv("CONNECTNATS_LOAD_CREDS"), os.Getenv("NATS_CREDS"))
	tokenDefault := firstNonEmpty(os.Getenv("CONNECTNATS_LOAD_TOKEN"), os.Getenv("NATS_TOKEN"))

	var (
		urls        = flag.String("url", urlDefault, "comma-separated NATS URLs")
		user        = flag.String("user", userDefault, "NATS user")
		pass        = flag.String("pass", passDefault, "NATS password")
		creds       = flag.String("creds", credsDefault, "NATS .creds file (takes precedence over -user/-pass)")
		token       = flag.String("token", tokenDefault, "NATS token, used when no user or creds is set")
		duration    = flag.Duration("duration", 5*time.Minute, "total measurement time, split equally across levels")
		concurrency = flag.String("concurrency", "10,50,100", "comma-separated worker counts")
		conns       = flag.Int("conns", 0, "NATS connections shared by the workers; 0 means one per worker")
		warmup      = flag.Duration("warmup", 5*time.Second, "warm-up before each level's measurement")
		callTimeout = flag.Duration("timeout", 10*time.Second, "per-call deadline")
		maxErrors   = flag.Int64("max-errors", 1000, "abort a level after this many errors")
		maxErrorPct = flag.Float64("max-error-percent", 0.1, "exit non-zero above this total error rate: call errors plus async NATS errors, over calls")
		pprofAddr   = flag.String("pprof", "", "if set, serve net/http/pprof on this address (for example 127.0.0.1:6061)")
	)
	flag.Parse()

	if *pprofAddr != "" {
		var listenConfig net.ListenConfig
		listener, err := listenConfig.Listen(context.Background(), "tcp", *pprofAddr)
		if err != nil {
			return fmt.Errorf("pprof listen on %s: %w", *pprofAddr, err)
		}
		log.Printf("pprof listening on %s", listener.Addr())
		// ReadHeaderTimeout bounds a client that connects and never sends a
		// request. The pprof handlers register themselves on the default mux.
		server := &http.Server{
			Handler:           http.DefaultServeMux,
			ReadHeaderTimeout: 10 * time.Second,
		}
		go func() {
			if err := server.Serve(listener); err != nil {
				log.Printf("pprof server stopped: %v", err)
			}
		}()
	}

	levels, err := parseLevels(*concurrency)
	if err != nil {
		return err
	}
	if *duration <= 0 {
		return errors.New("-duration must be positive")
	}
	if *conns < 0 {
		return errors.New("-conns must not be negative")
	}
	if *maxErrors < 0 {
		return errors.New("-max-errors must not be negative")
	}
	if *callTimeout <= 0 {
		return errors.New("-timeout must be positive")
	}
	if *maxErrorPct < 0 {
		return errors.New("-max-error-percent must not be negative")
	}
	perLevel := *duration / time.Duration(len(levels))
	if perLevel <= 0 {
		return fmt.Errorf("-duration %s is too short for %d levels", *duration, len(levels))
	}

	auth := "none"
	switch {
	case *creds != "":
		auth = "creds=" + *creds
	case *user != "":
		auth = "user=" + *user
	case *token != "":
		auth = "token"
	}
	fmt.Printf("connectnats loadgen: %d urls (%s), auth=%s, service=%s\n",
		len(strings.Split(*urls, ",")), redact(*urls), auth, pingv1connect.PingServiceName)
	fmt.Printf("levels=%v measurement=%s each (+%s warm-up), timeout=%s, sample=1/%d\n",
		levels, perLevel, *warmup, *callTimeout, sampleEvery)

	var (
		totalCalls  int64
		totalErrors int64
		asyncErrors atomic.Int64
		asyncMu     sync.Mutex
		firstAsync  string
	)
	onAsyncError := func(err error) {
		asyncErrors.Add(1)
		asyncMu.Lock()
		if firstAsync == "" {
			firstAsync = err.Error()
		}
		asyncMu.Unlock()
	}
	// Async errors are excluded from the measurement the same way call errors
	// are: warm-up is not the measured phase. They still count toward the final
	// rate, so a run that only trips async faults can no longer exit zero.
	resetAsync := func() {
		asyncErrors.Store(0)
		asyncMu.Lock()
		firstAsync = ""
		asyncMu.Unlock()
	}

	baseCtx := context.Background()
	for i, workers := range levels {
		connections := *conns
		if connections == 0 || connections > workers {
			connections = workers
		}
		fmt.Printf("\nlevel %d/%d: opening %d connection(s) for %d workers\n", i+1, len(levels), connections, workers)
		pool, endpoints, err := openWorkers(*urls, *user, *pass, *creds, *token, *callTimeout, workers, connections, onAsyncError)
		if err != nil {
			return fmt.Errorf("level %d: %w", i+1, err)
		}

		var level levelStats
		ctx, cancel := context.WithCancel(baseCtx)
		if *warmup > 0 {
			runPhase(ctx, pool, time.Now().Add(*warmup), &level, *maxErrors, cancel)
			// An aborted warm-up means the target is not answering; do not
			// reset the counters and report a clean (empty) measurement.
			if ctx.Err() != nil {
				cancel()
				closeEndpoints(endpoints)
				return fmt.Errorf("level %d: warm-up aborted after %d errors: %w",
					i+1, level.totalErrors.Load(), firstErrorOf(&level))
			}
			level.reset()
			resetAsync()
		}
		start := time.Now()
		elapsed := runPhase(ctx, pool, start.Add(perLevel), &level, *maxErrors, cancel)
		cancel()

		printLevel(workers, connections, elapsed, &level)
		totalCalls += totalCallsOf(&level)
		totalErrors += level.totalErrors.Load()
		closeEndpoints(endpoints)
		if calls := totalCallsOf(&level); calls == 0 {
			return fmt.Errorf("level %d: no calls completed in %s", i+1, elapsed.Round(time.Millisecond))
		}
		if level.totalErrors.Load() > *maxErrors {
			return fmt.Errorf("level %d aborted after %d errors (limit %d); first: %w",
				i+1, level.totalErrors.Load(), *maxErrors, firstErrorOf(&level))
		}
	}

	failures := totalErrors + asyncErrors.Load()
	rate := 0.0
	if totalCalls > 0 {
		rate = 100 * float64(failures) / float64(totalCalls)
	}
	fmt.Printf("\ntotal: calls=%d errors=%d async_errors=%d (%.4f%%)\n",
		totalCalls, totalErrors, asyncErrors.Load(), rate)
	asyncMu.Lock()
	asyncMsg := firstAsync
	asyncMu.Unlock()
	if asyncMsg != "" {
		fmt.Printf("first async error: %s\n", asyncMsg)
	}
	if rate > *maxErrorPct {
		return fmt.Errorf("error rate %.4f%% (%d call errors + %d async errors over %d calls) exceeds -max-error-percent %.4f%%",
			rate, totalErrors, asyncErrors.Load(), totalCalls, *maxErrorPct)
	}
	fmt.Printf("error rate within -max-error-percent %.4f%%\n", *maxErrorPct)
	return nil
}

func openWorkers(urls, user, pass, creds, token string, timeout time.Duration, workers, connections int, onAsyncError func(error)) ([]*worker, []*endpoint, error) {
	endpoints := make([]*endpoint, 0, connections)
	for i := 0; i < connections; i++ {
		conn, err := dial(urls, user, pass, creds, token, onAsyncError)
		if err != nil {
			closeEndpoints(endpoints)
			return nil, nil, fmt.Errorf("connection %d: %w", i+1, err)
		}
		transport, err := connectnats.NewTransport(conn)
		if err != nil {
			conn.Close()
			closeEndpoints(endpoints)
			return nil, nil, fmt.Errorf("connection %d: new transport: %w", i+1, err)
		}
		endpoints = append(endpoints, &endpoint{
			conn:      conn,
			transport: transport,
			client:    pingv1connect.NewPingServiceClient(connect.NewClient(transport)),
		})
	}
	pool := make([]*worker, 0, workers)
	for i := 0; i < workers; i++ {
		pool = append(pool, &worker{
			index:   i,
			ep:      endpoints[i%connections],
			timeout: timeout,
		})
	}
	return pool, endpoints, nil
}

func closeEndpoints(endpoints []*endpoint) {
	for _, e := range endpoints {
		e.close()
	}
}

func dial(urls, user, pass, creds, token string, onAsyncError func(error)) (*nats.Conn, error) {
	opts := []nats.Option{
		nats.Name("connectnats-loadgen"),
		nats.Timeout(5 * time.Second),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			onAsyncError(err)
		}),
	}
	switch {
	case creds != "":
		opts = append(opts, nats.UserCredentials(creds))
	case user != "":
		opts = append(opts, nats.UserInfo(user, pass))
	case token != "":
		opts = append(opts, nats.Token(token))
	}
	return nats.Connect(urls, opts...)
}

func runPhase(ctx context.Context, pool []*worker, until time.Time, level *levelStats, maxErrors int64, cancel context.CancelFunc) time.Duration {
	var group sync.WaitGroup
	start := time.Now()
	for _, w := range pool {
		group.Add(1)
		go func(w *worker) {
			defer group.Done()
			w.loop(ctx, until, level, maxErrors, cancel)
		}(w)
	}
	group.Wait()
	return time.Since(start)
}

func printLevel(workers, connections int, elapsed time.Duration, level *levelStats) {
	fmt.Printf("concurrency=%d conns=%d measured=%s\n", workers, connections, elapsed.Round(time.Millisecond))
	out := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(out, "method\tcalls\trps\tp50\tp99\tp99.9\tmax\terrors")
	for m := 0; m < methodCount; m++ {
		s := &level.byMethod[m]
		calls := s.calls.Load()
		sorted := s.snapshot()
		fmt.Fprintf(out, "%s\t%d\t%.0f\t%s\t%s\t%s\t%s\t%d\n",
			methodNames[m], calls,
			float64(calls)/elapsed.Seconds(),
			quantile(sorted, 0.50), quantile(sorted, 0.99), quantile(sorted, 0.999),
			time.Duration(s.max.Load()), s.errors.Load())
	}
	fmt.Fprintln(out, "---\t---\t---\t---\t---\t---\t---\t---")
	fmt.Fprintf(out, "total\t%d\t%.0f\t\t\t\t\t%d\n",
		totalCallsOf(level), float64(totalCallsOf(level))/elapsed.Seconds(), level.totalErrors.Load())
	_ = out.Flush()
	for m := 0; m < methodCount; m++ {
		if err := level.byMethod[m].firstError(); err != nil {
			fmt.Printf("first %s error: %v\n", methodNames[m], err)
		}
	}
}

func totalCallsOf(level *levelStats) int64 {
	var total int64
	for i := range level.byMethod {
		total += level.byMethod[i].calls.Load()
	}
	return total
}

func firstErrorOf(level *levelStats) error {
	for i := range level.byMethod {
		if err := level.byMethod[i].firstError(); err != nil {
			return fmt.Errorf("%s: %w", methodNames[i], err)
		}
	}
	return nil
}

func quantile(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	index := int(math.Ceil(q*float64(len(sorted)))) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}

func parseLevels(value string) ([]int, error) {
	fields := strings.Split(value, ",")
	levels := make([]int, 0, len(fields))
	for _, field := range fields {
		field = strings.TrimSpace(field)
		if field == "" {
			continue
		}
		n, err := strconv.Atoi(field)
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("invalid concurrency %q", field)
		}
		levels = append(levels, n)
	}
	if len(levels) == 0 {
		return nil, errors.New("-concurrency is empty")
	}
	return levels, nil
}

// redact keeps the host list but drops any userinfo, so evidence can be pasted
// without leaking the account password. A bare user:pass@host has no scheme to
// keep, so only the host survives there too.
func redact(urls string) string {
	parts := strings.Split(urls, ",")
	for i, part := range parts {
		at := strings.LastIndex(part, "@")
		if at < 0 {
			continue
		}
		if schemeEnd := strings.Index(part, "://"); schemeEnd >= 0 && schemeEnd < at {
			parts[i] = part[:schemeEnd+3] + part[at+1:]
			continue
		}
		parts[i] = part[at+1:]
	}
	return strings.Join(parts, ",")
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}
