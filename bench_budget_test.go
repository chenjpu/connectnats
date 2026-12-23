package connectnats

import (
	"runtime"
	"testing"
)

// benchBudget is the allocation ceiling for one hot path. Values are what this
// harness reports on the current tree (linux/amd64): a change that adds an
// allocation to a per-call path fails here instead of shipping as a quiet
// regression.
//
// Bytes get a small margin because the per-op figure moves by a few bytes
// between runs; allocations do not, so they are exact and +1 is a failure.
type benchBudget struct {
	name   string
	fn     func(*testing.B)
	allocs int64
	bytes  int64
}

// TestBenchmarkBudgets fails when a hot path allocates more than recorded.
//
// Time is reported, not asserted. A ceiling loose enough for a shared runner
// cannot see a regression worth acting on, and a tight one only flakes; the
// allocation count is the part of the profile that is deterministic across
// machines, which is why it is the part that gates.
//
// The test skips under -race: the race runtime allocates into the same
// counters, so the same numbers do not apply. CI runs it before the -race
// suite.
func TestBenchmarkBudgets(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation counts include the race runtime; run without -race")
	}
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" {
		// The recorded values are this harness on linux/amd64. Other
		// platforms allocate differently, so the ceiling would fail on a
		// correct tree; CI still gates the recorded platform.
		t.Skipf("budgets were recorded on linux/amd64; this is %s/%s", runtime.GOOS, runtime.GOARCH)
	}
	budgets := []benchBudget{
		// Parsing one frame is the only pure-CPU hot path in the tree.
		{name: "BenchmarkParseFrame", fn: BenchmarkParseFrame, allocs: 1, bytes: 48},
		// A full unary call: two NATS messages, both ends in this process.
		{name: "BenchmarkUnary", fn: BenchmarkUnary, allocs: 50, bytes: 4920},
		// The same call with a caller-side deadline context and its watcher.
		{name: "BenchmarkUnaryDeadline", fn: BenchmarkUnaryDeadline, allocs: 65, bytes: 5976},
		// One bidi round trip on an already-open stream.
		{name: "BenchmarkBidiPingPong", fn: BenchmarkBidiPingPong, allocs: 34, bytes: 2170},
	}
	for _, budget := range budgets {
		result := testing.Benchmark(budget.fn)
		allocs := result.AllocsPerOp()
		bytes := result.AllocedBytesPerOp()
		t.Logf("%s: %d allocs/op, %d B/op, %d ns/op", budget.name, allocs, bytes, result.NsPerOp())
		if allocs > budget.allocs {
			t.Errorf("%s allocates %d times per op, budget is %d: a per-call path gained an allocation",
				budget.name, allocs, budget.allocs)
		}
		if bytes > budget.bytes {
			t.Errorf("%s allocates %d bytes per op, budget is %d: a per-call path grew",
				budget.name, bytes, budget.bytes)
		}
	}
}
