// Package unary exercises the deadline rule: the shapes it must report and the
// shapes it must leave alone.
package unary

import (
	"context"
	"time"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
)

type req struct{}
type res struct{}

// BackgroundCall cannot time out.
func BackgroundCall(client *connect.Client[req, res]) error {
	_, err := client.CallUnary(context.Background(), &connect.Request[req]{}) // want `context without a deadline`
	return err
}

// TodoCall cannot time out either.
func TodoCall(client *connect.Client[req, res]) error {
	_, err := client.CallUnary(context.TODO(), &connect.Request[req]{}) // want `context without a deadline`
	return err
}

// InheritedContext carries whatever deadline the caller set.
func InheritedContext(client *connect.Client[req, res], ctx context.Context) error {
	_, err := client.CallUnary(ctx, &connect.Request[req]{})
	return err
}

// TimedContext adds a deadline, so it is left alone.
func TimedContext(client *connect.Client[req, res]) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := client.CallUnary(ctx, &connect.Request[req]{})
	return err
}

// ValueContext adds a value but no deadline.
func ValueContext(client *connect.Client[req, res]) error {
	ctx := context.WithValue(context.Background(), req{}, res{})
	_, err := client.CallUnary(ctx, &connect.Request[req]{}) // want `context without a deadline`
	return err
}

// CancellableContext has a cancel handle, so the rule leaves it alone.
func CancellableContext(client *connect.Client[req, res]) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, err := client.CallUnary(ctx, &connect.Request[req]{})
	return err
}

// SuppressedCall opts out on the same line.
func SuppressedCall(client *connect.Client[req, res]) error {
	_, err := client.CallUnary(context.Background(), &connect.Request[req]{}) // connectnats:allow
	return err
}

// FramedCallWithoutDeadline opens a stream that cannot time out.
func FramedCallWithoutDeadline(t *connectnats.Transport) error {
	stream, err := t.NewClientStream(context.Background(), connect.Spec{}) // want `context without a deadline`
	if err != nil {
		return err
	}
	defer stream.Close()
	return nil
}

// WithoutCancelContext wraps a timed parent in WithoutCancel, which drops the
// deadline, so the call still cannot time out.
func WithoutCancelContext(client *connect.Client[req, res]) error {
	parent, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ctx := context.WithoutCancel(parent)
	_, err := client.CallUnary(ctx, &connect.Request[req]{}) // want `context without a deadline`
	return err
}

// ReassignedByMultiValueCall follows the second definition, which adds a
// deadline. The old map skipped a multi-value assignment and kept the earlier
// Background, so it reported this call.
func ReassignedByMultiValueCall(client *connect.Client[req, res]) error {
	ctx := context.Background()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	_, err := client.CallUnary(ctx, &connect.Request[req]{})
	return err
}

// SelfReferentialValue rebuilds the handle from itself. The old map recursed
// into the same assignment until the depth limit and missed the call.
func SelfReferentialValue(client *connect.Client[req, res]) error {
	ctx := context.Background()
	ctx = context.WithValue(ctx, req{}, res{})
	_, err := client.CallUnary(ctx, &connect.Request[req]{}) // want `context without a deadline`
	return err
}

// ReassignedAfterCall keeps the deadline it was called with: a later
// Background assignment must not be read back into the earlier call.
func ReassignedAfterCall(client *connect.Client[req, res]) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := client.CallUnary(ctx, &connect.Request[req]{})
	ctx = context.Background()
	_ = ctx
	return err
}

// TimedOnOneBranchOnly is still reported: the other branch reaches the call
// with the Background context, so the call can wait forever.
func TimedOnOneBranchOnly(client *connect.Client[req, res], flag bool) error {
	ctx := context.Background()
	if flag {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), time.Second)
		defer cancel()
	}
	_, err := client.CallUnary(ctx, &connect.Request[req]{}) // want `context without a deadline`
	return err
}

// ReassignedInBranch keeps the deadline: an assignment inside a branch does not
// enclose a call after the branch, so it cannot make that call look timed.
func ReassignedInBranch(client *connect.Client[req, res], flag bool) error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if flag {
		ctx = context.Background()
	}
	_, err := client.CallUnary(ctx, &connect.Request[req]{})
	return err
}

// serverHandler has the same parameters as a client method but no client
// receiver. A direct call to it is not an RPC, so the rule stays silent.
func serverHandler(ctx context.Context, req *connect.Request[req]) (*connect.Response[res], error) {
	return nil, nil
}

func CallsHandlerWithBackground() {
	_, _ = serverHandler(context.Background(), &connect.Request[req]{})
}

// handlerImpl is the method form of the same false positive: a server handler
// type with a client-shaped method.
type handlerImpl struct{}

func (handlerImpl) Ping(ctx context.Context, req *connect.Request[req]) (*connect.Response[res], error) {
	return nil, nil
}

func CallsHandlerMethodWithBackground() {
	var h handlerImpl
	_, _ = h.Ping(context.Background(), &connect.Request[req]{})
}
