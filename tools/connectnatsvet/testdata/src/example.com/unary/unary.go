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
