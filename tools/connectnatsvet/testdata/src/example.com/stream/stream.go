// Package stream exercises the stream-close rule: the shapes it must report
// and the shapes it must leave alone.
package stream

import (
	"context"

	"connectrpc.com/connect/v2"
	"github.com/chenjpu/connectnats"
)

// LeaksStream opens a stream and never closes it.
func LeaksStream(t *connectnats.Transport, ctx context.Context) error {
	stream, err := t.NewClientStream(ctx, connect.Spec{}) // want `stream is never closed`
	if err != nil {
		return err
	}
	return stream.Send(nil)
}

// LeaksStreamInBranch leaks on one path only; the rule reports the declaration
// once, which is enough to make the test fail.
func LeaksStreamInBranch(t *connectnats.Transport, ctx context.Context, fail bool) error {
	stream, err := t.NewClientStream(ctx, connect.Spec{}) // want `stream is never closed`
	if err != nil {
		return err
	}
	if fail {
		return nil
	}
	return stream.Send(nil)
}

// ClosesStream defers Close, so it is left alone.
func ClosesStream(t *connectnats.Transport, ctx context.Context) error {
	stream, err := t.NewClientStream(ctx, connect.Spec{})
	if err != nil {
		return err
	}
	defer stream.Close()
	return stream.Send(nil)
}

// ReturnsStream hands ownership to the caller, so it is left alone.
func ReturnsStream(t *connectnats.Transport, ctx context.Context) (connect.ClientStream, error) {
	stream, err := t.NewClientStream(ctx, connect.Spec{})
	if err != nil {
		return nil, err
	}
	return stream, nil
}

// PassesStream hands ownership to a helper, so it is left alone.
func PassesStream(t *connectnats.Transport, ctx context.Context) error {
	stream, err := t.NewClientStream(ctx, connect.Spec{})
	if err != nil {
		return err
	}
	return consume(stream)
}

// ClosesInClosure is left alone: the rule does not follow nested literals.
func ClosesInClosure(t *connectnats.Transport, ctx context.Context) error {
	stream, err := t.NewClientStream(ctx, connect.Spec{})
	if err != nil {
		return err
	}
	defer func() { _ = stream.Close() }()
	return stream.Send(nil)
}

// LeaksDeclaredStream is the declaration form of the same leak: var binds the
// stream exactly like := does, so skipping ValueSpec hid it.
func LeaksDeclaredStream(t *connectnats.Transport, ctx context.Context) error {
	var stream, err = t.NewClientStream(ctx, connect.Spec{}) // want `stream is never closed`
	if err != nil {
		return err
	}
	return stream.Send(nil)
}

// ClosesDeclaredStream closes the declared stream, so it is left alone.
func ClosesDeclaredStream(t *connectnats.Transport, ctx context.Context) error {
	var stream, err = t.NewClientStream(ctx, connect.Spec{})
	if err != nil {
		return err
	}
	defer stream.Close()
	return nil
}

// OverwritesStream drops the handle without closing it. Overwriting a variable
// is not a release: the stream it held still needs a Close.
func OverwritesStream(t *connectnats.Transport, ctx context.Context) error {
	stream, err := t.NewClientStream(ctx, connect.Spec{}) // want `stream is never closed`
	if err != nil {
		return err
	}
	stream = nil
	if stream != nil {
		return stream.Send(nil)
	}
	return nil
}

// CopiesStreamToLocal hands the handle to another variable, so the rule stops.
func CopiesStreamToLocal(t *connectnats.Transport, ctx context.Context) error {
	stream, err := t.NewClientStream(ctx, connect.Spec{})
	if err != nil {
		return err
	}
	other := stream
	defer other.Close()
	return nil
}

func consume(connect.ClientStream) error { return nil }
