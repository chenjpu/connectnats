// Package handler exercises the handler-context rule: the shapes it must
// report and the shapes it must leave alone.
package handler

import (
	"context"

	"connectrpc.com/connect/v2"
)

type req struct{}
type res struct{}

// IgnoresContext never reads its context.
func IgnoresContext() connect.Handler {
	return connect.NewUnaryHandler[req, res]("/app.Svc/Ignores", func(
		ctx context.Context, // want `handler ignores its context`
		r *connect.Request[req],
	) (*connect.Response[res], error) {
		return &connect.Response[res]{}, nil
	})
}

// DiscardsContext names the parameter _, which is the same mistake made
// explicitly.
func DiscardsContext() connect.Handler {
	return connect.NewUnaryHandler[req, res]("/app.Svc/Discards", func(
		_ context.Context, // want `handler discards its context`
		r *connect.Request[req],
	) (*connect.Response[res], error) {
		return &connect.Response[res]{}, nil
	})
}

// UsesContext observes cancellation, so it is left alone.
func UsesContext() connect.Handler {
	return connect.NewUnaryHandler[req, res]("/app.Svc/Uses", func(
		ctx context.Context,
		r *connect.Request[req],
	) (*connect.Response[res], error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return &connect.Response[res]{}, nil
	})
}

// StreamHandlerIgnoresContext covers the streaming constructor.
func StreamHandlerIgnoresContext() connect.Handler {
	return connect.NewServerStreamHandler[req, res]("/app.Svc/Stream", func(
		ctx context.Context, // want `handler ignores its context`
		r *connect.Request[req],
		s *connect.ServerStream[res],
	) error {
		return nil
	})
}

// UnnamedContextParam cannot use its context because the parameter has no name.
// The old lookup returned nil for it and missed the handler entirely.
func UnnamedContextParam() connect.Handler {
	return connect.NewUnaryHandler[req, res]("/app.Svc/Unnamed", func(
		context.Context, // want `handler ignores its context`
		*connect.Request[req],
	) (*connect.Response[res], error) {
		return &connect.Response[res]{}, nil
	})
}

// SuppressedOnParameterLine opts out with the directive on the line the rule
// reports, which is the parameter rather than the literal's opening line.
func SuppressedOnParameterLine() connect.Handler {
	return connect.NewUnaryHandler[req, res]("/app.Svc/Suppressed", func(
		ctx context.Context, // connectnats:allow
		r *connect.Request[req],
	) (*connect.Response[res], error) {
		return &connect.Response[res]{}, nil
	})
}
