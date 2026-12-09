// Package connect is a stub of the real connectrpc.com/connect/v2, kept to the
// shapes the analyzers recognize.
package connect

import "context"

// Spec describes a call that is not a plain unary request.
type Spec struct{}

// Request and Response are the envelopes a unary call carries.
type Request[T any] struct{}
type Response[T any] struct{}

// ClientStream is the framed client call.
type ClientStream interface {
	Send(any) error
	Receive() (any, error)
	Close() error
}

// Client is the engine a generated client delegates to.
type Client[Req, Res any] struct{}

// CallUnary is the unary RPC entry point.
func (c *Client[Req, Res]) CallUnary(ctx context.Context, req *Request[Req]) (*Response[Res], error) {
	return nil, nil
}

// Handler is what the constructors below return.
type Handler struct{}

// ServerStream is the server half of a framed call.
type ServerStream[Res any] struct{}

// NewUnaryHandler registers a unary implementation.
func NewUnaryHandler[Req, Res any](procedure string, fn func(context.Context, *Request[Req]) (*Response[Res], error)) Handler {
	return Handler{}
}

// NewServerStreamHandler registers a server-stream implementation.
func NewServerStreamHandler[Req, Res any](procedure string, fn func(context.Context, *Request[Req], *ServerStream[Res]) error) Handler {
	return Handler{}
}
