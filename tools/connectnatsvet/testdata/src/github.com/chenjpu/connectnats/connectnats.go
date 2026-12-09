// Package connectnats is a stub of the real module, kept to the shapes the
// analyzers recognize.
package connectnats

import (
	"context"

	"connectrpc.com/connect/v2"
)

// Transport is the client half of the library.
type Transport struct{}

// NewClientStream opens a framed call.
func (t *Transport) NewClientStream(ctx context.Context, spec connect.Spec) (connect.ClientStream, error) {
	return nil, nil
}
