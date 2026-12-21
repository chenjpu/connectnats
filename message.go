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
	"bytes"
	"context"
	"io"
	"sync"

	"connectrpc.com/connect/v2"
)

// streamMessage is one message taken off the wire in either direction. Decoding
// is deferred: the subscription callback and the per-stream reader only record
// raw bytes plus the compression flag, and the consumer goroutine decompresses,
// size-checks, and unmarshals on demand.
type streamMessage struct {
	raw        []byte
	compressed bool

	// Filled by decompressMessage.
	data           []byte
	size           int
	compressedSize int
	decoded        bool
}

// decompressMessage applies the content coding and the read limit to one
// received message. It is idempotent and never runs on a NATS callback.
func decompressMessage(
	message streamMessage,
	decompressor connect.Compressor,
	coding string,
	readMaxBytes int,
) (streamMessage, error) {
	if message.decoded {
		return message, nil
	}
	size := len(message.raw)
	if !message.compressed {
		if readMaxBytes > 0 && size > readMaxBytes {
			return streamMessage{}, errorf(
				connect.CodeResourceExhausted,
				"message is larger than configured max %d",
				readMaxBytes,
			)
		}
		return streamMessage{data: message.raw, size: size, decoded: true}, nil
	}
	if decompressor == nil {
		return streamMessage{}, errorf(
			connect.CodeInternal,
			"frame claims compression but %q has no decompressor",
			coding,
		)
	}
	reader, err := decompressor.Decompress(bytes.NewReader(message.raw))
	if err != nil {
		return streamMessage{}, errorf(connect.CodeInternal, "decompress: %v", err).WithCause(err)
	}
	defer reader.Close()
	source := io.Reader(reader)
	if readMaxBytes > 0 {
		source = io.LimitReader(reader, int64(readMaxBytes)+1)
	}
	data, err := io.ReadAll(source)
	if err != nil {
		return streamMessage{}, errorf(connect.CodeInternal, "decompress: %v", err).WithCause(err)
	}
	if readMaxBytes > 0 && len(data) > readMaxBytes {
		return streamMessage{}, errorf(
			connect.CodeResourceExhausted,
			"message is larger than configured max %d",
			readMaxBytes,
		)
	}
	return streamMessage{data: data, size: len(data), compressedSize: size, decoded: true}, nil
}

// encodeBufferPool recycles the marshal buffers of outbound messages. Both
// single-message unary calls and frame-stream Sends publish synchronously and
// return only after PublishMsg has copied the payload into nats.go's write
// buffer, so the buffer is reusable as soon as the send path returns. The
// client outbox holds only control frames and carries no payload.
var encodeBufferPool = sync.Pool{
	New: func() any { return new(bytes.Buffer) },
}

// encodeBufferPoolMax caps the capacity kept in the pool. A larger buffer goes
// to the garbage collector instead of pinning a big allocation on every P for
// the life of the process.
const encodeBufferPoolMax = 64 << 10

// acquireEncodeBuffer takes a marshal buffer from the pool.
func acquireEncodeBuffer() *bytes.Buffer {
	buffer, ok := encodeBufferPool.Get().(*bytes.Buffer)
	if !ok {
		// The pool's New returns *bytes.Buffer, so this branch is unreachable;
		// a fresh buffer keeps a nil from ever reaching the encoder.
		return new(bytes.Buffer)
	}
	return buffer
}

// releaseEncodeBuffer returns buffer to the pool. The caller must have finished
// publishing any payload that aliases it.
func releaseEncodeBuffer(buffer *bytes.Buffer) {
	if !encodeBufferKeepable(buffer) {
		return
	}
	buffer.Reset()
	encodeBufferPool.Put(buffer)
}

// encodeBufferKeepable reports whether a released buffer is small enough to
// pool. A larger one is left to the garbage collector so one big message
// cannot pin its backing array on every P for the life of the process.
func encodeBufferKeepable(buffer *bytes.Buffer) bool {
	return buffer.Cap() <= encodeBufferPoolMax
}

// unmarshalReaderPool recycles the reader passed to Codec.UnmarshalRead. The
// codec contract keeps src valid only for the duration of the call, so the
// reader is free as soon as UnmarshalRead returns.
var unmarshalReaderPool = sync.Pool{
	New: func() any { return new(bytes.Reader) },
}

// acquireUnmarshalReader returns a pooled bytes.Reader positioned at data.
func acquireUnmarshalReader(data []byte) *bytes.Reader {
	reader, ok := unmarshalReaderPool.Get().(*bytes.Reader)
	if !ok {
		return bytes.NewReader(data)
	}
	reader.Reset(data)
	return reader
}

// releaseUnmarshalReader clears and returns reader to the pool.
func releaseUnmarshalReader(reader *bytes.Reader) {
	reader.Reset(nil)
	unmarshalReaderPool.Put(reader)
}

// encodeMessage encodes and optionally compresses one outbound message. The size
// limit applies to the bytes that actually go on the wire, matching connect's
// sendMaxBytes: an uncompressed payload is compared directly, a compressed one
// after compression.
func encodeMessage(
	ctx context.Context,
	codec connect.Codec,
	compressor connect.Compressor,
	compressMinBytes, sendMaxBytes int,
	msg any,
) ([]byte, connect.MessageStats, error) {
	return encodeMessageInto(ctx, new(bytes.Buffer), codec, compressor, compressMinBytes, sendMaxBytes, msg)
}

// encodeMessageInto is encodeMessage with the marshal buffer supplied by the
// caller. When the returned payload aliases buffer, the caller must keep buffer
// alive until the payload has been published; when it is a compressed copy,
// buffer is free as soon as this returns.
func encodeMessageInto(
	ctx context.Context,
	buffer *bytes.Buffer,
	codec connect.Codec,
	compressor connect.Compressor,
	compressMinBytes, sendMaxBytes int,
	msg any,
) ([]byte, connect.MessageStats, error) {
	if err := codec.MarshalWrite(ctx, buffer, msg); err != nil {
		return nil, connect.MessageStats{}, errorf(connect.CodeInternal, "marshal message: %v", err).WithCause(err)
	}
	size := buffer.Len()
	stats := connect.MessageStats{Size: size}
	if compressor == nil || size < compressMinBytes {
		if sendMaxBytes > 0 && size > sendMaxBytes {
			return nil, connect.MessageStats{}, errorf(
				connect.CodeResourceExhausted,
				"message size %d exceeds sendMaxBytes %d",
				size,
				sendMaxBytes,
			)
		}
		return buffer.Bytes(), stats, nil
	}
	var compressed bytes.Buffer
	writer, err := compressor.Compress(&compressed)
	if err != nil {
		return nil, connect.MessageStats{}, errorf(connect.CodeUnknown, "get compressor: %v", err).WithCause(err)
	}
	if _, err := writer.Write(buffer.Bytes()); err != nil {
		_ = writer.Close()
		return nil, connect.MessageStats{}, errorf(connect.CodeInternal, "compress: %v", err).WithCause(err)
	}
	if err := writer.Close(); err != nil {
		return nil, connect.MessageStats{}, errorf(connect.CodeInternal, "compress: %v", err).WithCause(err)
	}
	if sendMaxBytes > 0 && compressed.Len() > sendMaxBytes {
		return nil, connect.MessageStats{}, errorf(
			connect.CodeResourceExhausted,
			"compressed message size %d exceeds sendMaxBytes %d",
			compressed.Len(),
			sendMaxBytes,
		)
	}
	stats.CompressedSize = compressed.Len()
	return compressed.Bytes(), stats, nil
}
