// Copyright 2026 The Connect Authors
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
	var buffer bytes.Buffer
	if err := codec.MarshalWrite(ctx, &buffer, msg); err != nil {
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
