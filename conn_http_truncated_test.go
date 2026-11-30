package clickhouse

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	chcompress "github.com/ClickHouse/ch-go/compress"
	chproto "github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

func encodeTestNativeBlock(t *testing.T, revision uint64, values []uint64) []byte {
	t.Helper()
	block := proto.NewBlock()
	require.NoError(t, block.AddColumn("number", "UInt64"))
	for _, v := range values {
		require.NoError(t, block.Append(v))
	}
	var buf chproto.Buffer
	require.NoError(t, block.Encode(&buf, revision))
	return append([]byte(nil), buf.Buf...)
}

func compressTestBlock(t *testing.T, method chcompress.Method, raw []byte) []byte {
	t.Helper()
	w := chcompress.NewWriter(chcompress.LevelZero, method)
	require.NoError(t, w.Compress(raw))
	return append([]byte(nil), w.Data...)
}

func newTruncatedTestHTTPConnect(compression CompressionMethod) *httpConnect {
	return &httpConnect{
		revision:    ClientTCPProtocolVersion,
		compression: compression,
		logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		handshake: proto.ServerHandshake{
			Name:     "ClickHouse",
			Timezone: time.UTC,
		},
	}
}

func TestHTTPReadDataTruncatedStream(t *testing.T) {
	const rev = ClientTCPProtocolVersion
	rawBlock1 := encodeTestNativeBlock(t, rev, []uint64{0, 1, 2, 3, 4})
	rawBlock2 := encodeTestNativeBlock(t, rev, []uint64{5, 6, 7, 8, 9})

	t.Run("uncompressed complete stream returns io.EOF", func(t *testing.T) {
		stream := append(append([]byte(nil), rawBlock1...), rawBlock2...)
		h := newTruncatedTestHTTPConnect(CompressionNone)
		capRdr := &capturingReader{reader: bytes.NewReader(stream)}
		chRdr := chproto.NewReader(bufio.NewReader(capRdr))

		b1, err := h.readData(chRdr, time.UTC, &capRdr.buffer)
		require.NoError(t, err)
		require.Equal(t, 5, b1.Rows())

		b2, err := h.readData(chRdr, time.UTC, &capRdr.buffer)
		require.NoError(t, err)
		require.Equal(t, 5, b2.Rows())

		_, err = h.readData(chRdr, time.UTC, &capRdr.buffer)
		require.ErrorIs(t, err, io.EOF)
	})

	t.Run("uncompressed truncated inside block returns unexpected EOF", func(t *testing.T) {
		// Cut block 2 after its header / column metadata, before its column data.
		cut := len(rawBlock2) - 5*8
		require.Greater(t, cut, 0)
		stream := append(append([]byte(nil), rawBlock1...), rawBlock2[:cut]...)

		h := newTruncatedTestHTTPConnect(CompressionNone)
		capRdr := &capturingReader{reader: bytes.NewReader(stream)}
		chRdr := chproto.NewReader(bufio.NewReader(capRdr))

		b1, err := h.readData(chRdr, time.UTC, &capRdr.buffer)
		require.NoError(t, err)
		require.Equal(t, 5, b1.Rows())

		_, err = h.readData(chRdr, time.UTC, &capRdr.buffer)
		require.Error(t, err)
		require.False(t, errors.Is(err, io.EOF), "truncated block must not match io.EOF: %v", err)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})

	for _, tc := range []struct {
		name   string
		method CompressionMethod
		chMeth chcompress.Method
	}{
		{"lz4", CompressionLZ4, chcompress.LZ4},
		{"zstd", CompressionZSTD, chcompress.ZSTD},
	} {
		t.Run(tc.name+" complete stream returns io.EOF", func(t *testing.T) {
			c1 := compressTestBlock(t, tc.chMeth, rawBlock1)
			c2 := compressTestBlock(t, tc.chMeth, rawBlock2)
			stream := append(append([]byte(nil), c1...), c2...)

			h := newTruncatedTestHTTPConnect(tc.method)
			capRdr := &capturingReader{reader: bytes.NewReader(stream)}
			chRdr := chproto.NewReader(bufio.NewReader(capRdr))

			b1, err := h.readData(chRdr, time.UTC, &capRdr.buffer)
			require.NoError(t, err)
			require.Equal(t, 5, b1.Rows())

			b2, err := h.readData(chRdr, time.UTC, &capRdr.buffer)
			require.NoError(t, err)
			require.Equal(t, 5, b2.Rows())

			_, err = h.readData(chRdr, time.UTC, &capRdr.buffer)
			require.ErrorIs(t, err, io.EOF)
		})

		t.Run(tc.name+" truncated right after 25-byte compressed header returns unexpected EOF", func(t *testing.T) {
			c1 := compressTestBlock(t, tc.chMeth, rawBlock1)
			c2 := compressTestBlock(t, tc.chMeth, rawBlock2)
			require.Greater(t, len(c2), 25)
			stream := append(append([]byte(nil), c1...), c2[:25]...)

			h := newTruncatedTestHTTPConnect(tc.method)
			capRdr := &capturingReader{reader: bytes.NewReader(stream)}
			chRdr := chproto.NewReader(bufio.NewReader(capRdr))

			b1, err := h.readData(chRdr, time.UTC, &capRdr.buffer)
			require.NoError(t, err)
			require.Equal(t, 5, b1.Rows())

			_, err = h.readData(chRdr, time.UTC, &capRdr.buffer)
			require.Error(t, err)
			require.False(t, errors.Is(err, io.EOF), "truncated compressed block must not match io.EOF: %v", err)
			require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		})
	}
}
