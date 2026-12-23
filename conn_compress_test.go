package clickhouse

import (
	"bytes"
	"encoding/binary"
	"io"
	"math/rand/v2"
	"net"
	"slices"
	"testing"

	"github.com/ClickHouse/ch-go/compress"
	chproto "github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

// requireBlocks checks that every compressed block in data holds at most
// maxCompressBlockSize bytes, and that the blocks decompress to all bytes of want.
func requireBlocks(t *testing.T, data []byte, want io.Reader) {
	t.Helper()
	r := compress.NewReader(bytes.NewReader(data))
	got := make([]byte, maxCompressBlockSize)
	expected := make([]byte, maxCompressBlockSize)
	for b := data; len(b) > 0; {
		// Checksum (16 bytes), method (1 byte), compressed size including
		// the method and both sizes (4 bytes), uncompressed size (4 bytes).
		require.GreaterOrEqual(t, len(b), 25)
		blockSize := 16 + int(binary.LittleEndian.Uint32(b[17:]))
		require.LessOrEqual(t, blockSize, len(b))
		dataSize := int(binary.LittleEndian.Uint32(b[21:]))
		require.LessOrEqual(t, dataSize, maxCompressBlockSize)
		_, err := io.ReadFull(r, got[:dataSize])
		require.NoError(t, err)
		_, err = io.ReadFull(want, expected[:dataSize])
		require.NoError(t, err)
		require.True(t, bytes.Equal(expected[:dataSize], got[:dataSize]))
		b = b[blockSize:]
	}
	n, err := want.Read(expected[:1])
	require.Equal(t, 0, n)
	require.ErrorIs(t, err, io.EOF)
}

func TestCompressBufferBlockSize(t *testing.T) {
	// The server rejects a compressed block of more than 256 MiB of data.
	const size = 260*1024*1024 + 100
	seed := [32]byte{1}

	for _, method := range []CompressionMethod{CompressionLZ4, CompressionLZ4HC, CompressionZSTD} {
		t.Run(method.String(), func(t *testing.T) {
			conn, server := net.Pipe()
			t.Cleanup(func() { require.NoError(t, server.Close()) })
			c := &connect{
				conn:        conn,
				compression: method,
				compressor:  compress.NewWriter(compress.LevelZero, compress.Method(method)),
				buffer:      new(chproto.Buffer),
			}
			t.Cleanup(func() { require.NoError(t, c.close()) })

			// The next calls use the buffers of the first call.
			// A call with more than one block swaps buffer.Buf and compressed.
			for _, n := range []int{size, 3*maxCompressBlockSize + 1, maxCompressBlockSize} {
				c.buffer.Reset()
				c.buffer.PutString("test")
				start := len(c.buffer.Buf)
				prefix := slices.Clone(c.buffer.Buf)
				c.buffer.Buf = append(c.buffer.Buf, make([]byte, n)...)
				_, err := rand.NewChaCha8(seed).Read(c.buffer.Buf[start:])
				require.NoError(t, err)

				require.NoError(t, c.compressBuffer(start))
				require.Equal(t, prefix, c.buffer.Buf[:start])
				requireBlocks(t, c.buffer.Buf[start:], io.LimitReader(rand.NewChaCha8(seed), int64(n)))
			}
		})
	}
}

func TestWriteDataBlockSize(t *testing.T) {
	value := make([]byte, maxCompressBlockSize)
	_, err := rand.NewChaCha8([32]byte{1}).Read(value)
	require.NoError(t, err)
	block := proto.NewBlock()
	require.NoError(t, block.AddColumn("s", column.Type("String")))
	for i := 0; i < 3; i++ {
		require.NoError(t, block.Append(string(value)))
	}
	var want chproto.Buffer
	require.NoError(t, block.Encode(&want, ClientTCPProtocolVersion))

	for _, method := range []CompressionMethod{CompressionLZ4, CompressionZSTD} {
		t.Run(method.String(), func(t *testing.T) {
			h := &httpConnect{
				compression:     method,
				blockCompressor: compress.NewWriter(compress.LevelZero, compress.Method(method)),
				buffer:          new(chproto.Buffer),
				encodeRevision:  ClientTCPProtocolVersion,
			}
			require.NoError(t, h.writeData(block))
			requireBlocks(t, h.buffer.Buf, bytes.NewReader(want.Buf))

			h.freeBuffer()
			require.Empty(t, h.buffer.Buf)
			require.Nil(t, h.blockCompressor.Data)
			require.Nil(t, h.compressed)

			require.NoError(t, h.writeData(block))
			requireBlocks(t, h.buffer.Buf, bytes.NewReader(want.Buf))
		})
	}
}
