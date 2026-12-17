package clickhouse

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"log/slog"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/ch-go/compress"
	chproto "github.com/ClickHouse/ch-go/proto"

	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

// newPipeConnect returns a native connection to a fake server that discards
// what it receives and answers one INSERT with a header block for a single
// UInt64 column "id", followed by end of stream.
func newPipeConnect(t *testing.T) *connect {
	t.Helper()
	client, server := net.Pipe()
	t.Cleanup(func() {
		client.Close()
		server.Close()
	})
	go func() {
		_, _ = io.Copy(io.Discard, server)
	}()
	go func() {
		buf := new(chproto.Buffer)
		buf.PutByte(proto.ServerData)
		buf.PutString("")
		header := proto.NewBlock()
		if err := header.AddColumn("id", "UInt64"); err != nil {
			return
		}
		if err := header.Encode(buf, ClientTCPProtocolVersion); err != nil {
			return
		}
		buf.PutByte(proto.ServerEndOfStream)
		_, _ = server.Write(buf.Buf)
	}()
	return &connect{
		opt:                  &Options{},
		conn:                 client,
		logger:               slog.New(slog.NewTextHandler(io.Discard, nil)),
		buffer:               new(chproto.Buffer),
		reader:               chproto.NewReader(client),
		revision:             ClientTCPProtocolVersion,
		structMap:            &structMap{},
		compression:          CompressionNone,
		compressor:           compress.NewWriter(compress.LevelZero, compress.None),
		readTimeout:          time.Minute,
		maxCompressionBuffer: 1 << 20,
	}
}

func TestInsertInputWatchdogStopsBeforeRelease(t *testing.T) {
	// Once the connection is back in the pool, the caller may cancel the
	// context while another goroutine uses the connection. A watchdog that is
	// still armed would close the connection during the sleep.
	c := newPipeConnect(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ids := new(chproto.ColUInt64)
	ids.Append(1)
	input := chproto.Input{{Name: "id", Data: ids}}

	var writeAfterRelease error
	err := c.insertInput(ctx, func(_ nativeTransport, err error) {
		require.NoError(t, err)
		cancel()
		time.Sleep(50 * time.Millisecond)
		_, writeAfterRelease = c.conn.Write([]byte{proto.ClientPing})
	}, "INSERT INTO t (id) FORMAT Native", input, 1)
	require.NoError(t, err)
	require.NoError(t, writeAfterRelease, "the watchdog closed the connection after release")
}

// testFramesInput returns eight UInt64 columns of 10000 rows (80000 bytes)
// each.
func testFramesInput() (chproto.Input, int) {
	const rows = 10000
	var input chproto.Input
	for c := range 8 {
		col := new(chproto.ColUInt64)
		for i := range rows {
			col.Append(uint64(c*rows + i))
		}
		input = append(input, chproto.InputColumn{Name: "c" + strconv.Itoa(c), Data: col})
	}
	return input, rows
}

// readFrames splits data into compressed frames, checks that none holds more
// than maxRaw uncompressed bytes, and returns the frame count and the
// decompressed data.
func readFrames(t *testing.T, data []byte, maxRaw int) (int, []byte) {
	t.Helper()
	const header = 16 + 1 + 4 + 4 // checksum, method, compressed size, raw size
	frames := 0
	for rest := data; len(rest) > 0; frames++ {
		require.GreaterOrEqual(t, len(rest), header)
		compressed := int(binary.LittleEndian.Uint32(rest[17:21])) // includes method and sizes
		raw := int(binary.LittleEndian.Uint32(rest[21:25]))
		require.LessOrEqual(t, raw, maxRaw, "frame %d", frames)
		require.GreaterOrEqual(t, len(rest), 16+compressed)
		rest = rest[16+compressed:]
	}
	r := chproto.NewReader(bytes.NewReader(data))
	r.EnableCompression()
	decompressed, err := io.ReadAll(r)
	if err != nil {
		// The compressed reader wraps io.EOF at the end of the data.
		require.ErrorIs(t, err, io.EOF)
	}
	return frames, decompressed
}

func TestSendInputCompressedFrames(t *testing.T) {
	// The server rejects a compressed frame over 1 GiB, so a large block must
	// be split into frames of at most maxCompressionBuffer bytes.
	for _, method := range []CompressionMethod{CompressionLZ4, CompressionZSTD} {
		t.Run(method.String(), func(t *testing.T) {
			client, server := net.Pipe()
			defer server.Close()
			var sent bytes.Buffer
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, _ = io.Copy(&sent, server)
			}()
			c := newPipeConnect(t)
			c.conn = client
			c.compression = method
			c.compressor = compress.NewWriter(compress.LevelZero, compress.Method(method))
			c.maxCompressionBuffer = 4096

			input, rows := testFramesInput()
			want := new(chproto.Buffer)
			require.NoError(t, chproto.Block{Info: chproto.BlockInfo{BucketNum: -1}, Columns: len(input), Rows: rows}.EncodeBlock(want, ClientTCPProtocolVersion, input))

			require.NoError(t, c.sendInput(input, rows))
			client.Close()
			<-done

			require.Greater(t, sent.Len(), 2)
			assert.Equal(t, []byte{proto.ClientData, 0}, sent.Bytes()[:2], "Data packet code and empty table name")
			frames, got := readFrames(t, sent.Bytes()[2:], 4096)
			assert.Greater(t, frames, 10)
			assert.True(t, bytes.Equal(want.Buf, got), "the decompressed stream must be the ch-go encoded block")
			// The block is about 640 kB.
			assert.Less(t, cap(c.buffer.Buf), 256<<10, "the buffer must not hold the whole block")
		})
	}
}
