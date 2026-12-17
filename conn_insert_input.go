package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	chproto "github.com/ClickHouse/ch-go/proto"

	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

// insertInput sends input as the only data block of the INSERT statement
// query and waits for the server to finish it. The connection is released
// before it returns, and closed on error.
func (c *connect) insertInput(ctx context.Context, release nativeTransportRelease, query string, input chproto.Input, rows int) (err error) {
	// Registered first so that it runs last: the watchdog has stopped and the
	// deadline is cleared before the connection goes back to the pool. A
	// panic in a column encoder leaves the INSERT open on the connection, so
	// it is returned as an error, which closes the connection.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("insert input: panic: %v", r)
		}
		release(c, err)
	}()
	// A cancelled or expired context shows up as a closed connection or an I/O
	// timeout. Return the context error instead.
	defer func() {
		if err != nil {
			err = contextError(ctx, err)
		}
	}()

	options := queryOptions(ctx)
	options.applyBatchAsyncInsertSettings()
	if deadline, ok := ctx.Deadline(); ok {
		c.conn.SetDeadline(deadline)
		defer c.conn.SetDeadline(time.Time{})
	}
	if err = c.sendQuery(query, &options); err != nil {
		return err
	}
	onProcess := options.onProcess()
	// The header block lists the columns of the statement in order. Compare
	// names with it, because the client-side check sees normalized identifiers
	// and the server by default drops block columns it does not know
	// (input_format_skip_unknown_fields).
	header, err := c.firstBlock(ctx, onProcess)
	if err != nil {
		return err
	}
	if names := header.ColumnsNames(); !slices.EqualFunc(names, input, func(name string, col chproto.InputColumn) bool {
		return name == col.Name
	}) {
		return fmt.Errorf("clickhouse: InsertInput: the server expects the columns %q, but input has the columns %q", names, inputNames(input))
	}

	// Closing the connection is the only way to interrupt a blocked write.
	stopCW := contextWatchdog(ctx, func() {
		if err := c.conn.Close(); err != nil {
			c.logger.Debug("insert input: close connection on context cancel", slog.Any("error", err))
		}
	})
	defer stopCW()

	if err = c.sendInput(input, rows); err != nil {
		return err
	}
	if err = c.sendData(proto.NewBlock(), ""); err != nil {
		return err
	}
	return c.process(ctx, onProcess)
}

// sendInput writes input as one Data packet. Like sendData, it encodes one
// column at a time and writes the buffer out once it reaches
// maxCompressionBuffer bytes. Each column is encoded as in ch-go's
// Block.EncodeRawBlock.
func (c *connect) sendInput(input chproto.Input, rows int) error {
	if c.isClosed() {
		return errors.New("attempted sending on closed connection")
	}
	c.logger.Debug("sending input block",
		slog.String("compression", c.compression.String()),
		slog.Int("columns", len(input)),
		slog.Int("rows", rows))
	c.buffer.PutByte(proto.ClientData)
	c.buffer.PutString("")

	version := int(c.revision)
	start := len(c.buffer.Buf)
	block := chproto.Block{
		Info:    chproto.BlockInfo{BucketNum: -1},
		Columns: len(input),
		Rows:    rows,
	}
	block.EncodeAware(c.buffer, version)
	for _, col := range input {
		col.EncodeStart(c.buffer, version)
		if v, ok := col.Data.(chproto.Preparable); ok {
			if err := v.Prepare(); err != nil {
				return fmt.Errorf("send input: failed to prepare column %q (conn_id=%d): %w", col.Name, c.id, err)
			}
		}
		// EncodeRawBlock skips the state and data of an empty column; rows is
		// never 0 here.
		if v, ok := col.Data.(chproto.StateEncoder); ok {
			v.EncodeState(c.buffer)
		}
		col.Data.EncodeColumn(c.buffer)
		if len(c.buffer.Buf) >= c.maxCompressionBuffer {
			if err := c.writeInput(start); err != nil {
				return err
			}
			start = 0
		}
	}
	return c.writeInput(start)
}

// writeInput writes the buffer to the connection and resets it. With
// compression, the bytes from start on are sent as compressed frames of at
// most maxCompressionBuffer uncompressed bytes. The server decompresses the
// frames as one stream, so a frame does not have to end on a column boundary.
func (c *connect) writeInput(start int) error {
	if c.compression == CompressionNone {
		if err := c.flush(); err != nil {
			return fmt.Errorf("send input: failed to write block (conn_id=%d): %w", c.id, err)
		}
		return nil
	}
	if err := c.write(c.buffer.Buf[:start]); err != nil {
		return err
	}
	for data := c.buffer.Buf[start:]; len(data) > 0; {
		n := min(len(data), c.maxCompressionBuffer)
		if err := c.compressor.Compress(data[:n]); err != nil {
			return fmt.Errorf("send input: compress (conn_id=%d): %w", c.id, err)
		}
		if err := c.write(c.compressor.Data); err != nil {
			return err
		}
		data = data[n:]
	}
	c.buffer.Reset()
	return nil
}

// write writes p to the connection.
func (c *connect) write(p []byte) error {
	if len(p) == 0 {
		return nil
	}
	n, err := c.conn.Write(p)
	if n > 0 {
		c.wroteBytes.Store(true)
	}
	if err != nil {
		return fmt.Errorf("send input: failed to write block (conn_id=%d): %w", c.id, err)
	}
	return nil
}

// contextError returns the error of ctx in place of err once ctx is done,
// unless err is a server exception. The connection deadline is the context
// deadline and can fire just before ctx reports it, so a passed deadline also
// counts.
func contextError(ctx context.Context, err error) error {
	var ex *Exception
	if errors.As(err, &ex) {
		return err
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return err
}

func inputNames(input chproto.Input) []string {
	names := make([]string, len(input))
	for i, col := range input {
		names[i] = col.Name
	}
	return names
}
