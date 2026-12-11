package clickhouse

import (
	"context"
	"fmt"
	"io"

	chproto "github.com/ClickHouse/ch-go/proto"
)

func (h *httpConnect) insertInput(ctx context.Context, release nativeTransportRelease, query string, input chproto.Input, rows int) (err error) {
	// Registered first so that it runs last, after the body writer has
	// stopped. On error the connection is closed; a panic in a column encoder
	// is returned as an error.
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("insert input: panic: %v", r)
		}
		release(h, err)
	}()
	defer func() {
		if err != nil {
			err = contextError(ctx, err)
		}
	}()

	options := queryOptions(ctx)
	options.applyBatchAsyncInsertSettings()
	headers := map[string]string{"Content-Type": "application/octet-stream"}
	switch h.compression {
	case CompressionGZIP, CompressionDeflate, CompressionBrotli:
		headers["Content-Encoding"] = h.compression.String()
	case CompressionZSTD, CompressionLZ4:
		h.applyNativeCompressionSettings(options.settings, true)
	}
	options.settings["query"] = query
	// The column list names every input column, so a block column the server
	// does not know is a naming mistake. Fail on it instead of dropping its
	// data, unless the caller set the setting.
	const skipUnknown = "input_format_skip_unknown_fields"
	if _, ok := options.settings[skipUnknown]; !ok && (h.opt == nil || h.opt.Settings[skipUnknown] == nil) {
		options.settings[skipUnknown] = 0
	}

	// Encode before starting the request, so that an encode error sends no
	// request. Over HTTP the Native format has no block info and no custom
	// serialization flag, which is ch-go's revision 0 layout.
	h.buffer.Reset()
	block := chproto.Block{Columns: len(input), Rows: rows}
	if err = block.EncodeBlock(h.buffer, int(h.encodeRevision), input); err != nil {
		return fmt.Errorf("insert input: encode block: %w", err)
	}

	rw := h.compressionPool.Get()
	pr, pw := io.Pipe()
	w := rw.reset(pw)
	done := make(chan struct{})
	go func() {
		defer close(done)
		werr := h.writeInputBody(w)
		if werr == nil {
			// Without HTTP compression w is pw.
			werr = w.Close()
		}
		pw.CloseWithError(werr)
	}()
	// The goroutine reads h.buffer and uses rw, so wait for it before the
	// connection and rw go back to their pools. Do not close pr any earlier:
	// with progress headers the response can start before the server has read
	// the whole body.
	defer func() {
		pr.CloseWithError(io.ErrClosedPipe)
		<-done
		h.compressionPool.Put(rw)
	}()

	res, err := h.sendStreamQuery(ctx, pr, &options, headers) //nolint:bodyclose // insertResponseError closes the body
	if err != nil {
		return fmt.Errorf("insert input: %w", err)
	}
	// A 200 status is not yet success: a failure after the status line is
	// reported in the response.
	if err = h.insertResponseError(res); err != nil {
		return fmt.Errorf("insert input: %w", err)
	}
	return nil
}

// writeInputBody writes the encoded block in h.buffer to w. With LZ4 or ZSTD
// it compresses the block one frame at a time, each frame holding at most
// MaxCompressionBuffer uncompressed bytes.
func (h *httpConnect) writeInputBody(w io.Writer) error {
	if h.compression != CompressionLZ4 && h.compression != CompressionZSTD {
		_, err := w.Write(h.buffer.Buf)
		return err
	}
	frame := 10 << 20 // default Options.MaxCompressionBuffer
	if h.opt != nil && h.opt.MaxCompressionBuffer > 0 {
		frame = h.opt.MaxCompressionBuffer
	}
	for data := h.buffer.Buf; len(data) > 0; {
		n := min(len(data), frame)
		if err := h.blockCompressor.Compress(data[:n]); err != nil {
			return fmt.Errorf("compress: %w", err)
		}
		if _, err := w.Write(h.blockCompressor.Data); err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}
