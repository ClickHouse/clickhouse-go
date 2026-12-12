package clickhouse

import (
	"context"
	"io"
)

func (h *httpConnect) exec(ctx context.Context, query string, args ...any) error {
	options := queryOptions(ctx)
	query, err := bindQueryOrAppendParameters(true, &options, query, h.handshake.Timezone, args...)
	if err != nil {
		return err
	}

	h.setSessionQueryID(&options)
	res, err := h.sendQuery(ctx, query, &options, nil) //nolint:bodyclose // false positive
	if err != nil {
		h.killCancelledSessionQuery(ctx, &options)
		return err
	}
	defer discardAndClose(res.Body)

	// The server can send the headers before the query ends, so the context
	// can also be cancelled while the body is read.
	if _, err := io.Copy(io.Discard, res.Body); err != nil && ctx.Err() != nil {
		h.killCancelledSessionQuery(ctx, &options)
		return ctx.Err()
	}
	return nil
}
