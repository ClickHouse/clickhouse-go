package clickhouse

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/google/uuid"
)

const sessionIDParamName = "session_id"

// sessionID returns the session_id a request will carry. A per-query setting
// overrides the one set on the connection.
func (h *httpConnect) sessionID(options *QueryOptions) string {
	if options != nil {
		if v, ok := options.settings[sessionIDParamName]; ok {
			if cv, ok := v.(CustomSetting); ok {
				return cv.Value
			}
			return fmt.Sprint(v)
		}
	}
	if h.url == nil {
		return ""
	}
	return h.url.Query().Get(sessionIDParamName)
}

// setSessionQueryID gives a session query a query_id when the caller did not
// set one, so that the query can be killed if its context is cancelled.
func (h *httpConnect) setSessionQueryID(options *QueryOptions) {
	if options.queryID == "" && h.sessionID(options) != "" {
		options.queryID = uuid.NewString()
	}
}

// killCancelledSessionQuery stops a session query whose context was
// cancelled. Over HTTP, ClickHouse keeps running a query after the client
// goes away, and the query holds its session until it ends, so the next
// request in that session fails with SESSION_IS_LOCKED (code 373). See #2183.
//
// The KILL is sent without the session_id, since the session is the thing
// that is locked. It is best effort: behind a load balancer it can reach a
// server that is not running the query. Its error is logged and not returned,
// so the caller still gets the context error.
func (h *httpConnect) killCancelledSessionQuery(ctx context.Context, options *QueryOptions) {
	if ctx.Err() == nil || options == nil || options.queryID == "" || h.sessionID(options) == "" {
		return
	}

	// The caller's context is done, so the KILL keeps its values (such as a
	// JWT) but not its cancellation, and is bounded by the dial timeout.
	killCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), h.opt.DialTimeout)
	defer cancel()

	u := *h.url
	q := u.Query()
	q.Del(sessionIDParamName)
	u.RawQuery = q.Encode()

	query := fmt.Sprintf("KILL QUERY WHERE query_id = '%s' SYNC", stringQuoteReplacer.Replace(options.queryID))
	req, err := h.createRequest(killCtx, u.String(), strings.NewReader(query), nil, nil)
	if err != nil {
		h.logger.Warn("HTTP kill cancelled session query", slog.String("query_id", options.queryID), slog.Any("error", err))
		return
	}
	res, err := h.executeRequest(req)
	if err != nil {
		h.logger.Warn("HTTP kill cancelled session query", slog.String("query_id", options.queryID), slog.Any("error", err))
		return
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, res.Body)
}
