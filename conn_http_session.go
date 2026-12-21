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

// requestSetting returns the value a request will carry for a setting. A
// per-query setting overrides the one set on the connection.
func (h *httpConnect) requestSetting(options *QueryOptions, name string) string {
	if options != nil {
		if v, ok := options.settings[name]; ok {
			if cv, ok := v.(CustomSetting); ok {
				return cv.Value
			}
			return fmt.Sprint(v)
		}
	}
	if h.url == nil {
		return ""
	}
	return h.url.Query().Get(name)
}

// sessionID returns the session_id a request will carry.
func (h *httpConnect) sessionID(options *QueryOptions) string {
	return h.requestSetting(options, sessionIDParamName)
}

// requestQueryID returns the query_id the server runs a request with.
// createRequest writes the per-query settings after WithQueryID, so a
// query_id setting wins over WithQueryID, which wins over the connection's.
func (h *httpConnect) requestQueryID(options *QueryOptions) string {
	if options != nil && options.queryID != "" {
		if _, ok := options.settings[queryIDParamName]; !ok {
			return options.queryID
		}
	}
	return h.requestSetting(options, queryIDParamName)
}

// setSessionQueryID gives a session query a query_id when the caller did not
// set one, so that the query can be killed if its context is cancelled.
func (h *httpConnect) setSessionQueryID(options *QueryOptions) {
	if h.requestQueryID(options) == "" && h.sessionID(options) != "" {
		options.queryID = uuid.NewString()
	}
}

// killCancelledSessionQuery stops a session query whose context was
// cancelled. Over HTTP, ClickHouse keeps running a query after the client
// goes away, and the query holds its session until it ends, so the next
// request in that session fails with SESSION_IS_LOCKED (code 373). See #2183.
//
// The KILL is sent without the session_id, since the session is the thing
// that is locked, and without a query_id, since a query_id set on the
// connection belongs to the query being killed. It is best effort: behind a
// load balancer it can reach a server that is not running the query. Its
// error is logged and not returned, so the caller still gets the context
// error.
func (h *httpConnect) killCancelledSessionQuery(ctx context.Context, options *QueryOptions) {
	if ctx.Err() == nil || options == nil || h.sessionID(options) == "" {
		return
	}
	queryID := h.requestQueryID(options)
	if queryID == "" {
		return
	}

	// The caller's context is done, so the KILL keeps its values (such as a
	// JWT) but not its cancellation, and is bounded by the dial timeout.
	killCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), h.opt.DialTimeout)
	defer cancel()

	u := *h.url
	q := u.Query()
	q.Del(sessionIDParamName)
	q.Del(queryIDParamName)
	u.RawQuery = q.Encode()

	query := fmt.Sprintf("KILL QUERY WHERE query_id = '%s' SYNC", stringQuoteReplacer.Replace(queryID))
	req, err := h.createRequest(killCtx, u.String(), strings.NewReader(query), nil, nil)
	if err != nil {
		h.logger.Warn("HTTP kill cancelled session query", slog.String("query_id", queryID), slog.Any("error", err))
		return
	}
	res, err := h.executeRequest(req)
	if err != nil {
		h.logger.Warn("HTTP kill cancelled session query", slog.String("query_id", queryID), slog.Any("error", err))
		return
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, res.Body)
}
