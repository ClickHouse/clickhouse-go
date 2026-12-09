package clickhouse

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// serveHTTPSlowQuery answers the server-info handshake, holds every request
// whose body contains "sleep" until the client goes away, and answers every
// other request with an empty body. It records each request.
func serveHTTPSlowQuery(t *testing.T) (*httptest.Server, func() []capturedHTTPQuery) {
	t.Helper()
	var mu sync.Mutex
	var got []capturedHTTPQuery
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		mu.Lock()
		got = append(got, capturedHTTPQuery{body: string(raw), query: r.URL.Query()})
		mu.Unlock()

		switch {
		case strings.Contains(string(raw), "displayName()"):
			body, err := encodeNativeHello("UTC")
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			_, _ = w.Write(body)
		case strings.Contains(string(raw), "sleep"):
			<-r.Context().Done()
		}
	}))
	t.Cleanup(srv.Close)
	return srv, func() []capturedHTTPQuery {
		mu.Lock()
		defer mu.Unlock()
		return append([]capturedHTTPQuery(nil), got...)
	}
}

func openHTTPConn(t *testing.T, addr string, settings Settings) driver.Conn {
	t.Helper()
	conn, err := Open(&Options{
		Addr:         []string{addr},
		Protocol:     HTTP,
		MaxOpenConns: 1,
		MaxIdleConns: 1,
		DialTimeout:  5 * time.Second,
		Settings:     settings,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return conn
}

func findRequests(got []capturedHTTPQuery, part string) []capturedHTTPQuery {
	var found []capturedHTTPQuery
	for _, c := range got {
		if strings.Contains(c.body, part) {
			found = append(found, c)
		}
	}
	return found
}

// TestHTTPCancelledSessionQueryIsKilled checks the fix for #2183: when the
// context of a session query is cancelled, the client kills the query with a
// request that has no session_id, so the session is not left locked.
func TestHTTPCancelledSessionQueryIsKilled(t *testing.T) {
	run := map[string]func(ctx context.Context, conn driver.Conn) error{
		"exec": func(ctx context.Context, conn driver.Conn) error {
			return conn.Exec(ctx, "SELECT sleep(3)")
		},
		"query": func(ctx context.Context, conn driver.Conn) error {
			rows, err := conn.Query(ctx, "SELECT sleep(3)")
			if err == nil {
				return rows.Close()
			}
			return err
		},
	}
	for name, fn := range run {
		t.Run(name, func(t *testing.T) {
			srv, got := serveHTTPSlowQuery(t)
			conn := openHTTPConn(t, srv.Listener.Addr().String(), Settings{"session_id": "s-2183"})

			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			err := fn(ctx, conn)
			require.Error(t, err)
			require.True(t, errors.Is(err, context.DeadlineExceeded), "the caller gets the context error, got %v", err)

			slow := findRequests(got(), "sleep")
			require.Len(t, slow, 1)
			queryID := slow[0].query.Get("query_id")
			require.NotEmpty(t, queryID, "a session query gets a query_id so it can be killed")
			require.Equal(t, "s-2183", slow[0].query.Get("session_id"))

			kill := findRequests(got(), "KILL QUERY")
			require.Len(t, kill, 1)
			require.Equal(t, "KILL QUERY WHERE query_id = '"+queryID+"' SYNC", kill[0].body)
			require.Empty(t, kill[0].query.Get("session_id"), "the KILL must not wait for the locked session")
		})
	}
}

func TestHTTPCancelledSessionQueryKeepsCallerQueryID(t *testing.T) {
	srv, got := serveHTTPSlowQuery(t)
	conn := openHTTPConn(t, srv.Listener.Addr().String(), nil)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	ctx = Context(ctx, WithQueryID("it's-mine"), WithSettings(Settings{"session_id": "s-2183"}))
	require.Error(t, conn.Exec(ctx, "SELECT sleep(3)"))

	slow := findRequests(got(), "sleep")
	require.Len(t, slow, 1)
	require.Equal(t, "it's-mine", slow[0].query.Get("query_id"))

	kill := findRequests(got(), "KILL QUERY")
	require.Len(t, kill, 1)
	require.Equal(t, `KILL QUERY WHERE query_id = 'it\'s-mine' SYNC`, kill[0].body)
	require.Empty(t, kill[0].query.Get("session_id"))
}

func TestHTTPCancelledQueryWithoutSessionIsNotKilled(t *testing.T) {
	srv, got := serveHTTPSlowQuery(t)
	conn := openHTTPConn(t, srv.Listener.Addr().String(), nil)

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	require.Error(t, conn.Exec(ctx, "SELECT sleep(3)"))

	slow := findRequests(got(), "sleep")
	require.Len(t, slow, 1)
	require.Empty(t, slow[0].query.Get("query_id"), "no query_id is added without a session")
	require.Empty(t, findRequests(got(), "KILL QUERY"))
}
