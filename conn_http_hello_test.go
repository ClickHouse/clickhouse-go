package clickhouse

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	chproto "github.com/ClickHouse/ch-go/proto"

	"github.com/ClickHouse/clickhouse-go/v2/ext"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

// helloQuery is the internal server-info statement. A request is the handshake
// when its body carries this text, including a multipart body.
const helloQuery = "SELECT displayName(), version(), revision(), serverTimezone(), toUInt8(getSetting('readonly'))"

type capturedHTTPQuery struct {
	body  string
	query url.Values
}

// serveHTTPHello records every request. The handshake is answered with a Native
// block whose timezone follows the session_timezone query parameter. The real
// serverTimezone() does not, but the mock does so that a leaked setting stays
// visible. Any other statement is answered as CSV.
func serveHTTPHello(t *testing.T) (*httptest.Server, *[]capturedHTTPQuery) {
	t.Helper()
	var mu sync.Mutex
	got := make([]capturedHTTPQuery, 0, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		q := r.URL.Query()
		mu.Lock()
		got = append(got, capturedHTTPQuery{body: string(raw), query: q})
		mu.Unlock()

		if strings.Contains(string(raw), "displayName()") {
			tz := q.Get("session_timezone")
			if tz == "" {
				tz = "UTC"
			}
			body, err := encodeNativeHello(tz)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			_, _ = w.Write(body)
			return
		}
		_, _ = io.WriteString(w, "1\n")
	}))
	t.Cleanup(srv.Close)
	return srv, &got
}

func encodeNativeHello(tz string) ([]byte, error) {
	block := proto.NewBlock()
	for _, col := range []struct {
		name string
		typ  column.Type
	}{
		{"displayName()", column.Type("String")},
		{"version()", column.Type("String")},
		{"revision()", column.Type("UInt32")},
		{"serverTimezone()", column.Type("String")},
		{"toUInt8(getSetting('readonly'))", column.Type("UInt8")},
	} {
		if err := block.AddColumn(col.name, col.typ); err != nil {
			return nil, err
		}
	}
	if err := block.Append("test", "26.9.1.1", uint32(1), tz, uint8(0)); err != nil {
		return nil, err
	}
	var buf chproto.Buffer
	if err := block.Encode(&buf, uint64(ClientTCPProtocolVersion)); err != nil {
		return nil, err
	}
	return append([]byte(nil), buf.Buf...), nil
}

func openHTTP(t *testing.T, addr string, settings Settings) driverConn {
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
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// driverConn is the concrete conn returned by Open. Tests use the public API.
type driverConn interface {
	QueryFormat(ctx context.Context, format string, query string, args ...any) (io.ReadCloser, error)
	ServerVersion() (*proto.ServerHandshake, error)
	Close() error
}

func TestQueryHelloIgnoresPerQueryOptions(t *testing.T) {
	srv, got := serveHTTPHello(t)
	conn := openHTTP(t, srv.Listener.Addr().String(), Settings{
		"session_timezone": "Europe/Berlin",
		"max_threads":      2,
	})

	extTable, err := ext.NewTable("ext", ext.Column("a", column.Type("String")))
	require.NoError(t, err)
	ctx := Context(context.Background(),
		WithSettings(Settings{
			"session_timezone":                                   "Asia/Tokyo",
			"client_protocol_version":                            0,
			"output_format_native_encode_types_in_binary_format": 1,
		}),
		WithQueryID("caller-query"),
		WithQuotaKey("caller-quota"),
		WithParameters(Parameters{"p": "v"}),
		WithExternalTable(extTable),
	)

	stream, err := conn.QueryFormat(ctx, "CSV", "SELECT 1")
	require.NoError(t, err)
	payload, err := io.ReadAll(stream)
	require.NoError(t, err)
	require.NoError(t, stream.Close())
	require.Equal(t, "1\n", string(payload))

	// A later call on the pooled connection, with no per-query options, must
	// see the timezone recorded from the handshake, not from the first call.
	ver, err := conn.ServerVersion()
	require.NoError(t, err)
	require.Equal(t, "Europe/Berlin", ver.Timezone.String())

	plain, err := conn.QueryFormat(context.Background(), "CSV", "SELECT 2")
	require.NoError(t, err)
	require.NoError(t, plain.Close())

	hello, user := splitHello(*got)
	require.Len(t, hello, 1, "the pooled connection handshakes once")
	require.GreaterOrEqual(t, len(user), 1)

	h := hello[0].query
	require.Equal(t, "Europe/Berlin", h.Get("session_timezone"),
		"connection-level session_timezone stays on the handshake")
	require.Equal(t, "2", h.Get("max_threads"))
	require.Equal(t, strconv.Itoa(ClientTCPProtocolVersion), h.Get("client_protocol_version"))
	require.NotContains(t, h, "output_format_native_encode_types_in_binary_format")
	require.Empty(t, h.Get("query_id"))
	require.Empty(t, h.Get("quota_key"))
	require.Empty(t, h.Get("param_p"))
	require.Empty(t, h.Get("ext_format"), "external tables are not part of the handshake")
	require.Contains(t, hello[0].body, helloQuery)

	first := user[0].query
	require.Equal(t, "Asia/Tokyo", first.Get("session_timezone"))
	require.Equal(t, "0", first.Get("client_protocol_version"))
	require.Equal(t, "1", first.Get("output_format_native_encode_types_in_binary_format"))
	require.Equal(t, "caller-query", first.Get("query_id"))
	require.Equal(t, "caller-quota", first.Get("quota_key"))
	require.Equal(t, "v", first.Get("param_p"))
	require.Equal(t, "CSV", first.Get("default_format"))
	require.Contains(t, user[0].body, "SELECT 1")

	// The follow-up call has no per-query options, so it must not repeat the
	// first call's session_timezone.
	var follow url.Values
	for _, c := range user {
		if strings.Contains(c.body, "SELECT 2") {
			follow = c.query
		}
	}
	require.NotNil(t, follow)
	require.Equal(t, "Europe/Berlin", follow.Get("session_timezone"))
	require.Empty(t, follow.Get("query_id"))
}

func TestQueryHelloNoConnSettingsUsesServerTimezone(t *testing.T) {
	srv, got := serveHTTPHello(t)
	conn := openHTTP(t, srv.Listener.Addr().String(), nil)

	ctx := Context(context.Background(),
		WithSettings(Settings{"session_timezone": "Asia/Tokyo"}))
	stream, err := conn.QueryFormat(ctx, "CSV", "SELECT 1")
	require.NoError(t, err)
	require.NoError(t, stream.Close())

	ver, err := conn.ServerVersion()
	require.NoError(t, err)
	require.Equal(t, "UTC", ver.Timezone.String())

	hello, _ := splitHello(*got)
	require.Len(t, hello, 1)
	require.Empty(t, hello[0].query.Get("session_timezone"))
}

func TestContextWithoutQueryOptionsDropsCallerOptions(t *testing.T) {
	extTable, err := ext.NewTable("ext", ext.Column("a", column.Type("String")))
	require.NoError(t, err)
	parent, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	loc := time.FixedZone("caller", 9*60*60)
	parent = Context(parent,
		WithSettings(Settings{"session_timezone": "Asia/Tokyo"}),
		WithQueryID("caller-query"),
		WithQuotaKey("caller-quota"),
		WithJWT("tok-hello"),
		WithInitialUser("caller-user"),
		WithParameters(Parameters{"p": "v"}),
		WithExternalTable(extTable),
		WithClientInfo(ClientInfo{Comment: []string{"caller"}}),
		WithUserLocation(loc),
	)

	stripped := contextWithoutQueryOptions(parent)
	opts := queryOptions(stripped)
	require.NotContains(t, opts.settings, "session_timezone")
	require.NotContains(t, opts.settings, "max_execution_time")
	require.Empty(t, opts.queryID)
	// quota_key is a query parameter and initial_user is native-protocol only.
	// Neither is an HTTP header, so the handshake must not carry them.
	require.Empty(t, opts.quotaKey)
	require.Empty(t, opts.initialUser)
	require.Empty(t, opts.parameters)
	require.Empty(t, opts.external)
	require.Nil(t, opts.userLocation)
	// The JWT is an Authorization header. The dial context is the first
	// query's context, so dropping it makes an HTTPS handshake with WithJWT
	// and no connection GetJWT go out unauthenticated.
	require.Equal(t, "tok-hello", opts.jwt)
	require.Equal(t, []string{"caller"}, opts.clientInfo.Comment)

	cancel()
	require.Error(t, stripped.Err())
}

func TestQueryHelloCarriesPerQueryJWT(t *testing.T) {
	var mu sync.Mutex
	type hit struct {
		body  string
		auth  string
		query url.Values
	}
	got := make([]hit, 0, 4)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		mu.Lock()
		got = append(got, hit{body: string(raw), auth: r.Header.Get("Authorization"), query: r.URL.Query()})
		mu.Unlock()

		if strings.Contains(string(raw), "displayName()") {
			body, err := encodeNativeHello("UTC")
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			_, _ = w.Write(body)
			return
		}
		_, _ = io.WriteString(w, "1\n")
	}))
	t.Cleanup(srv.Close)

	conn, err := Open(&Options{
		Addr:         []string{srv.Listener.Addr().String()},
		Protocol:     HTTP,
		TLS:          &tls.Config{InsecureSkipVerify: true},
		MaxOpenConns: 1,
		MaxIdleConns: 1,
		DialTimeout:  5 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	// No Options.GetJWT: the only credential is the per-query JWT. Open fills
	// an empty username with "default", so a handshake that drops the JWT
	// authenticates as that user instead of sending Authorization.
	ctx := Context(context.Background(),
		WithJWT("tok-hello"),
		WithSettings(Settings{"session_timezone": "Asia/Tokyo"}),
		WithQuotaKey("caller-quota"),
	)
	stream, err := conn.QueryFormat(ctx, "CSV", "SELECT 1")
	require.NoError(t, err)
	payload, err := io.ReadAll(stream)
	require.NoError(t, err)
	require.NoError(t, stream.Close())
	require.Equal(t, "1\n", string(payload))

	var hello, user *hit
	for i := range got {
		if strings.Contains(got[i].body, "displayName()") {
			hello = &got[i]
			continue
		}
		if strings.Contains(got[i].body, "SELECT 1") {
			user = &got[i]
		}
	}
	require.NotNil(t, hello)
	require.NotNil(t, user)
	require.Equal(t, "Bearer tok-hello", hello.auth)
	require.Empty(t, hello.query.Get("session_timezone"))
	require.Empty(t, hello.query.Get("quota_key"))
	require.Equal(t, "Bearer tok-hello", user.auth)
	require.Equal(t, "Asia/Tokyo", user.query.Get("session_timezone"))
	require.Equal(t, "caller-quota", user.query.Get("quota_key"))
}

func splitHello(got []capturedHTTPQuery) (hello, rest []capturedHTTPQuery) {
	for _, c := range got {
		if strings.Contains(c.body, "displayName()") {
			hello = append(hello, c)
			continue
		}
		rest = append(rest, c)
	}
	return hello, rest
}

// silentListener accepts connections and never answers them.
func silentListener(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		var held []net.Conn
		for {
			c, err := ln.Accept()
			if err != nil {
				for _, c := range held {
					_ = c.Close()
				}
				return
			}
			held = append(held, c)
		}
	}()
	return ln.Addr().String()
}

// An address that accepts the connection and never answers must not use up the
// time to connect to the next one, as with the native protocol.
func TestHTTPOpenFailsOverFromUnansweredAddress(t *testing.T) {
	srv, _ := serveHTTPHello(t)
	conn, err := Open(&Options{
		Protocol:         HTTP,
		Addr:             []string{silentListener(t), srv.Listener.Addr().String()},
		ConnOpenStrategy: ConnOpenInOrder,
		DialTimeout:      500 * time.Millisecond,
		ReadTimeout:      10 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	start := time.Now()
	_, err = conn.ServerVersion()
	require.NoError(t, err)
	elapsed := time.Since(start)
	require.GreaterOrEqual(t, elapsed, 400*time.Millisecond, "the silent address was not tried first")
	require.Less(t, elapsed, 3*time.Second)
}

// The same with database/sql, where the hello was only bounded by ReadTimeout.
func TestHTTPOpenDBFailsOverFromUnansweredAddress(t *testing.T) {
	srv, _ := serveHTTPHello(t)
	db := OpenDB(&Options{
		Protocol:         HTTP,
		Addr:             []string{silentListener(t), srv.Listener.Addr().String()},
		ConnOpenStrategy: ConnOpenInOrder,
		DialTimeout:      500 * time.Millisecond,
		ReadTimeout:      time.Minute,
	})
	t.Cleanup(func() { _ = db.Close() })

	start := time.Now()
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	_ = conn.Close()
	require.Less(t, time.Since(start), 3*time.Second)
}

// The caller's cancellation and deadline still stop a server hello that gets no
// answer; only acquire's own DialTimeout is replaced.
func TestHTTPOpenCallerContextStopsUnansweredHello(t *testing.T) {
	conn, err := Open(&Options{
		Protocol:    HTTP,
		Addr:        []string{silentListener(t)},
		DialTimeout: 10 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	cancelled, cancel := context.WithCancel(context.Background())
	time.AfterFunc(200*time.Millisecond, cancel)
	deadline, cancelDeadline := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancelDeadline()
	for name, ctx := range map[string]context.Context{"cancel": cancelled, "deadline": deadline} {
		start := time.Now()
		require.Error(t, conn.Ping(ctx), name)
		require.Less(t, time.Since(start), 3*time.Second, name)
	}
}

// A caller cancellation that comes after acquire's own DialTimeout has passed
// still stops dialing the remaining addresses.
func TestHTTPOpenCallerCancelAfterDialTimeoutStopsFailover(t *testing.T) {
	conn, err := Open(&Options{
		Protocol:         HTTP,
		Addr:             []string{silentListener(t), silentListener(t), silentListener(t)},
		ConnOpenStrategy: ConnOpenInOrder,
		DialTimeout:      time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(1500*time.Millisecond, cancel)
	start := time.Now()
	require.Error(t, conn.Ping(ctx))
	require.Less(t, time.Since(start), 2200*time.Millisecond)
}
