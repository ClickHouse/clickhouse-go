package clickhouse

import (
	"context"
	"database/sql/driver"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"syscall"
	"testing"
	"time"

	chproto "github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/ext"
	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

type scriptedNetConn struct {
	net.Conn
	writeFn func([]byte) (int, error)
	readFn  func([]byte) (int, error)
}

func (c *scriptedNetConn) Write(b []byte) (int, error) {
	if c.writeFn != nil {
		return c.writeFn(b)
	}
	return c.Conn.Write(b)
}

func (c *scriptedNetConn) Read(b []byte) (int, error) {
	if c.readFn != nil {
		return c.readFn(b)
	}
	return c.Conn.Read(b)
}

func newStdTestConnect(nc net.Conn) *connect {
	c := createMockConnect(&mockNetConn{})
	c.conn = nc
	c.reader = chproto.NewReader(nc)
	c.connectedAt = time.Now()
	c.opt = &Options{ConnMaxLifetime: time.Hour}
	c.compression = CompressionNone
	return c
}

func TestStdDriver_NativeWriteBoundary(t *testing.T) {
	ctx := context.Background()
	writeErr := &net.OpError{Op: "write", Net: "tcp", Err: syscall.EPIPE}
	readErr := &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
	table, err := ext.NewTable("external", ext.Column("n", "UInt64"))
	require.NoError(t, err)
	require.NoError(t, table.Append(uint64(13)))

	for _, tc := range []struct {
		name string
		ctx  context.Context
		conn net.Conn
		want error
	}{
		{"first write fails", ctx, &mockNetConn{writeErr: writeErr}, driver.ErrBadConn},
		{"partial write", Context(ctx, WithExternalTable(table)), &scriptedNetConn{
			Conn: &mockNetConn{},
			writeFn: func([]byte) (int, error) {
				return 8, writeErr
			},
		}, writeErr},
		{"read fails after write", ctx, &mockNetConn{readErr: readErr}, readErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := newStdTestConnect(tc.conn)
			conn.maxCompressionBuffer = 1
			std := &stdDriver{conn: conn, logger: newNoopLogger()}
			_, err := std.ExecContext(tc.ctx, "INSERT INTO t SELECT 1", nil)
			require.ErrorIs(t, err, tc.want)
			if tc.want != driver.ErrBadConn {
				require.ErrorIs(t, conn.healthCheck(), ErrConnectionClosed)
			}
		})
	}
}

func TestStdDriver_CommitPartialBlockWrite(t *testing.T) {
	writeErr := &net.OpError{Op: "write", Net: "tcp", Err: syscall.EPIPE}
	conn := newStdTestConnect(&scriptedNetConn{
		Conn: &mockNetConn{},
		writeFn: func([]byte) (int, error) {
			return 8, writeErr
		},
	})
	conn.maxCompressionBuffer = 1

	block := proto.NewBlock()
	require.NoError(t, block.AddColumn("n", "UInt64"))
	require.NoError(t, block.Append(uint64(13)))
	b := &batch{
		ctx:         context.Background(),
		conn:        conn,
		block:       block,
		connRelease: func(*connect, error) {},
	}
	std := &stdDriver{conn: conn, commit: b.Send, logger: newNoopLogger()}

	err := std.Commit()
	require.ErrorIs(t, err, writeErr)
	require.NotErrorIs(t, err, driver.ErrBadConn)
	require.ErrorIs(t, conn.healthCheck(), ErrConnectionClosed)
}

func newStdTestHTTPConnect(t *testing.T, opt *Options) *httpConnect {
	t.Helper()
	rt, err := createHTTPRoundTripper(opt)
	require.NoError(t, err)

	compPool, err := createCompressionPool(&Compression{Method: CompressionNone})
	require.NoError(t, err)

	u, err := url.Parse("http://" + opt.Addr[0] + "/?default_format=Native")
	require.NoError(t, err)

	return &httpConnect{
		id:              1,
		connectedAt:     time.Now(),
		logger:          newNoopLogger(),
		opt:             opt,
		url:             u,
		client:          &http.Client{Transport: rt},
		compression:     CompressionNone,
		compressionPool: compPool,
		handshake:       proto.ServerHandshake{Timezone: time.UTC},
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestStdDriver_HTTPWriteBoundary(t *testing.T) {
	ctx := context.Background()

	t.Run("dial error before send returns ErrBadConn", func(t *testing.T) {
		dialErr := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		h := newStdTestHTTPConnect(t, &Options{
			Addr: []string{"127.0.0.1:1"},
			DialContext: func(context.Context, string) (net.Conn, error) {
				return nil, dialErr
			},
		})
		std := &stdDriver{conn: h, logger: newNoopLogger()}

		_, err := std.ExecContext(ctx, "SELECT 1", nil)
		require.ErrorIs(t, err, driver.ErrBadConn)
	})

	t.Run("proxyconnect error before send returns ErrBadConn", func(t *testing.T) {
		proxyErr := &net.OpError{Op: "proxyconnect", Net: "tcp", Err: syscall.ECONNREFUSED}
		h := newStdTestHTTPConnect(t, &Options{
			Addr: []string{"127.0.0.1:8123"},
			TransportFunc: func(*http.Transport) (http.RoundTripper, error) {
				return roundTripFunc(func(*http.Request) (*http.Response, error) {
					return nil, proxyErr
				}), nil
			},
		})
		std := &stdDriver{conn: h, logger: newNoopLogger()}

		_, err := std.ExecContext(ctx, "SELECT 1", nil)
		require.ErrorIs(t, err, driver.ErrBadConn)
	})

	t.Run("read reset after request written returns original error", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		addr := strings.TrimPrefix(srv.URL, "http://")
		readErr := &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
		h := newStdTestHTTPConnect(t, &Options{
			Addr: []string{addr},
			DialContext: func(ctx context.Context, a string) (net.Conn, error) {
				raw, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", a)
				if err != nil {
					return nil, err
				}
				return &scriptedNetConn{
					Conn: raw,
					readFn: func(p []byte) (int, error) {
						if n, err := raw.Read(p); n == 0 {
							return n, err
						}
						return 0, readErr
					},
				}, nil
			},
		})
		std := &stdDriver{conn: h, logger: newNoopLogger()}

		_, err := std.ExecContext(ctx, "INSERT INTO t SELECT 1", nil)
		require.ErrorIs(t, err, readErr)
	})
}
