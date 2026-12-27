package issues

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

type failingWriteConn struct {
	net.Conn
	writeErr error
	failNext atomic.Bool
	closes   atomic.Int32
}

func (c *failingWriteConn) Write(p []byte) (int, error) {
	if c.failNext.CompareAndSwap(true, false) {
		return 0, c.writeErr
	}
	return c.Conn.Write(p)
}

func (c *failingWriteConn) Close() error {
	c.closes.Add(1)
	return c.Conn.Close()
}

// https://github.com/ClickHouse/clickhouse-go/issues/2350
func Test2350(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"broken pipe", syscall.EPIPE},
		{"EOF", io.EOF},
		{"network timeout", &net.OpError{Op: "write", Net: "tcp", Err: os.ErrDeadlineExceeded}},
		{"other write error", errors.New("test write failure")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var first *failingWriteConn
			conn, err := clickhouse_tests.GetConnectionTCPWithOptions(testSet, nil, nil, nil, func(opts *clickhouse.Options) {
				opts.MaxOpenConns = 1
				opts.MaxIdleConns = 1
				dialer := &net.Dialer{Timeout: opts.DialTimeout}
				opts.DialContext = func(ctx context.Context, addr string) (net.Conn, error) {
					var transport net.Conn
					var err error
					if opts.TLS != nil {
						transport, err = (&tls.Dialer{NetDialer: dialer, Config: opts.TLS}).DialContext(ctx, "tcp", addr)
					} else {
						transport, err = dialer.DialContext(ctx, "tcp", addr)
					}
					if err != nil || first != nil {
						return transport, err
					}
					first = &failingWriteConn{Conn: transport, writeErr: tc.err}
					t.Cleanup(func() { _ = transport.Close() })
					return first, nil
				}
			})
			require.NoError(t, err)
			clickhouse_tests.CleanupNativeConn(t, conn)
			ctx := context.Background()
			require.NoError(t, conn.Ping(ctx))
			require.NotNil(t, first)

			first.failNext.Store(true)
			err = conn.Exec(ctx, "SELECT 1")
			require.ErrorIs(t, err, tc.err)
			require.ErrorContains(t, err, "send data:")
			require.Equal(t, int32(1), first.closes.Load(), "failed connection's transport must be closed before Exec returns")

			require.NoError(t, conn.Exec(ctx, "SELECT 1"), "pool must open a usable replacement")
			require.Equal(t, int32(1), first.closes.Load(), "discarded transport must not be closed twice")
		})
	}
}
