package issues

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

type stalledWriteConn struct {
	net.Conn
	server            net.Conn
	forwardFirstBlock bool
}

func (c *stalledWriteConn) Read(p []byte) (int, error) {
	return c.server.Read(p)
}

func (c *stalledWriteConn) Write(p []byte) (int, error) {
	if len(p) == 1 && p[0] == proto.ClientPing {
		return c.server.Write(p)
	}
	if c.forwardFirstBlock {
		c.forwardFirstBlock = false
		return c.server.Write(p)
	}
	return c.Conn.Write(p)
}

func TestIssue2419(t *testing.T) {
	env, err := GetIssuesTestEnvironment()
	require.NoError(t, err)
	for _, op := range []string{"Query", "QueryRow", "AsyncInsert", "Flush", "CloseOnFlush"} {
		t.Run(op, func(t *testing.T) {
			t.Parallel()
			opts := clickhouse_tests.ClientOptionsFromEnv(env, nil, false)
			opts.MaxOpenConns = 1
			var transport stalledWriteConn
			opts.DialContext = func(ctx context.Context, addr string) (net.Conn, error) {
				var conn net.Conn
				var err error
				if opts.TLS != nil {
					conn, err = (&tls.Dialer{Config: opts.TLS}).DialContext(ctx, "tcp", addr)
				} else {
					conn, err = (&net.Dialer{}).DialContext(ctx, "tcp", addr)
				}
				if err != nil || transport.Conn != nil {
					return conn, err
				}
				t.Cleanup(func() { conn.Close() })
				transport.server = conn
				transport.Conn = conn
				return &transport, nil
			}
			conn, err := clickhouse.Open(&opts)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, conn.Close()) })
			require.NoError(t, conn.Ping(t.Context()))

			const insert = "INSERT INTO FUNCTION null('s String')"
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			var batch driver.Batch
			if op == "Flush" || op == "CloseOnFlush" {
				var options []driver.PrepareBatchOption
				if op == "CloseOnFlush" {
					options = append(options, driver.WithCloseOnFlush())
				}
				batch, err = conn.PrepareBatch(ctx, insert, options...)
				require.NoError(t, err)
				require.NoError(t, batch.Append("row"))
			}

			writer, unread := net.Pipe()
			defer writer.Close()
			defer unread.Close()
			transport.Conn = writer
			transport.forwardFirstBlock = op == "CloseOnFlush"
			guard := time.AfterFunc(3*time.Second, func() { unread.Close() })
			defer guard.Stop()

			switch op {
			case "Query":
				_, err = conn.Query(ctx, "SELECT 1")
			case "QueryRow":
				err = conn.QueryRow(ctx, "SELECT 1").Err()
			case "AsyncInsert":
				err = conn.AsyncInsert(ctx, insert+" VALUES ('row')", true)
			case "Flush", "CloseOnFlush":
				err = batch.Flush()
			}
			require.ErrorIs(t, err, os.ErrDeadlineExceeded)
			require.Zero(t, conn.Stats().Open)
			if op == "CloseOnFlush" {
				require.Zero(t, batch.Rows())
			}
			_, err = unread.Read(make([]byte, 1))
			require.ErrorIs(t, err, io.EOF)
			require.NoError(t, conn.Ping(t.Context()))
		})
	}
}
