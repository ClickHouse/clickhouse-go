package issues

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// closeErrConn closes the connection and still returns an error, like
// tls.Conn.Close when it cannot send the close_notify alert.
type closeErrConn struct {
	net.Conn
	closed chan<- struct{}
}

func (c *closeErrConn) Close() error {
	defer func() {
		select {
		case c.closed <- struct{}{}:
		default:
		}
	}()
	if err := c.Conn.Close(); err != nil {
		return err
	}
	return errors.New("close notify failed")
}

// Test2398 checks that cancelling a query does not panic when closing the
// connection returns an error.
// See https://github.com/ClickHouse/clickhouse-go/issues/2398.
func Test2398(t *testing.T) {
	closed := make(chan struct{}, 1)
	conn, err := clickhouse_tests.GetConnectionTCPWithOptions(testSet, nil, nil, nil, func(o *clickhouse.Options) {
		o.BlockBufferSize = 1
		dialer := &net.Dialer{Timeout: o.DialTimeout}
		tlsConfig := o.TLS
		// DialContext replaces the driver's TLS dial, so dial TLS here.
		o.DialContext = func(ctx context.Context, addr string) (net.Conn, error) {
			var c net.Conn
			var err error
			if tlsConfig != nil {
				c, err = (&tls.Dialer{NetDialer: dialer, Config: tlsConfig}).DialContext(ctx, "tcp", addr)
			} else {
				c, err = dialer.DialContext(ctx, "tcp", addr)
			}
			if err != nil {
				return nil, err
			}
			return &closeErrConn{Conn: c, closed: closed}, nil
		}
	})
	require.NoError(t, err)
	clickhouse_tests.CleanupNativeConn(t, conn)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Small blocks let the driver fill the stream quickly.
	queryCtx := clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"max_block_size": 1000}))
	rows, err := conn.Query(queryCtx, "SELECT number FROM system.numbers")
	require.NoError(t, err)
	require.True(t, rows.Next(), "%v", rows.Err())
	// Stop reading, so that the driver fills the stream and blocks on the next block.
	time.Sleep(50 * time.Millisecond)

	cancel()
	<-closed
	// Without the fix, the query goroutine closes the stream now and the
	// blocked reader panics with "send on closed channel".
	time.Sleep(50 * time.Millisecond)
	require.ErrorIs(t, rows.Close(), context.Canceled)
}
