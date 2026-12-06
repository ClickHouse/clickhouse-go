package issues

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// TestIssue2202 checks that the TCP connection is closed when opening a native
// connection fails after it is established (here: an unknown user).
func TestIssue2202(t *testing.T) {
	env, err := GetIssuesTestEnvironment()
	require.NoError(t, err)
	opts := clickhouse_tests.ClientOptionsFromEnv(env, clickhouse.Settings{}, false)
	opts.Auth.Username = "no_such_user_2202"
	opts.Auth.Password = "wrong"
	opts.MaxOpenConns, opts.MaxIdleConns = 1, 0

	var dialed []net.Conn
	opts.DialContext = func(ctx context.Context, addr string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		if err == nil {
			dialed = append(dialed, c)
		}
		return c, err
	}

	conn, err := clickhouse.Open(&opts)
	if err == nil {
		defer conn.Close()
		err = conn.Ping(context.Background())
	}
	require.Error(t, err)
	require.NotEmpty(t, dialed)
	for _, c := range dialed {
		_, err := c.Write([]byte{0})
		require.True(t, errors.Is(err, net.ErrClosed), "connection left open, write error: %v", err)
	}
}
