package tests

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
)

// TestGetPasswordRotation changes the password of a user while a client is open.
func TestGetPasswordRotation(t *testing.T) {
	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		env, err := GetTestEnvironment(testSet)
		require.NoError(t, err)
		ctx := context.Background()

		admin, err := GetConnectionTCP(testSet, nil, nil, nil)
		require.NoError(t, err)
		t.Cleanup(func() { admin.Close() })

		username := fmt.Sprintf("get_password_user_%s", RandAsciiString(6))
		first := RandAsciiString(10) + "1#"
		second := RandAsciiString(10) + "2@:/"
		require.NoError(t, admin.Exec(ctx, fmt.Sprintf("CREATE USER %s IDENTIFIED BY '%s'", username, first)))
		t.Cleanup(func() {
			if err := admin.Exec(ctx, fmt.Sprintf("DROP USER IF EXISTS %s", username)); err != nil {
				t.Logf("DROP USER %s failed: %v", username, err)
			}
		})

		var (
			password atomic.Value
			calls    atomic.Int64
		)
		password.Store(first)

		opts := ClientOptionsFromEnv(env, nil, protocol == clickhouse.HTTP)
		opts.Auth.Database = ""
		opts.Auth.Username = username
		opts.Auth.Password = ""
		opts.GetPassword = func(context.Context) (string, error) {
			calls.Add(1)
			return password.Load().(string), nil
		}
		conn, err := clickhouse.Open(&opts)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })

		requireUser := func() {
			t.Helper()
			var user string
			require.NoError(t, conn.QueryRow(ctx, "SELECT currentUser()").Scan(&user))
			require.Equal(t, username, user)
		}

		requireUser()
		callsAfterConnect := calls.Load()
		requireUser()
		if protocol == clickhouse.HTTP {
			require.Greater(t, calls.Load(), callsAfterConnect, "HTTP must call GetPassword for each request")
		} else {
			require.Equal(t, int64(1), calls.Load(), "a pooled native connection must not call GetPassword")
		}

		require.NoError(t, admin.Exec(ctx, fmt.Sprintf("ALTER USER %s IDENTIFIED BY '%s'", username, second)))
		password.Store(second)

		// Hold the pooled connection, so the next query opens a new one. Each SELECT returns
		// its own block, and together they do not fit in the block buffer of the client.
		rows, err := conn.Query(ctx, "SELECT 1"+strings.Repeat(" UNION ALL SELECT 1", 19))
		require.NoError(t, err)
		t.Cleanup(func() { rows.Close() })
		require.True(t, rows.Next())

		callsBeforeNewConn := calls.Load()
		requireUser()
		require.Greater(t, calls.Load(), callsBeforeNewConn, "a new connection must call GetPassword")
	})
}
