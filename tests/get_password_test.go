package tests

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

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
		// On ClickHouse Cloud, a new connection can go to a replica that does not have the
		// user change yet.
		waitForLogin := func() {
			t.Helper()
			require.Eventually(t, func() bool { return conn.Ping(ctx) == nil }, 30*time.Second, 100*time.Millisecond)
		}

		waitForLogin()
		callsAfterConnect := calls.Load()
		requireUser()
		if protocol == clickhouse.HTTP {
			require.Greater(t, calls.Load(), callsAfterConnect, "HTTP must call GetPassword for each request")
		} else {
			require.Equal(t, callsAfterConnect, calls.Load(), "a pooled native connection must not call GetPassword")
		}

		require.NoError(t, admin.Exec(ctx, fmt.Sprintf("ALTER USER %s IDENTIFIED BY '%s'", username, second)))
		password.Store(second)

		// A failed query closes its connection, so the next query opens a new one. On HTTP,
		// the query can also fail because a replica does not have the new password yet.
		require.Error(t, conn.Exec(ctx, "SELECT throwIf(1)"))
		require.Zero(t, conn.Stats().Idle)

		callsBeforeNewConn := calls.Load()
		waitForLogin()
		requireUser()
		require.Greater(t, calls.Load(), callsBeforeNewConn, "a new connection must call GetPassword")
	})
}
