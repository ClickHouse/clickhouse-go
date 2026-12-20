package issues

import (
	"context"
	"crypto/tls"
	"database/sql"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
	clickhouse_std_tests "github.com/ClickHouse/clickhouse-go/v2/tests/std"
)

// Test2373 verifies that the test helpers give the Native and the HTTP connections of a
// test run different databases, so that the Native and the HTTP subtest of a test never
// use the same table. On a ClickHouse Cloud service with more than one replica, an HTTP
// request can go to another replica than the native connection, and that replica can
// still have the table of the other subtest.
// See https://github.com/ClickHouse/clickhouse-go/issues/2373.
func Test2373(t *testing.T) {
	env, err := GetIssuesTestEnvironment()
	require.NoError(t, err)
	require.Equal(t, env.Database, env.DatabaseFor(clickhouse.Native))
	require.Equal(t, env.Database+"-http", env.DatabaseFor(clickhouse.HTTP))
	useSSL, err := strconv.ParseBool(clickhouse_tests.GetEnv("CLICKHOUSE_USE_SSL", "false"))
	require.NoError(t, err)
	// GetOpenDBConnection does not read CLICKHOUSE_USE_SSL: it uses the secure port only
	// when it gets a TLS config. GetDSNConnection gets useSSL as an argument, and the other
	// helpers read the variable themselves.
	var tlsConfig *tls.Config
	if useSSL {
		tlsConfig = &tls.Config{}
	}
	ctx := context.Background()

	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		want := env.DatabaseFor(protocol)

		t.Run("GetConnection", func(t *testing.T) {
			conn, err := clickhouse_tests.GetConnection(testSet, t, protocol, nil, nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })
			var got string
			require.NoError(t, conn.QueryRow(ctx, "SELECT currentDatabase()").Scan(&got))
			assert.Equal(t, want, got)
		})
		if protocol == clickhouse.HTTP {
			t.Run("GetConnectionHTTP", func(t *testing.T) {
				conn, err := clickhouse_tests.GetConnectionHTTP(testSet, "", nil, nil, nil)
				require.NoError(t, err)
				t.Cleanup(func() { conn.Close() })
				var got string
				require.NoError(t, conn.QueryRow(ctx, "SELECT currentDatabase()").Scan(&got))
				assert.Equal(t, want, got)
			})
		}
		t.Run("ClientOptionsFromEnv", func(t *testing.T) {
			opts := clickhouse_tests.ClientOptionsFromEnv(env, nil, protocol == clickhouse.HTTP)
			db := clickhouse.OpenDB(&opts)
			t.Cleanup(func() { db.Close() })
			assertCurrentDatabase2373(t, db, want)
		})
		t.Run("GetDSNConnection", func(t *testing.T) {
			db, err := clickhouse_std_tests.GetDSNConnection(testSet, protocol, useSSL, nil)
			require.NoError(t, err)
			t.Cleanup(func() { db.Close() })
			assertCurrentDatabase2373(t, db, want)
		})
		t.Run("GetOpenDBConnection", func(t *testing.T) {
			db, err := clickhouse_std_tests.GetOpenDBConnection(testSet, protocol, nil, tlsConfig, nil)
			require.NoError(t, err)
			t.Cleanup(func() { db.Close() })
			assertCurrentDatabase2373(t, db, want)
		})
	})
}

func assertCurrentDatabase2373(t *testing.T, db *sql.DB, want string) {
	t.Helper()
	var got string
	require.NoError(t, db.QueryRowContext(context.Background(), "SELECT currentDatabase()").Scan(&got))
	assert.Equal(t, want, got)
}
