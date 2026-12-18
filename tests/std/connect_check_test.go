package std

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"

	"github.com/stretchr/testify/assert"
)

func TestStdConnCheck(t *testing.T) {
	const (
		ddl = `
		CREATE TABLE std_clickhouse_test_conn_check (
			Value String
		) Engine MergeTree() ORDER BY tuple()
		`
		dml = "INSERT INTO `std_clickhouse_test_conn_check` VALUES "
	)

	env, err := GetStdTestEnvironment()
	require.NoError(t, err)

	// The table goes into the database of this run, so that two runs on one server (two CI
	// runs on one ClickHouse Cloud service) do not drop or create the table of the other run.
	database := url.PathEscape(env.Database)
	dsns := map[clickhouse.Protocol]string{clickhouse.Native: fmt.Sprintf("clickhouse://%s:%d/%s?username=%s&password=%s", env.Host, env.Port, database, env.Username, env.Password),
		clickhouse.HTTP: fmt.Sprintf("http://%s:%d/%s?username=%s&password=%s", env.Host, env.HttpPort, database, env.Username, env.Password)}
	useSSL, err := strconv.ParseBool(clickhouse_tests.GetEnv("CLICKHOUSE_USE_SSL", "false"))
	require.NoError(t, err)
	if useSSL {
		dsns = map[clickhouse.Protocol]string{clickhouse.Native: fmt.Sprintf("clickhouse://%s:%d/%s?username=%s&password=%s&secure=true", env.Host, env.SslPort, database, env.Username, env.Password),
			clickhouse.HTTP: fmt.Sprintf("https://%s:%d/%s?username=%s&password=%s&secure=true", env.Host, env.HttpsPort, database, env.Username, env.Password)}
	}
	for name, dsn := range dsns {
		if name == clickhouse.Native && useSSL {
			//TODO: test fails over native and SSL - requires investigation
			continue
		}
		t.Run(fmt.Sprintf("%s Protocol", name), func(t *testing.T) {
			// Each run gets a new session. The server runs one query at a time in a session, so a
			// fixed name lets two runs on one server send their queries into the same session.
			connect, err := GetConnectionFromDSNWithSessionID(dsn, "conn_test_session-"+uuid.NewString())
			require.NoError(t, err)
			// We can only change the settings at the connection level.
			// If we have only one connection, we change the settings specifically for that connection.
			connect.SetMaxOpenConns(1)
			requireCurrentDatabase(t, connect, env.Database)
			_, err = connect.Exec("DROP TABLE IF EXISTS std_clickhouse_test_conn_check")
			require.NoError(t, err)
			_, err = connect.Exec(ddl)
			require.NoError(t, err)
			_, err = connect.Exec("set idle_connection_timeout=1")
			assert.NoError(t, err)
			//The time in seconds the connection needs to remain idle before TCP starts sending keepalive probes
			_, err = connect.Exec("set tcp_keep_alive_timeout=0")
			assert.NoError(t, err)

			time.Sleep(1100 * time.Millisecond)
			ctx := context.Background()
			tx, err := connect.BeginTx(ctx, nil)
			assert.NoError(t, err)

			_, err = tx.PrepareContext(ctx, dml)
			assert.NoError(t, err)
			assert.NoError(t, tx.Commit())

			_, err = connect.Exec("DROP TABLE IF EXISTS std_clickhouse_test_conn_check")
			require.NoError(t, err)
			require.NoError(t, connect.Close())
		})
	}
}
