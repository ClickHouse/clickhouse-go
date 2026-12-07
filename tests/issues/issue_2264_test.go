package issues

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// TestIssue2264 covers a JSON table whose typed path is written with quoted
// parts. ClickHouse reads `a`.`b`, `a`.b and a.`b` as the single path a.b, so an
// insert of {"a":{"b":5}} has to reach that path. The client kept the inner
// backticks, took a.b for a dynamic path, and the server answered with code 117:
// a typed path was stored as a dynamic one.
func TestIssue2264(t *testing.T) {
	env, err := GetIssuesTestEnvironment()
	require.NoError(t, err)
	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		settings := clickhouse.Settings{
			"allow_experimental_json_type": 1,
		}
		opts := clickhouse_tests.ClientOptionsFromEnv(env, settings, protocol == clickhouse.HTTP)
		opts.MaxOpenConns, opts.MaxIdleConns = 1, 1

		conn, err := clickhouse.Open(&opts)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })

		for _, typeName := range []string{
			"JSON(`a`.`b` Int64)",
			"JSON(`a`.b Int64)",
			"JSON(a.`b` Int64)",
		} {
			if !checkIssue2264(t, conn, typeName) {
				return
			}
		}
	})
}

// checkIssue2264 returns false when the server does not accept a JSON type name
// with typed paths, so an older server skips the case instead of failing it.
func checkIssue2264(t *testing.T, conn clickhouse.Conn, typeName string) bool {
	t.Helper()

	ctx := context.Background()
	const table = "issue_2264"
	ddl := "CREATE OR REPLACE TABLE " + table + " (j " + typeName + ") ENGINE = MergeTree ORDER BY tuple()"

	if err := conn.Exec(ctx, ddl); err != nil {
		t.Logf("server does not accept %s: %v", typeName, err)
		return false
	}

	batch, err := conn.PrepareBatch(ctx, "INSERT INTO "+table)
	require.NoError(t, err, typeName)
	require.NoError(t, batch.Append(map[string]any{"a": map[string]any{"b": int64(5)}}), typeName)
	require.NoError(t, batch.Send(), typeName)

	var got int64
	require.NoError(t, conn.QueryRow(ctx, "SELECT j.a.b FROM "+table).Scan(&got), typeName)
	require.Equal(t, int64(5), got, typeName)

	return true
}
