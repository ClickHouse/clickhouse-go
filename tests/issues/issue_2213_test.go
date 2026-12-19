package issues

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// TestIssue2213 checks that a JSON typed path whose name starts with SKIP is
// read as a typed path.
func TestIssue2213(t *testing.T) {
	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := clickhouse_tests.GetConnection(testSet, t, protocol, clickhouse.Settings{
			"allow_experimental_json_type":                                      1,
			"output_format_native_use_flattened_dynamic_and_json_serialization": 1,
		}, nil, nil)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		if !clickhouse_tests.CheckMinServerServerVersion(conn, 25, 6, 0) {
			t.Skip("flattened JSON serialization requires ClickHouse 25.6")
		}

		var j chcol.JSON
		require.NoError(t, conn.QueryRow(context.Background(),
			`SELECT '{"SKIPPED": 7, "b": 1}'::JSON(SKIPPED UInt32)`).Scan(&j))
		v, ok := j.ValueAtPath("SKIPPED")
		require.True(t, ok)
		require.EqualValues(t, 7, v)
	})
}
