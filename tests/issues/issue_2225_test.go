package issues

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// TestIssue2225 checks that Batch.Column(i).Append of maps, structs and
// chcol.JSON into a Nullable(JSON) column inserts one row per element.
func TestIssue2225(t *testing.T) {
	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := clickhouse_tests.GetConnection(testSet, t, protocol, clickhouse.Settings{
			"allow_experimental_json_type": 1,
		}, nil, nil)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		if !clickhouse_tests.CheckMinServerServerVersion(conn, 24, 8, 0) {
			t.Skip("JSON requires ClickHouse 24.8")
		}

		ctx := context.Background()
		require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS test_issue_2225"))
		require.NoError(t, conn.Exec(ctx, "CREATE TABLE test_issue_2225 (c Nullable(JSON), n UInt8) ENGINE = MergeTree ORDER BY tuple()"))
		t.Cleanup(func() { conn.Exec(ctx, "DROP TABLE IF EXISTS test_issue_2225") })

		type doc struct {
			A int64 `json:"a"`
		}
		obj := map[string]any{"a": int64(13)}
		d := &doc{A: 13}
		cj := chcol.NewJSON()
		cj.SetValueAtPath("a", int64(13))

		for name, rows := range map[string]any{
			"[]map[string]any": []map[string]any{obj, nil},
			"[]*struct":        []*doc{d, nil},
			"[]*chcol.JSON":    []*chcol.JSON{cj, nil},
			"[]any":            []any{obj, nil},
		} {
			t.Run(name, func(t *testing.T) {
				require.NoError(t, conn.Exec(ctx, "TRUNCATE TABLE test_issue_2225"))
				batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_issue_2225")
				require.NoError(t, err)
				require.NoError(t, batch.Column(0).Append(rows))
				require.NoError(t, batch.Column(1).Append([]uint8{1, 2}))
				require.NoError(t, batch.Send())

				var count, nulls uint64
				var docs []string
				require.NoError(t, conn.QueryRow(ctx, "SELECT count(), countIf(c IS NULL), groupArray(toString(c)) FROM test_issue_2225").Scan(&count, &nulls, &docs))
				require.Equal(t, uint64(2), count)
				require.Equal(t, uint64(1), nulls)
				require.Equal(t, []string{`{"a":13}`}, docs)
			})
		}
	})
}
