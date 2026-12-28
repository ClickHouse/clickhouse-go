package issues

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// Test2230 checks that a Variant type given with its members out of sorted order,
// such as through WithColumnNamesAndTypes over HTTP, writes each value under the member
// the server numbers it as, rather than the member at the same position in the type text.
func Test2230(t *testing.T) {
	testEnv, err := clickhouse_tests.GetTestEnvironment("issues")
	require.NoError(t, err)

	for _, protocol := range []clickhouse.Protocol{clickhouse.Native, clickhouse.HTTP} {
		t.Run(fmt.Sprintf("%v", protocol), func(t *testing.T) {
			settings := clickhouse_tests.TestClientDefaultSettings(testEnv)
			settings["allow_experimental_variant_type"] = true
			settings["allow_suspicious_variant_types"] = true
			conn, err := clickhouse_tests.GetConnection("issues", t, protocol, settings, nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })

			if !clickhouse_tests.CheckMinServerServerVersion(conn, 24, 4, 0) {
				t.Skip("unsupported clickhouse version for Variant type")
			}

			ctx := context.Background()
			const ddl = `
				CREATE TABLE IF NOT EXISTS issue_2230 (
					  id UInt8
					, c Variant(Int64, Float64)
				) Engine = MergeTree() ORDER BY id
			`
			require.NoError(t, conn.Exec(ctx, ddl))
			t.Cleanup(func() {
				require.NoError(t, conn.Exec(context.Background(), "DROP TABLE IF EXISTS issue_2230"))
			})

			insertCtx := clickhouse.Context(ctx, clickhouse.WithColumnNamesAndTypes([]clickhouse.ColumnNameAndType{
				{Name: "id", Type: "UInt8"},
				{Name: "c", Type: "Variant(Int64, Float64)"},
			}))
			batch, err := conn.PrepareBatch(insertCtx, "INSERT INTO issue_2230 (id, c)")
			require.NoError(t, err)

			require.NoError(t, batch.Append(uint8(1), clickhouse.NewVariantWithType(int64(7), "Int64")))
			require.NoError(t, batch.Append(uint8(2), clickhouse.NewVariantWithType(float64(2.5), "Float64")))
			require.NoError(t, batch.Send())

			rows, err := conn.Query(ctx, "SELECT c FROM issue_2230 ORDER BY id")
			require.NoError(t, err)

			var row clickhouse.Variant

			require.True(t, rows.Next())
			require.NoError(t, rows.Scan(&row))
			require.Equal(t, int64(7), row.Any())
			require.Equal(t, "Int64", row.Type())

			require.True(t, rows.Next())
			require.NoError(t, rows.Scan(&row))
			require.Equal(t, float64(2.5), row.Any())
			require.Equal(t, "Float64", row.Type())

			require.False(t, rows.Next())
			require.NoError(t, rows.Close())
			require.NoError(t, rows.Err())
		})
	}
}
