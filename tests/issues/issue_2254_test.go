package issues

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// Test2254 verifies that a doubled quote in an Enum label or in a quoted Tuple element name of a type name that the
// application writes is read as one quote, as the server reads it.
// See https://github.com/ClickHouse/clickhouse-go/issues/2254.
func Test2254(t *testing.T) {
	testEnv, err := clickhouse_tests.GetTestEnvironment("issues")
	require.NoError(t, err)

	const (
		enumType  = "Enum8('s' = 1, 'it''s' = 2, '''' = 3)"
		tupleType = "Tuple(`a``b` Int8, \"c\"\"d\" String)"
	)
	labels := []string{"s", "it's", "'"}

	for _, protocol := range []clickhouse.Protocol{clickhouse.Native, clickhouse.HTTP} {
		t.Run(fmt.Sprintf("%v", protocol), func(t *testing.T) {
			conn, err := clickhouse_tests.GetConnection("issues", t, protocol, clickhouse_tests.TestClientDefaultSettings(testEnv), nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })
			ctx := context.Background()

			tableName := fmt.Sprintf("test_2254_%v", protocol)
			require.NoError(t, conn.Exec(ctx, fmt.Sprintf(
				"CREATE TABLE %s (Id UInt8, Col1 %s, Col2 %s) Engine MergeTree() ORDER BY Id", tableName, enumType, tupleType)))
			t.Cleanup(func() {
				if err := conn.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", tableName)); err != nil {
					t.Logf("DROP TABLE %s failed: %v", tableName, err)
				}
			})

			// The application writes the type names, so the client reads them instead of the ones the server sends.
			batchCtx := clickhouse.Context(ctx, clickhouse.WithColumnNamesAndTypes([]clickhouse.ColumnNameAndType{
				{Name: "Id", Type: "UInt8"},
				{Name: "Col1", Type: enumType},
				{Name: "Col2", Type: tupleType},
			}))
			batch, err := conn.PrepareBatch(batchCtx, fmt.Sprintf("INSERT INTO %s", tableName))
			require.NoError(t, err)
			for i, label := range labels {
				require.NoError(t, batch.Append(uint8(i+1), label, map[string]any{"a`b": int8(i), "c\"d": label}))
			}
			require.NoError(t, batch.Send())

			// CAST(Col1, 'Int8') is the value the server stored for the label.
			rows, err := conn.Query(ctx, fmt.Sprintf(
				"SELECT Id, CAST(Col1, 'Int8'), Col1, tupleElement(Col2, 'a`b'), tupleElement(Col2, 'c\"d') FROM %s ORDER BY Id", tableName))
			require.NoError(t, err)
			t.Cleanup(func() { rows.Close() })
			var count int
			for rows.Next() {
				var (
					id    uint8
					value int8
					label string
					a     int8
					c     string
				)
				require.NoError(t, rows.Scan(&id, &value, &label, &a, &c))
				assert.Equal(t, int8(id), value, "value of the label %q", labels[id-1])
				assert.Equal(t, labels[id-1], label)
				assert.Equal(t, int8(id-1), a)
				assert.Equal(t, labels[id-1], c)
				count++
			}
			require.NoError(t, rows.Err())
			assert.Equal(t, len(labels), count)
		})
	}
}
