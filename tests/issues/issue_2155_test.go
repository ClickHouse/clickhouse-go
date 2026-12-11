package issues

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// Test2155 checks that Send fails when the block does not encode, and that the
// pool can still insert afterwards.
// See https://github.com/ClickHouse/clickhouse-go/issues/2155.
func Test2155(t *testing.T) {
	testEnv, err := clickhouse_tests.GetTestEnvironment("issues")
	require.NoError(t, err)

	for _, protocol := range []clickhouse.Protocol{clickhouse.Native, clickhouse.HTTP} {
		for _, method := range []clickhouse.CompressionMethod{clickhouse.CompressionNone, clickhouse.CompressionLZ4, clickhouse.CompressionGZIP} {
			if protocol == clickhouse.Native && method == clickhouse.CompressionGZIP {
				continue
			}
			t.Run(fmt.Sprintf("%v/%v", protocol, method), func(t *testing.T) {
				conn, err := clickhouse_tests.GetConnection("issues", t, protocol, clickhouse_tests.TestClientDefaultSettings(testEnv), nil, &clickhouse.Compression{Method: method})
				require.NoError(t, err)
				t.Cleanup(func() { conn.Close() })
				ctx := context.Background()

				tableName := fmt.Sprintf("test_2155_%v_%v", protocol, method)
				require.NoError(t, conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (a UInt32, b String) Engine MergeTree() ORDER BY tuple()", tableName)))
				t.Cleanup(func() {
					if err := conn.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", tableName)); err != nil {
						t.Logf("DROP TABLE %s failed: %v", tableName, err)
					}
				})

				batch, err := conn.PrepareBatch(ctx, fmt.Sprintf("INSERT INTO %s", tableName))
				require.NoError(t, err)
				require.NoError(t, batch.Column(0).Append([]uint32{1, 2, 3}))
				require.NoError(t, batch.Column(1).Append([]string{"a", "b"}))
				err = batch.Send()
				require.Error(t, err)
				var blockErr *proto.BlockError
				require.ErrorAs(t, err, &blockErr)

				batch, err = conn.PrepareBatch(ctx, fmt.Sprintf("INSERT INTO %s", tableName))
				require.NoError(t, err)
				require.NoError(t, batch.Append(uint32(1), "a"))
				require.NoError(t, batch.Send())

				var count uint64
				require.NoError(t, conn.QueryRow(ctx, fmt.Sprintf("SELECT count() FROM %s", tableName)).Scan(&count))
				assert.Equal(t, uint64(1), count)
			})
		}
	}
}
