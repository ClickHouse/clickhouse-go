package issues

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// Test1859 checks that Send and InsertFormat fail when the server rejects the
// insert after it has sent the 200 status line, which happens over HTTP with
// send_progress_in_http_headers=1.
// See https://github.com/ClickHouse/clickhouse-go/issues/1859.
func Test1859(t *testing.T) {
	testEnv, err := clickhouse_tests.GetTestEnvironment("issues")
	require.NoError(t, err)

	settings := clickhouse.Settings{
		"send_progress_in_http_headers":     1,
		"http_headers_progress_interval_ms": 0,
		"async_insert":                      0,
	}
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

				tableName := fmt.Sprintf("test_1859_%v_%v", protocol, method)
				require.NoError(t, conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (x UInt32, CONSTRAINT c CHECK x < 100) Engine MergeTree() ORDER BY tuple()", tableName)))
				t.Cleanup(func() {
					if err := conn.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", tableName)); err != nil {
						t.Logf("DROP TABLE %s failed: %v", tableName, err)
					}
				})

				batch, err := conn.PrepareBatch(clickhouse.Context(ctx, clickhouse.WithSettings(settings)), fmt.Sprintf("INSERT INTO %s", tableName))
				require.NoError(t, err)
				require.NoError(t, batch.Append(uint32(1)))
				require.NoError(t, batch.Append(uint32(200)))

				err = batch.Send()
				require.Error(t, err)
				var ex *clickhouse.Exception
				require.ErrorAs(t, err, &ex)
				assert.Equal(t, int32(469), ex.Code)

				var count uint64
				require.NoError(t, conn.QueryRow(ctx, fmt.Sprintf("SELECT count() FROM %s", tableName)).Scan(&count))
				assert.Zero(t, count)

				// InsertFormat is HTTP only.
				if protocol != clickhouse.HTTP {
					return
				}
				err = conn.InsertFormat(clickhouse.Context(ctx, clickhouse.WithSettings(settings)), "CSV",
					fmt.Sprintf("INSERT INTO %s", tableName), strings.NewReader("1\n200\n"))
				require.Error(t, err)
				var formatEx *clickhouse.Exception
				require.ErrorAs(t, err, &formatEx)
				assert.Equal(t, int32(469), formatEx.Code)
				require.NoError(t, conn.QueryRow(ctx, fmt.Sprintf("SELECT count() FROM %s", tableName)).Scan(&count))
				assert.Zero(t, count)
			})
		}
	}
}
