package issues

import (
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// Test2325 checks that Query, QueryRow, and QueryFormat return *clickhouse.Exception
// when a query fails after progress headers caused the server to send 200 OK
// with X-ClickHouse-Exception-Code.
// See https://github.com/ClickHouse/clickhouse-go/issues/2325.
func Test2325(t *testing.T) {
	testEnv, err := clickhouse_tests.GetTestEnvironment("issues")
	require.NoError(t, err)

	const query = "SELECT count() FROM numbers(1000000) WHERE throwIf(number = 500000) = 0"

	for _, method := range []clickhouse.CompressionMethod{
		clickhouse.CompressionNone,
		clickhouse.CompressionLZ4,
		clickhouse.CompressionGZIP,
	} {
		for _, waitEnd := range []int{0, 1} {
			t.Run(fmt.Sprintf("%v/wait_end_of_query=%d", method, waitEnd), func(t *testing.T) {
				conn, err := clickhouse_tests.GetConnection("issues", t, clickhouse.HTTP,
					clickhouse_tests.TestClientDefaultSettings(testEnv), nil, &clickhouse.Compression{Method: method})
				require.NoError(t, err)
				t.Cleanup(func() { conn.Close() })

				ctx := clickhouse.Context(context.Background(), clickhouse.WithSettings(clickhouse.Settings{
					"send_progress_in_http_headers":     1,
					"http_headers_progress_interval_ms": 0,
					"wait_end_of_query":                 waitEnd,
				}))

				var n uint64
				err = conn.QueryRow(ctx, query).Scan(&n)
				require.Error(t, err)
				var ex *clickhouse.Exception
				require.ErrorAs(t, err, &ex)
				assert.Equal(t, int32(395), ex.Code)

				rows, err := conn.Query(ctx, query)
				if err == nil {
					for rows.Next() {
					}
					err = rows.Err()
					_ = rows.Close()
				}
				require.Error(t, err)
				ex = nil
				require.ErrorAs(t, err, &ex)
				assert.Equal(t, int32(395), ex.Code)

				rc, err := conn.QueryFormat(ctx, "CSV", query)
				if err == nil {
					_, err = io.ReadAll(rc)
					_ = rc.Close()
				}
				require.Error(t, err)
				ex = nil
				require.ErrorAs(t, err, &ex)
				assert.Equal(t, int32(395), ex.Code)
			})
		}
	}
}
