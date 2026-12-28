package issues

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// Test2205 checks that a server error in the middle of a QueryFormat stream
// over HTTP adds no bytes to the data and is not reported as truncated.
// See https://github.com/ClickHouse/clickhouse-go/issues/2205.
func Test2205(t *testing.T) {
	testEnv, err := clickhouse_tests.GetTestEnvironment("issues")
	require.NoError(t, err)

	for _, method := range []clickhouse.CompressionMethod{clickhouse.CompressionNone, clickhouse.CompressionLZ4} {
		t.Run(method.String(), func(t *testing.T) {
			conn, err := clickhouse_tests.GetConnection("issues", t, clickhouse.HTTP, clickhouse_tests.TestClientDefaultSettings(testEnv), nil, &clickhouse.Compression{Method: method})
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })
			if !clickhouse_tests.CheckMinServerServerVersion(conn, 25, 11, 0) {
				t.Skip("server does not send X-ClickHouse-Exception-Tag")
			}

			ctx := clickhouse.Context(context.Background(), clickhouse.WithSettings(clickhouse.Settings{
				"max_threads":               1,
				"max_block_size":            1,
				"http_response_buffer_size": 1,
			}))
			stream, err := conn.QueryFormat(ctx, "CSV", "SELECT number, throwIf(number = 2) FROM numbers(5)")
			require.NoError(t, err)
			t.Cleanup(func() { stream.Close() })

			data, err := io.ReadAll(stream)
			var exception *clickhouse.Exception
			require.ErrorAs(t, err, &exception)
			assert.Equal(t, int32(395), exception.Code)
			assert.NotContains(t, err.Error(), "exception block truncated")
			assert.Regexp(t, `^([0-9]+,0\n)*$`, string(data))
		})
	}
}
