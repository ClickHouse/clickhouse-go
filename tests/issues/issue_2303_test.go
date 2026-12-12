package issues

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// Test2303 checks that DateNamed(NanoSeconds) of a time in a zone with no name
// fails for a time that DateTime64(9) cannot hold, and does not bind the
// wrapped nanosecond count, which the server reads as another time.
func Test2303(t *testing.T) {
	testEnv, err := clickhouse_tests.GetTestEnvironment("issues")
	require.NoError(t, err)
	noName := time.FixedZone("", 2*60*60)
	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := clickhouse_tests.GetConnection("issues", t, protocol, clickhouse_tests.TestClientDefaultSettings(testEnv), nil, nil)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		ctx := context.Background()

		for _, value := range []time.Time{
			time.Date(1600, 1, 1, 0, 0, 0, 0, time.UTC),
			time.Date(2600, 1, 1, 0, 0, 0, 0, time.UTC),
			time.Date(2263, 1, 1, 0, 0, 0, 0, time.UTC),
		} {
			var got string
			err := conn.QueryRow(ctx, "SELECT toString(toDateTime64(@d, 9, 'UTC'))",
				clickhouse.DateNamed("d", value.In(noName), clickhouse.NanoSeconds)).Scan(&got)
			require.ErrorContains(t, err, "outside the DateTime64(9) range", "%s gave %s", value, got)
		}

		var got string
		value := time.Date(2262, 4, 11, 23, 47, 16, 0, time.UTC)
		require.NoError(t, conn.QueryRow(ctx, "SELECT toString(toDateTime64(@d, 9, 'UTC'))",
			clickhouse.DateNamed("d", value.In(noName), clickhouse.NanoSeconds)).Scan(&got))
		require.Equal(t, "2262-04-11 23:47:16.000000000", got)
	})
}
