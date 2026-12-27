package issues

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// Test2416 verifies that a batch opens a new INSERT on the next Flush after the server
// refused the INSERT of a Flush, and that no row is lost.
// See https://github.com/ClickHouse/clickhouse-go/issues/2416.
func Test2416(t *testing.T) {
	testCases := []struct {
		name string
		opts []driver.PrepareBatchOption
		// flushFirst reports whether the test sends one row before the refused Flush.
		// Without driver.WithReleaseConnection, only the second Flush opens an INSERT.
		flushFirst bool
		want       []uint64
	}{
		{
			name: "release connection",
			opts: []driver.PrepareBatchOption{driver.WithReleaseConnection()},
			want: []uint64{1, 2},
		},
		{
			name: "release connection and close on flush",
			opts: []driver.PrepareBatchOption{driver.WithReleaseConnection(), driver.WithCloseOnFlush()},
			want: []uint64{1, 2},
		},
		{
			name:       "close on flush",
			opts:       []driver.PrepareBatchOption{driver.WithCloseOnFlush()},
			flushFirst: true,
			want:       []uint64{0, 1, 2},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			conn, err := clickhouse_tests.GetConnectionTCP(testSet, nil, nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })

			dropTables := func() error {
				return errors.Join(
					conn.Exec(context.Background(), "DROP TABLE IF EXISTS test_2416 SYNC"),
					conn.Exec(context.Background(), "DROP TABLE IF EXISTS test_2416_renamed SYNC"),
				)
			}
			require.NoError(t, dropTables())
			require.NoError(t, conn.Exec(ctx, "CREATE TABLE test_2416 (n UInt64) ENGINE = MergeTree ORDER BY n"))
			t.Cleanup(func() {
				if err := dropTables(); err != nil {
					t.Logf("DROP TABLE failed: %v", err)
				}
			})

			batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_2416", tc.opts...)
			require.NoError(t, err)
			t.Cleanup(func() { batch.Close() })
			if tc.flushFirst {
				require.NoError(t, batch.Append(uint64(0)))
				require.NoError(t, batch.Flush())
			}
			require.NoError(t, batch.Append(uint64(1)))

			// The server refuses the INSERT while the table has a different name.
			require.NoError(t, conn.Exec(ctx, "RENAME TABLE test_2416 TO test_2416_renamed"))
			var exception *clickhouse.Exception
			require.ErrorAs(t, batch.Flush(), &exception)
			require.Equal(t, int32(60), exception.Code) // UNKNOWN_TABLE
			require.Equal(t, 1, batch.Rows())
			require.Zero(t, conn.Stats().Open, "the batch did not release the connection")

			require.NoError(t, conn.Exec(ctx, "RENAME TABLE test_2416_renamed TO test_2416"))
			require.NoError(t, batch.Flush())
			require.Zero(t, batch.Rows())

			require.NoError(t, batch.Append(uint64(2)))
			require.NoError(t, batch.Send())

			var got []uint64
			require.NoError(t, conn.QueryRow(ctx, "SELECT arraySort(groupArray(n)) FROM test_2416").Scan(&got))
			require.Equal(t, tc.want, got)
		})
	}
}
