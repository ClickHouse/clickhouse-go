package issues

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// Test2431 verifies that a Date and a Date32 keep their day when the clocks of the timezone skip midnight on that day.
// In America/Santiago, 2026-09-06 starts at 01:00.
// See https://github.com/ClickHouse/clickhouse-go/issues/2431.
func Test2431(t *testing.T) {
	testEnv, err := clickhouse_tests.GetTestEnvironment("issues")
	require.NoError(t, err)
	santiago, err := time.LoadLocation("America/Santiago")
	require.NoError(t, err)
	const day = "2026-09-06"
	want := time.Date(2026, time.September, 6, 1, 0, 0, 0, santiago)

	for _, protocol := range []clickhouse.Protocol{clickhouse.Native, clickhouse.HTTP} {
		opts := clickhouse_tests.ClientOptionsFromEnv(testEnv, clickhouse_tests.TestClientDefaultSettings(testEnv), protocol == clickhouse.HTTP)
		conn, err := clickhouse.Open(&opts)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		db := clickhouse.OpenDB(&opts)
		t.Cleanup(func() { db.Close() })
		ctx := clickhouse.Context(context.Background(), clickhouse.WithUserLocation(santiago))

		for _, colType := range []string{"Date", "Date32"} {
			createTable := func(t *testing.T, api string) string {
				table := fmt.Sprintf("test_2431_%v_%s_%s", protocol, colType, api)
				require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table))
				require.NoError(t, conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (ID UInt8, Col1 %s) ENGINE = MergeTree ORDER BY ID", table, colType)))
				t.Cleanup(func() { assert.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+table)) })
				return table
			}
			stored := func(t *testing.T, table string) (days []string) {
				require.NoError(t, conn.QueryRow(ctx, "SELECT groupArray(toString(Col1)) FROM (SELECT Col1 FROM "+table+" ORDER BY ID)").Scan(&days))
				return days
			}
			query := fmt.Sprintf("SELECT to%s('%s')", colType, day)

			t.Run(fmt.Sprintf("%v/%s/native", protocol, colType), func(t *testing.T) {
				var got time.Time
				require.NoError(t, conn.QueryRow(ctx, query).Scan(&got))
				assert.Equal(t, want, got)

				table := createTable(t, "native")
				batch, err := conn.PrepareBatch(ctx, "INSERT INTO "+table)
				require.NoError(t, err)
				require.NoError(t, batch.Append(uint8(1), got))
				require.NoError(t, batch.Append(uint8(2), day))
				require.NoError(t, batch.Send())
				assert.Equal(t, []string{day, day}, stored(t, table))
			})

			t.Run(fmt.Sprintf("%v/%s/std", protocol, colType), func(t *testing.T) {
				var got time.Time
				require.NoError(t, db.QueryRowContext(ctx, query).Scan(&got))
				assert.Equal(t, want, got)

				table := createTable(t, "std")
				tx, err := db.BeginTx(ctx, nil)
				require.NoError(t, err)
				stmt, err := tx.PrepareContext(ctx, "INSERT INTO "+table)
				require.NoError(t, err)
				_, err = stmt.ExecContext(ctx, uint8(1), got)
				require.NoError(t, err)
				_, err = stmt.ExecContext(ctx, uint8(2), day)
				require.NoError(t, err)
				require.NoError(t, tx.Commit())
				assert.Equal(t, []string{day, day}, stored(t, table))
			})
		}
	}
}
