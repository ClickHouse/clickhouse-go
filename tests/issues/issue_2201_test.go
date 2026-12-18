package issues

import (
	"context"
	"database/sql"
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// https://github.com/ClickHouse/clickhouse-go/issues/2201
func Test2201(t *testing.T) {
	env, err := clickhouse_tests.GetTestEnvironment(testSet)
	require.NoError(t, err)
	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		opts := clickhouse_tests.ClientOptionsFromEnv(env, clickhouse_tests.TestClientDefaultSettings(env), protocol == clickhouse.HTTP)
		if protocol == clickhouse.Native {
			opts.MaxOpenConns = 1
			opts.MaxIdleConns = 1
		}
		test2201(t, opts)
	})
}

func test2201(t *testing.T, opts clickhouse.Options) {
	ctx := context.Background()

	const (
		create     = "CREATE TABLE issue_2201 (x UInt64) ENGINE = MergeTree ORDER BY tuple()"
		insert     = "INSERT INTO issue_2201 VALUES (1)"
		count      = "SELECT count() FROM issue_2201"
		drop       = "DROP TABLE IF EXISTS issue_2201"
		createTemp = "CREATE TEMPORARY TABLE issue_2201_temp (x UInt64)"
		insertTemp = "INSERT INTO issue_2201_temp VALUES (1)"
		countTemp  = "SELECT count() FROM issue_2201_temp"
	)

	t.Run("ClickHouse", func(t *testing.T) {
		conn, err := clickhouse_tests.GetConnectionWithOptions(&opts)
		require.NoError(t, err)
		clickhouse_tests.CleanupNativeConn(t, conn)
		require.NoError(t, conn.Exec(ctx, create))
		t.Cleanup(func() { assert.NoError(t, conn.Exec(ctx, drop)) })

		var dest struct{ X uint64 }
		rows, err := conn.Query(ctx, insert)
		if assert.NoError(t, err) {
			t.Cleanup(func() { assert.NoError(t, rows.Close()) })
			if opts.Protocol == clickhouse.Native {
				assert.Equal(t, 1, conn.Stats().Idle)
			}
			assert.Empty(t, rows.Columns())
			assert.Empty(t, rows.ColumnTypes())
			assert.False(t, rows.HasData())
			assert.False(t, rows.Next())
			assert.ErrorIs(t, rows.Scan(&dest.X), io.EOF)
			assert.ErrorIs(t, rows.ScanStruct(&dest), io.EOF)
			assert.ErrorIs(t, rows.Totals(&dest.X), sql.ErrNoRows)
			assert.NoError(t, rows.Err())
			require.NoError(t, rows.Close())
		}

		var n uint64
		require.NoError(t, conn.QueryRow(ctx, count).Scan(&n))
		assert.Equal(t, uint64(1), n)
		assert.ErrorIs(t, conn.QueryRow(ctx, drop).Scan(&dest.X), sql.ErrNoRows)
		assert.ErrorIs(t, conn.QueryRow(ctx, drop).ScanStruct(&dest), sql.ErrNoRows)

		if opts.Protocol == clickhouse.HTTP {
			return
		}
		for _, query := range []string{createTemp, insertTemp} {
			rows, err := conn.Query(ctx, query)
			require.NoError(t, err)
			require.NoError(t, rows.Close())
		}
		require.NoError(t, conn.QueryRow(ctx, countTemp).Scan(&n))
		assert.Equal(t, uint64(1), n)
	})

	t.Run("database_sql", func(t *testing.T) {
		db := clickhouse.OpenDB(&opts)
		t.Cleanup(func() { assert.NoError(t, db.Close()) })
		_, err := db.ExecContext(ctx, create)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.ExecContext(ctx, drop)
			assert.NoError(t, err)
		})

		rows, err := db.QueryContext(ctx, insert)
		if assert.NoError(t, err) {
			t.Cleanup(func() { assert.NoError(t, rows.Close()) })
			columns, err := rows.Columns()
			assert.NoError(t, err)
			assert.Empty(t, columns)
			types, err := rows.ColumnTypes()
			assert.NoError(t, err)
			assert.Empty(t, types)
			assert.False(t, rows.Next())
			assert.NoError(t, rows.Err())
			require.NoError(t, rows.Close())
		}

		var n uint64
		require.NoError(t, db.QueryRowContext(ctx, count).Scan(&n))
		assert.Equal(t, uint64(1), n)
		assert.ErrorIs(t, db.QueryRowContext(ctx, drop).Scan(&n), sql.ErrNoRows)

		if opts.Protocol == clickhouse.HTTP {
			return
		}
		for _, query := range []string{createTemp, insertTemp} {
			rows, err := db.QueryContext(ctx, query)
			require.NoError(t, err)
			require.NoError(t, rows.Close())
		}
		require.NoError(t, db.QueryRowContext(ctx, countTemp).Scan(&n))
		assert.Equal(t, uint64(1), n)
	})
}
