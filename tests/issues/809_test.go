package issues

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

func TestBatchFlushIntervalRows(t *testing.T) {
	conn, err := clickhouse_tests.GetConnectionTCP(testSet, nil, nil, &clickhouse.Compression{
		Method: clickhouse.CompressionLZ4,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	ctx := context.Background()
	const tableName = "issue_809_flush_interval_rows"
	require.NoError(t, conn.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE %s (
			id UInt64,
			name LowCardinality(String),
			attributes Map(LowCardinality(String), String),
			events Array(Map(LowCardinality(String), String))
		) Engine MergeTree() ORDER BY id`, tableName)))
	t.Cleanup(func() { require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+tableName)) })

	batch, err := conn.PrepareBatch(ctx, "INSERT INTO "+tableName, driver.WithFlushIntervalRows(10))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, batch.Close()) })
	const rowCount = 105
	for i := 0; i < rowCount; i++ {
		require.NoError(t, batch.Append(
			uint64(i),
			fmt.Sprintf("name-%d", i%7),
			map[string]string{"id": fmt.Sprint(i), "kind": "test"},
			[]map[string]string{{"event": fmt.Sprint(i)}},
		))
	}
	require.NoError(t, batch.Send())

	rows, err := conn.Query(ctx, "SELECT id, name, attributes, events FROM "+tableName+" ORDER BY id")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, rows.Close()) })
	for i := 0; i < rowCount; i++ {
		require.True(t, rows.Next(), "missing row %d", i)
		var (
			id         uint64
			name       string
			attributes map[string]string
			events     []map[string]string
		)
		require.NoError(t, rows.Scan(&id, &name, &attributes, &events))
		require.Equal(t, uint64(i), id)
		require.Equal(t, fmt.Sprintf("name-%d", i%7), name)
		require.Equal(t, map[string]string{"id": fmt.Sprint(i), "kind": "test"}, attributes)
		require.Equal(t, []map[string]string{{"event": fmt.Sprint(i)}}, events)
	}
	require.False(t, rows.Next(), "unexpected duplicate rows")
	require.NoError(t, rows.Err())
}

func TestBatchFlushIntervalRowsReleaseConnection(t *testing.T) {
	conn, err := clickhouse_tests.GetConnectionTCP(testSet, nil, nil, &clickhouse.Compression{
		Method: clickhouse.CompressionLZ4,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	ctx := context.Background()
	const tableName = "issue_809_flush_interval_release"
	require.NoError(t, conn.Exec(ctx, "CREATE TABLE "+tableName+" (id UInt64) Engine MergeTree() ORDER BY id"))
	t.Cleanup(func() { require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+tableName)) })

	batch, err := conn.PrepareBatch(ctx, "INSERT INTO "+tableName,
		driver.WithReleaseConnection(), driver.WithFlushIntervalRows(2))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, batch.Close()) })
	for i := 0; i < 5; i++ {
		require.NoError(t, batch.Append(uint64(i)))
	}
	require.NoError(t, batch.Send())

	var count uint64
	var unique uint64
	require.NoError(t, conn.QueryRow(ctx, "SELECT count(), uniqExact(id) FROM "+tableName).Scan(&count, &unique))
	require.Equal(t, uint64(5), count)
	require.Equal(t, count, unique)
}

func TestBatchFlushIntervalRowsDisabled(t *testing.T) {
	conn, err := clickhouse_tests.GetConnectionTCP(testSet, nil, nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	ctx := context.Background()
	const tableName = "issue_809_flush_interval_disabled"
	require.NoError(t, conn.Exec(ctx, "CREATE TABLE "+tableName+" (id UInt64) Engine MergeTree() ORDER BY id"))
	t.Cleanup(func() { require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS "+tableName)) })

	batch, err := conn.PrepareBatch(ctx, "INSERT INTO "+tableName)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, batch.Close()) })
	for i := 0; i < 3; i++ {
		require.NoError(t, batch.Append(uint64(i)))
	}
	require.Equal(t, 3, batch.Rows())
	require.NoError(t, batch.Send())
}

func TestBatchFlushIntervalRowsCanceledContext(t *testing.T) {
	conn, err := clickhouse_tests.GetConnectionTCPWithOptions(testSet, nil, nil, nil, func(options *clickhouse.Options) {
		options.MaxOpenConns = 1
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	ctx, cancel := context.WithCancel(context.Background())
	batch, err := conn.PrepareBatch(ctx, "INSERT INTO function null('id UInt64')", driver.WithFlushIntervalRows(2))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, batch.Close()) })
	require.NoError(t, batch.Append(uint64(1)))
	cancel()
	require.ErrorIs(t, batch.Append(uint64(2)), context.Canceled)
	require.ErrorIs(t, batch.Append(uint64(2)), context.Canceled)
	require.NoError(t, conn.Ping(context.Background()))
}

func TestBatchFlushIntervalRowsRejectsCloseOnFlush(t *testing.T) {
	conn, err := clickhouse_tests.GetConnectionTCPWithOptions(testSet, nil, nil, nil, func(options *clickhouse.Options) {
		options.MaxOpenConns = 1
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	t.Cleanup(cancel)
	for i := 0; i < 2; i++ {
		_, err = conn.PrepareBatch(ctx, "INSERT INTO issue_809_invalid_options",
			driver.WithFlushIntervalRows(10), driver.WithCloseOnFlush())
		require.ErrorContains(t, err, "cannot be combined")
	}
	require.NoError(t, conn.Ping(ctx))
}

func TestBatchFlushIntervalRowsRejectsNegativeInterval(t *testing.T) {
	conn, err := clickhouse_tests.GetConnectionTCPWithOptions(testSet, nil, nil, nil, func(options *clickhouse.Options) {
		options.MaxOpenConns = 1
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	t.Cleanup(cancel)
	for i := 0; i < 2; i++ {
		_, err = conn.PrepareBatch(ctx, "INSERT INTO issue_809_invalid_options", driver.WithFlushIntervalRows(-1))
		require.ErrorContains(t, err, "must not be negative")
	}
	require.NoError(t, conn.Ping(ctx))
}
