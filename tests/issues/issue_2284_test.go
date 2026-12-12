package issues

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
	clickhouse_std_tests "github.com/ClickHouse/clickhouse-go/v2/tests/std"
)

func TestIssue2284HTTPBatchWithCompactDescribe(t *testing.T) {
	ctx := t.Context()
	admin, err := clickhouse_tests.GetConnectionTCP(testSet, nil, nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() { admin.Close() })
	require.NoError(t, admin.Exec(ctx, `
		CREATE TABLE test_issue_2284 (value UInt8, doubled UInt16 MATERIALIZED value * 2)
		ENGINE = MergeTree ORDER BY tuple()
	`))

	tests := []struct {
		name       string
		connection clickhouse.Settings
		query      clickhouse.Settings
		value      uint8
		fields     int
	}{
		{name: "default", value: 7, fields: 7},
		{name: "compact connection setting", connection: clickhouse.Settings{"describe_compact_output": 1}, value: 13, fields: 2},
		{name: "compact query setting", query: clickhouse.Settings{"describe_compact_output": 1}, value: 19, fields: 2},
		{name: "subcolumns", connection: clickhouse.Settings{"describe_include_subcolumns": 1}, value: 23, fields: 8},
		{name: "virtual columns", query: clickhouse.Settings{"describe_include_virtual_columns": 1}, value: 29, fields: 8},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conn, err := clickhouse_tests.GetConnectionHTTP(testSet, "", tc.connection, nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })

			batchCtx := clickhouse.Context(t.Context(), clickhouse.WithSettings(tc.query))
			batch, err := conn.PrepareBatch(batchCtx, "INSERT INTO test_issue_2284")
			require.NoError(t, err)
			defer batch.Abort()
			require.NoError(t, batch.Append(tc.value))
			require.NoError(t, batch.Send())

			var doubled uint16
			require.NoError(t, conn.QueryRow(t.Context(),
				"SELECT doubled FROM test_issue_2284 WHERE value = ?", tc.value).Scan(&doubled))
			require.Equal(t, uint16(tc.value)*2, doubled)

			rows, err := conn.Query(batchCtx, "DESCRIBE TABLE test_issue_2284")
			require.NoError(t, err)
			defer rows.Close()
			require.Len(t, rows.Columns(), tc.fields)
		})
	}

	t.Run("database/sql", func(t *testing.T) {
		db, err := clickhouse_std_tests.GetOpenDBConnection(
			testSet, clickhouse.HTTP, clickhouse.Settings{"describe_compact_output": 1}, nil, nil,
		)
		require.NoError(t, err)
		t.Cleanup(func() { db.Close() })
		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		defer tx.Rollback()
		stmt, err := tx.PrepareContext(t.Context(), "INSERT INTO test_issue_2284 (value)")
		require.NoError(t, err)
		defer stmt.Close()
		_, err = stmt.ExecContext(t.Context(), uint8(31))
		require.NoError(t, err)
		require.NoError(t, tx.Commit())
		var doubled uint16
		require.NoError(t, db.QueryRowContext(t.Context(),
			"SELECT doubled FROM test_issue_2284 WHERE value = 31").Scan(&doubled))
		require.Equal(t, uint16(62), doubled)
	})
}
