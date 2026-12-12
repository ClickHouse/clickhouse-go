package issues

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// Test2261 verifies that a JSON type name that the application gives with
// WithColumnNamesAndTypes is read as the server reads it when a tab, line feed, carriage
// return, form feed or vertical tab separates a typed path from its type, or follows SKIP.
// See https://github.com/ClickHouse/clickhouse-go/issues/2261.
func Test2261(t *testing.T) {
	clickhouse_tests.SkipOnCloud(t, "cannot modify JSON settings on cloud")

	conn, err := clickhouse_tests.GetConnection("issues", t, clickhouse.HTTP, clickhouse.Settings{
		"allow_experimental_variant_type": true,
		"allow_experimental_dynamic_type": true,
		"allow_experimental_json_type":    true,
		// Make toString(j) write Int64 values unquoted on every server version.
		"output_format_json_quote_64bit_integers": 0,
	}, nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	if !clickhouse_tests.CheckMinServerServerVersion(conn, 24, 8, 0) {
		t.Skip("unsupported clickhouse version for JSON type")
	}

	typed := map[string]any{"a": int64(7)}
	skip := map[string]any{"a": map[string]any{"b": int64(1)}, "c": int64(2)}

	testCases := []struct {
		name      string
		tableType string
		typeName  string
		value     map[string]any
		expected  string
	}{
		{"typed path tab", "JSON(a Int64)", "JSON(a\tInt64)", typed, `{"a":7}`},
		{"typed path line feed", "JSON(a Int64)", "JSON(a\nInt64)", typed, `{"a":7}`},
		{"typed path carriage return", "JSON(a Int64)", "JSON(a\rInt64)", typed, `{"a":7}`},
		{"typed path form feed", "JSON(a Int64)", "JSON(a\fInt64)", typed, `{"a":7}`},
		{"typed path vertical tab", "JSON(a Int64)", "JSON(a\vInt64)", typed, `{"a":7}`},
		{"skip form feed", "JSON(SKIP a.b)", "JSON(SKIP\fa.b)", skip, `{"c":2}`},
		{"skip tab", "JSON(SKIP a.b)", "JSON(SKIP\ta.b)", skip, `{"c":2}`},
		// SKIP REGEXP is not covered here: inserts do not apply it yet, also with a space
		// (https://github.com/ClickHouse/clickhouse-go/issues/2211). TestJSONParseTypeNameWhitespace
		// in lib/column covers how it is parsed.
	}

	ctx := context.Background()
	for i, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			tableName := fmt.Sprintf("test_2261_%d", i)
			require.NoError(t, conn.Exec(ctx, fmt.Sprintf(
				"CREATE OR REPLACE TABLE %s (j %s) ENGINE = MergeTree ORDER BY tuple()", tableName, tc.tableType)))
			t.Cleanup(func() {
				if err := conn.Exec(ctx, "DROP TABLE IF EXISTS "+tableName); err != nil {
					t.Logf("DROP TABLE %s failed: %v", tableName, err)
				}
			})

			insertCtx := clickhouse.Context(ctx, clickhouse.WithColumnNamesAndTypes(
				[]clickhouse.ColumnNameAndType{{Name: "j", Type: tc.typeName}}))
			batch, err := conn.PrepareBatch(insertCtx, "INSERT INTO "+tableName)
			require.NoError(t, err)
			require.NoError(t, batch.Append(tc.value))
			require.NoError(t, batch.Send())

			var stored string
			require.NoError(t, conn.QueryRow(ctx, "SELECT toString(j) FROM "+tableName).Scan(&stored))
			require.JSONEq(t, tc.expected, stored)
		})
	}
}
