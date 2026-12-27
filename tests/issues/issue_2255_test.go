package issues

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/ext"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

func TestIssue2255_ColumnTypeTrailingWhitespace(t *testing.T) {
	testCases := []struct {
		name           string
		columnType     column.Type
		value          any
		want           string
		requiresTime64 bool
	}{
		{
			name:       "canonical array",
			columnType: "Array(Int8)",
			value:      []int8{1, 2},
			want:       "[1,2]",
		},
		{
			name:       "array",
			columnType: "Array(Int8) \t",
			value:      []int8{1, 2},
			want:       "[1,2]",
		},
		{
			name:       "nested array",
			columnType: "Array(Array(Int8)\n)",
			value:      [][]int8{{1, 2}, {3}},
			want:       "[[1,2],[3]]",
		},
		{
			name:       "datetime with timezone",
			columnType: "DateTime('UTC') ",
			value:      time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
			want:       "2026-01-02 03:04:05",
		},
		{
			name:           "time64 with precision",
			columnType:     "Time64(3)\t",
			value:          14*time.Hour + 30*time.Minute + 123*time.Millisecond,
			want:           "14:30:00.123",
			requiresTime64: true,
		},
	}

	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := clickhouse_tests.GetConnection(testSet, t, protocol, nil, nil, nil)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				if tc.requiresTime64 && !clickhouse_tests.CheckMinServerServerVersion(conn, 25, 12, 0) {
					t.Skip("Time64 requires ClickHouse 25.12 or newer without experimental settings")
				}

				external, err := ext.NewTable("issue_2255", ext.Column("v", tc.columnType))
				require.NoError(t, err)
				require.NoError(t, external.Append(tc.value))

				ctx := clickhouse.Context(context.Background(), clickhouse.WithExternalTable(external))
				var got string
				require.NoError(t, conn.QueryRow(ctx, "SELECT toString(v) FROM issue_2255").Scan(&got))
				require.Equal(t, tc.want, got)
			})
		}
	})
}
