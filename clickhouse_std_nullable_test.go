package clickhouse

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	libproto "github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

func stdRowsForColumn(t *testing.T, columnType string) *stdRows {
	t.Helper()

	col, err := column.Type(columnType).Column("c", &column.ServerContext{})
	require.NoError(t, err)

	return &stdRows{rows: &rows{block: &libproto.Block{Columns: []column.Interface{col}}}}
}

func TestColumnTypeNullableUnwrapsContainers(t *testing.T) {
	tests := map[string]bool{
		"String":                                             false,
		"Nullable(String)":                                   true,
		"LowCardinality(String)":                             false,
		"LowCardinality(Nullable(String))":                   true,
		"SimpleAggregateFunction(anyLast, String)":           false,
		"SimpleAggregateFunction(anyLast, Nullable(String))": true,
		"Array(Nullable(String))":                            false,
	}

	for columnType, want := range tests {
		t.Run(columnType, func(t *testing.T) {
			nullable, ok := stdRowsForColumn(t, columnType).ColumnTypeNullable(0)

			assert.True(t, ok)
			assert.Equal(t, want, nullable)
		})
	}
}
