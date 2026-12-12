package issues

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/ext"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
)

func Test2252(t *testing.T) {
	for _, enum := range []string{"Enum8", "Enum16"} {
		t.Run(enum, func(t *testing.T) {
			table, err := ext.NewTable("labels", ext.Column("label",
				column.Type(enum+`('\x61' = 1, '\xC3\xa9' = 2, 'a\x62c' = 3, '\\x61' = 4)`)))
			require.NoError(t, err)
			for i, label := range []string{"a", "\u00e9", "abc", `\x61`} {
				require.NoError(t, table.Append(label))
				require.Equal(t, label, table.Block().Columns[0].Row(i, false))
			}
			require.Error(t, table.Append("xC3xa9"))
		})
	}
}
