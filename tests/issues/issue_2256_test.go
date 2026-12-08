package issues

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
)

// Test2256 verifies that an Enum type name written with "==" between a label and its
// number builds a column, the way the server reads it, and that the spellings the server
// rejects are still rejected here.
// See https://github.com/ClickHouse/clickhouse-go/issues/2256.
func Test2256(t *testing.T) {
	for _, chType := range []string{
		"Enum8('a' = 1, 'b' == 3)",
		"Enum8('a'==1,'b'==3)",
		"Enum16('a' = 1, 'b' == 1000)",
	} {
		c, err := column.Type(chType).Column("col", &column.ServerContext{})
		require.NoError(t, err, "%s must build: the server reads == as =", chType)
		require.Equal(t, column.Type(chType), c.Type())
	}

	// The server rejects "===" and "= =", so the client must reject them too.
	for _, chType := range []string{
		"Enum8('a' === 1, 'b' = 3)",
		"Enum8('a' = = 1)",
	} {
		_, err := column.Type(chType).Column("col", &column.ServerContext{})
		require.Error(t, err, "%s is rejected by the server", chType)
	}
}
