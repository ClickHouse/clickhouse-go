package issues

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// Test2259 verifies that the client accepts an Enum type name only when the server accepts it.
// The server requires that all members after the first one have the same form: either all
// 'name' = number, or all 'name'.
// See https://github.com/ClickHouse/clickhouse-go/issues/2259.
func Test2259(t *testing.T) {
	conn, err := clickhouse_tests.GetConnectionTCP("issues", nil, nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	ctx := context.Background()

	typeNames := []string{
		"Enum8('a' = 1, 'b' = 3, 'c')",
		"Enum8('a' = 1, 'b', 'c' = 5)",
		"Enum8('a', 'b', 'c' = 5)",
		"Enum16('a' = 1, 'b' = 3, 'c')",
		"Nullable(Enum8('a' = 1, 'b' = 3, 'c'))",
		"Enum8('a' = 5, 'b', 'c')",
		"Enum8('a', 'b' = 5, 'c' = 7)",
		"Enum8('a' = 1, 'b')",
		"Enum8('a', 'b', 'c')",
	}
	for _, typeName := range typeNames {
		t.Run(typeName, func(t *testing.T) {
			var serverTypeName string
			query := fmt.Sprintf("SELECT toTypeName(defaultValueOfTypeName('%s'))", strings.ReplaceAll(typeName, "'", "\\'"))
			serverErr := conn.QueryRow(ctx, query).Scan(&serverTypeName)

			col, clientErr := column.Type(typeName).Column("x", nil)
			if serverErr != nil {
				assert.Error(t, clientErr, "the server rejects %s: %v", typeName, serverErr)
				assert.Nil(t, col)
				return
			}
			assert.NoError(t, clientErr, "the server accepts %s as %s", typeName, serverTypeName)
		})
	}
}
