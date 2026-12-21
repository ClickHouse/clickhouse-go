package issues

import (
	"context"
	"fmt"
	"testing"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// Test2227 checks that the short Decimal type names the server accepts, such as Decimal(9),
// Decimal and Decimal32(2), can be given by the application through WithColumnNamesAndTypes.
func Test2227(t *testing.T) {
	testEnv, err := clickhouse_tests.GetTestEnvironment("issues")
	require.NoError(t, err)

	for _, protocol := range []clickhouse.Protocol{clickhouse.Native, clickhouse.HTTP} {
		t.Run(fmt.Sprintf("%v", protocol), func(t *testing.T) {
			conn, err := clickhouse_tests.GetConnection("issues", t, protocol, clickhouse_tests.TestClientDefaultSettings(testEnv), nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })

			ctx := context.Background()
			const ddl = `
				CREATE TABLE IF NOT EXISTS issue_2227 (
					  id UInt8
					, a Decimal(9)
					, b Decimal
					, c Decimal32(2)
					, d Decimal64(4)
				) Engine = MergeTree() ORDER BY id
			`
			require.NoError(t, conn.Exec(ctx, ddl))
			t.Cleanup(func() {
				require.NoError(t, conn.Exec(context.Background(), "DROP TABLE IF EXISTS issue_2227"))
			})

			insertCtx := clickhouse.Context(ctx, clickhouse.WithColumnNamesAndTypes([]clickhouse.ColumnNameAndType{
				{Name: "id", Type: "UInt8"},
				{Name: "a", Type: "Decimal(9)"},
				{Name: "b", Type: "Decimal"},
				{Name: "c", Type: "Decimal32(2)"},
				{Name: "d", Type: "Decimal64(4)"},
			}))
			batch, err := conn.PrepareBatch(insertCtx, "INSERT INTO issue_2227 (id, a, b, c, d)")
			require.NoError(t, err)
			require.NoError(t, batch.Append(
				uint8(1),
				decimal.RequireFromString("123456789"),
				decimal.RequireFromString("1234567890"),
				decimal.RequireFromString("1234.56"),
				decimal.RequireFromString("12345.6789"),
			))
			require.NoError(t, batch.Send())

			var a, b, c, d decimal.Decimal
			require.NoError(t, conn.QueryRow(ctx, "SELECT a, b, c, d FROM issue_2227").Scan(&a, &b, &c, &d))
			require.Equal(t, "123456789", a.String())
			require.Equal(t, "1234567890", b.String())
			require.Equal(t, "1234.56", c.String())
			require.Equal(t, "12345.6789", d.String())
		})
	}
}
