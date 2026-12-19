package issues

import (
	"context"
	"testing"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// issue2218Cases are values with more digits than the precision of the column type
// that still fit its storage integer. The server refuses them in INSERT ... VALUES.
var issue2218Cases = []struct {
	typ, maxValid, overflow string
}{
	{"Decimal(9, 0)", "999999999", "1000000000"},
	{"Decimal(9, 2)", "9999999.99", "10000000"},
	{"Decimal(18, 4)", "99999999999999.9999", "100000000000000"},
	{"Decimal(38, 0)", "99999999999999999999999999999999999999", "100000000000000000000000000000000000000"},
}

func TestIssue2218(t *testing.T) {
	for _, protocol := range []clickhouse.Protocol{clickhouse.Native, clickhouse.HTTP} {
		t.Run("native/"+protocol.String(), func(t *testing.T) {
			conn, err := clickhouse_tests.GetConnection(testSet, t, protocol, nil, nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })
			ctx := context.Background()

			for _, tc := range issue2218Cases {
				t.Run(tc.typ, func(t *testing.T) {
					require.NoError(t, recreateNativeDecimalTable(conn, "test_issue_2218", tc.typ))
					t.Cleanup(func() { assert.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS test_issue_2218")) })

					// A failed Append invalidates the batch, so each value gets its own.
					for _, s := range []string{tc.overflow, "-" + tc.overflow} {
						batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_issue_2218")
						require.NoError(t, err)
						assert.ErrorContains(t, batch.Append(decimal.RequireFromString(s)), "overflows", s)
						require.NoError(t, batch.Abort())
					}

					batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_issue_2218")
					require.NoError(t, err)
					maxValid := decimal.RequireFromString(tc.maxValid)
					require.NoError(t, batch.Append(maxValid))
					require.NoError(t, batch.Append(maxValid.Neg()))
					require.NoError(t, batch.Send())

					var minGot, maxGot decimal.Decimal
					require.NoError(t, conn.QueryRow(ctx, "SELECT min(value), max(value) FROM test_issue_2218").Scan(&minGot, &maxGot))
					assert.True(t, maxValid.Equal(maxGot), "max: %s", maxGot)
					assert.True(t, maxValid.Neg().Equal(minGot), "min: %s", minGot)
				})
			}
		})
		t.Run("std/"+protocol.String(), func(t *testing.T) {
			db := issue1849OpenDB(t, protocol)

			for _, tc := range issue2218Cases {
				t.Run(tc.typ, func(t *testing.T) {
					require.NoError(t, recreateStdDecimalTable(db, "test_issue_2218", tc.typ))
					t.Cleanup(func() {
						_, err := db.Exec("DROP TABLE IF EXISTS test_issue_2218")
						assert.NoError(t, err)
					})

					assert.ErrorContains(t, issue1849InsertDecimal(db, "test_issue_2218", decimal.RequireFromString(tc.overflow)), "overflows")
					require.NoError(t, issue1849InsertDecimal(db, "test_issue_2218", decimal.RequireFromString(tc.maxValid)))
				})
			}
		})
	}
}
