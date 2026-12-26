package issues

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// Test2392 verifies that scanning Array and Tuple columns into narrower Go integer types
// rejects out-of-range values with an error while preserving valid in-range conversions.
// See https://github.com/ClickHouse/clickhouse-go/issues/2392.
func Test2392(t *testing.T) {
	for _, protocol := range []clickhouse.Protocol{clickhouse.Native, clickhouse.HTTP} {
		t.Run(fmt.Sprintf("%v", protocol), func(t *testing.T) {
			conn, err := clickhouse_tests.GetConnection("issues", t, protocol, nil, nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, conn.Close()) })
			ctx := context.Background()

			type tupleInt16 struct {
				A int16 `ch:"a"`
			}

			t.Run("out of range returns error", func(t *testing.T) {
				var a16 []int16
				require.Error(t, conn.QueryRow(ctx, "SELECT [toInt64(4294967301)]").Scan(&a16))

				var b16 []int16
				require.Error(t, conn.QueryRow(ctx, "SELECT [toUInt32(4294967295)]").Scan(&b16))

				var c8 []int8
				require.Error(t, conn.QueryRow(ctx, "SELECT [toInt32(65541)]").Scan(&c8))

				var d64 []int64
				require.Error(t, conn.QueryRow(ctx, "SELECT [toUInt64(18446744073709551615)]").Scan(&d64))

				var u8 []uint8
				require.Error(t, conn.QueryRow(ctx, "SELECT [toInt64(-1)]").Scan(&u8))

				var f64 []int64
				require.Error(t, conn.QueryRow(ctx, "SELECT [toFloat64(1e30)]").Scan(&f64))

				var nested [][]int16
				require.Error(t, conn.QueryRow(ctx, "SELECT [[toInt64(4294967301)]]").Scan(&nested))

				var st tupleInt16
				require.Error(t, conn.QueryRow(ctx, "SELECT CAST(tuple(4294967301), 'Tuple(a Int64)')").Scan(&st))

				var ns []tupleInt16
				require.Error(t, conn.QueryRow(ctx, "SELECT CAST([tuple(4294967301)], 'Array(Tuple(a Int64))')").Scan(&ns))
			})

			t.Run("in range succeeds", func(t *testing.T) {
				var a16 []int16
				require.NoError(t, conn.QueryRow(ctx, "SELECT [toInt64(-32768), toInt64(42), toInt64(32767)]").Scan(&a16))
				assert.Equal(t, []int16{-32768, 42, 32767}, a16)

				var d64 []int64
				require.NoError(t, conn.QueryRow(ctx, "SELECT [toUInt64(9223372036854775807)]").Scan(&d64))
				assert.Equal(t, []int64{9223372036854775807}, d64)

				var u8 []uint8
				require.NoError(t, conn.QueryRow(ctx, "SELECT [toInt64(0), toInt64(255)]").Scan(&u8))
				assert.Equal(t, []uint8{0, 255}, u8)

				var f64 []int64
				require.NoError(t, conn.QueryRow(ctx, "SELECT [toFloat64(42)]").Scan(&f64))
				assert.Equal(t, []int64{42}, f64)

				var nested [][]int16
				require.NoError(t, conn.QueryRow(ctx, "SELECT [[toInt64(5), toInt64(-7)]]").Scan(&nested))
				assert.Equal(t, [][]int16{{5, -7}}, nested)

				var st tupleInt16
				require.NoError(t, conn.QueryRow(ctx, "SELECT CAST(tuple(42), 'Tuple(a Int64)')").Scan(&st))
				assert.Equal(t, tupleInt16{A: 42}, st)

				var ns []tupleInt16
				require.NoError(t, conn.QueryRow(ctx, "SELECT CAST([tuple(-100), tuple(200)], 'Array(Tuple(a Int64))')").Scan(&ns))
				assert.Equal(t, []tupleInt16{{A: -100}, {A: 200}}, ns)
			})
		})
	}
}
