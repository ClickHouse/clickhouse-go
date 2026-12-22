//go:build go1.27

package issues

import (
	"context"
	"crypto/tls"
	"database/sql"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
	clickhouse_std_tests "github.com/ClickHouse/clickhouse-go/v2/tests/std"
)

// TestIssue2367 verifies that database/sql scans an Enum8 or Enum16 value into
// a number or a bool from the Enum number, not from the Enum name.
//
// The Enum names look like numbers or bools, so a scan that parses the name
// gives a different result than a scan that uses the number.
//
// The fix uses driver.RowsColumnScanner, which is in Go 1.27 and later.
func TestIssue2367(t *testing.T) {
	useSSL, err := strconv.ParseBool(clickhouse_tests.GetEnv("CLICKHOUSE_USE_SSL", "false"))
	require.NoError(t, err)
	var tlsConfig *tls.Config
	if useSSL {
		tlsConfig = &tls.Config{}
	}

	const (
		enum8    = "CAST('1' AS Enum8('1' = 5, '0' = 1, 'x' = -3))"
		enum8Neg = "CAST('x' AS Enum8('1' = 5, '0' = 1, 'x' = -3))"
		enum16   = "CAST('2' AS Enum16('2' = 1000, '3' = 2))"
		enumBool = "CAST('true' AS Enum8('true' = 0, 'false' = 1))"
		nullEnum = "CAST(NULL AS Nullable(Enum8('1' = 5, '0' = 1)))"
		someEnum = "CAST('1' AS Nullable(Enum8('1' = 5, '0' = 1)))"
	)

	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := clickhouse_std_tests.GetOpenDBConnection("issues", protocol, nil, tlsConfig, nil)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })

		ctx := context.Background()
		queryRow := func(t *testing.T, expr string, dest ...any) {
			t.Helper()
			exprs := expr
			for range dest[1:] {
				exprs += ", " + expr
			}
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT "+exprs).Scan(dest...))
		}

		t.Run("Enum8 into numbers", func(t *testing.T) {
			var (
				i8  int8
				i16 int16
				i32 int32
				i64 int64
				i   int
				u8  uint8
				f64 float64
			)
			queryRow(t, enum8, &i8, &i16, &i32, &i64, &i, &u8, &f64)
			assert.Equal(t, int8(5), i8)
			assert.Equal(t, int16(5), i16)
			assert.Equal(t, int32(5), i32)
			assert.Equal(t, int64(5), i64)
			assert.Equal(t, 5, i)
			assert.Equal(t, uint8(5), u8)
			assert.Equal(t, float64(5), f64)
		})

		t.Run("Enum8 negative number", func(t *testing.T) {
			var i64 int64
			queryRow(t, enum8Neg, &i64)
			assert.Equal(t, int64(-3), i64)
		})

		t.Run("Enum16 into numbers", func(t *testing.T) {
			var (
				i16 int16
				i64 int64
				u16 uint16
			)
			queryRow(t, enum16, &i16, &i64, &u16)
			assert.Equal(t, int16(1000), i16)
			assert.Equal(t, int64(1000), i64)
			assert.Equal(t, uint16(1000), u16)
		})

		t.Run("Enum8 into bool", func(t *testing.T) {
			b := true
			queryRow(t, enumBool, &b)
			assert.False(t, b)
		})

		t.Run("Enum8 into pointer and sql.Null types", func(t *testing.T) {
			var (
				p  *int
				n  sql.NullInt64
				nb sql.NullBool
			)
			queryRow(t, enum8, &p, &n)
			require.NotNil(t, p)
			assert.Equal(t, 5, *p)
			assert.Equal(t, sql.NullInt64{Int64: 5, Valid: true}, n)

			queryRow(t, enumBool, &nb)
			assert.Equal(t, sql.NullBool{Bool: false, Valid: true}, nb)
		})

		t.Run("Enum into generic sql.Null", func(t *testing.T) {
			var (
				n8  sql.Null[int8]
				n64 sql.Null[int64]
				nu  sql.Null[uint16]
				nb  sql.Null[bool]
				ns  sql.Null[string]
			)
			queryRow(t, enum8, &n8, &n64)
			assert.Equal(t, sql.Null[int8]{V: 5, Valid: true}, n8)
			assert.Equal(t, sql.Null[int64]{V: 5, Valid: true}, n64)

			queryRow(t, enum16, &nu)
			assert.Equal(t, sql.Null[uint16]{V: 1000, Valid: true}, nu)

			queryRow(t, enumBool, &nb)
			assert.Equal(t, sql.Null[bool]{V: false, Valid: true}, nb)

			queryRow(t, enum8, &ns)
			assert.Equal(t, sql.Null[string]{V: "1", Valid: true}, ns)
		})

		t.Run("Enum into string still gives the name", func(t *testing.T) {
			var (
				s  string
				ns sql.NullString
				a  any
			)
			queryRow(t, enum8, &s, &ns, &a)
			assert.Equal(t, "1", s)
			assert.Equal(t, sql.NullString{String: "1", Valid: true}, ns)
			assert.Equal(t, "1", a)
		})

		t.Run("Nullable Enum8", func(t *testing.T) {
			var (
				n  sql.NullInt64
				p  *int64
				ns sql.NullString
			)
			queryRow(t, nullEnum, &n, &p, &ns)
			assert.False(t, n.Valid)
			assert.Nil(t, p)
			assert.False(t, ns.Valid)

			var (
				i64 int64
				s   string
			)
			require.NoError(t, conn.QueryRowContext(ctx, "SELECT "+someEnum+", "+someEnum).Scan(&i64, &s))
			assert.Equal(t, int64(5), i64)
			assert.Equal(t, "1", s)
		})
	})
}
