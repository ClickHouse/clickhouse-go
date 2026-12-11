package issues

import (
	"math/big"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

func TestIssue2287WideIntegerMapValues(t *testing.T) {
	ctx := t.Context()
	conn, err := clickhouse_tests.GetConnectionTCP(testSet, nil, nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	db := issue1849OpenDB(t, clickhouse.Native)

	wantWide, ok := new(big.Int).SetString("170141183460469231731687303715884105727", 10)
	require.True(t, ok)
	cases := []struct {
		name  string
		query string
		want  any
	}{
		{"Int128", "SELECT map('value', toInt128('170141183460469231731687303715884105727'))", map[string]*big.Int{"value": wantWide}},
		{"array of UInt256 maps", "SELECT [map('value', toUInt256('170141183460469231731687303715884105727'))]", []map[string]*big.Int{{"value": wantWide}}},
		{"Int64 control", "SELECT map('value', toInt64(42))", map[string]int64{"value": 42}},
		{"Nullable control", "SELECT CAST(map('present', 7, 'absent', NULL), 'Map(String, Nullable(Int64))')", map[string]*int64{"present": new(int64(7)), "absent": nil}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("native", func(t *testing.T) {
				dst := reflect.New(reflect.TypeOf(tc.want))
				var scanErr error
				require.NotPanics(t, func() { scanErr = conn.QueryRow(ctx, tc.query).Scan(dst.Interface()) })
				require.NoError(t, scanErr)
				require.Equal(t, tc.want, dst.Elem().Interface())
			})
			t.Run("database/sql", func(t *testing.T) {
				var got any
				var scanErr error
				require.NotPanics(t, func() { scanErr = db.QueryRowContext(ctx, tc.query).Scan(&got) })
				require.NoError(t, scanErr)
				require.Equal(t, tc.want, got)
			})
		})
	}
}
