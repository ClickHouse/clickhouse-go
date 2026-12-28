package issues

import (
	"context"
	"io"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
	clickhouse_std_tests "github.com/ClickHouse/clickhouse-go/v2/tests/std"
)

func TestIssue2208(t *testing.T) {
	env, err := GetIssuesTestEnvironment()
	require.NoError(t, err)
	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		settings := clickhouse.Settings{"output_format_native_write_json_as_string": 1}
		opts := clickhouse_tests.ClientOptionsFromEnv(env, settings, protocol == clickhouse.HTTP)
		conn, err := clickhouse.Open(&opts)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })
		db := clickhouse.OpenDB(&opts)
		t.Cleanup(func() { require.NoError(t, db.Close()) })
		if !clickhouse_tests.CheckMinServerServerVersion(t, conn, 25, 6, 0) ||
			!clickhouse_std_tests.CheckMinServerVersion(t, db, 25, 6, 0) {
			t.Skip("flattened JSON serialization requires ClickHouse 25.6")
		}

		const doc = `{"a":7}`
		ctx := context.Background()
		objectCtx := clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{
			"output_format_native_write_json_as_string":                         0,
			"output_format_native_use_flattened_dynamic_and_json_serialization": 1,
		}))
		// Build the destination from the metadata before the first Next call.
		checkScan := func(t *testing.T, rows interface {
			Next() bool
			Scan(...any) error
			Err() error
		}, typ reflect.Type, want any) {
			t.Helper()
			dest := reflect.New(typ)
			require.IsType(t, want, dest.Elem().Interface())
			require.True(t, rows.Next())
			require.NoError(t, rows.Scan(dest.Interface()))
			require.Equal(t, want, dest.Elem().Interface())
			require.False(t, rows.Next())
			require.NoError(t, rows.Err())
		}
		for _, tc := range []struct {
			name  string
			ctx   context.Context
			query string
			want  any
		}{
			{"JSON", ctx, `SELECT '{"a":7}'::JSON`, doc},
			{"Array", ctx, `SELECT ['{"a":7}'::JSON]`, []string{doc}},
			{"Nullable", ctx, `SELECT '{"a":7}'::Nullable(JSON)`, new(doc)},
			{"Null", ctx, `SELECT NULL::Nullable(JSON)`, (*string)(nil)},
			{"Object", objectCtx, `SELECT '{}'::JSON`, *chcol.NewJSON()},
		} {
			t.Run(tc.name+"/ClickHouse", func(t *testing.T) {
				rows, err := conn.Query(tc.ctx, tc.query)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, rows.Close()) })
				typ := rows.ColumnTypes()[0].ScanType()
				require.ErrorIs(t, rows.Scan(reflect.New(typ).Interface()), io.EOF)
				checkScan(t, rows, typ, tc.want)
			})
			t.Run(tc.name+"/database_sql", func(t *testing.T) {
				rows, err := db.QueryContext(tc.ctx, tc.query)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, rows.Close()) })
				types, err := rows.ColumnTypes()
				require.NoError(t, err)
				checkScan(t, rows, types[0].ScanType(), tc.want)
			})
		}
	})
}
