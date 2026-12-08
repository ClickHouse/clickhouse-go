package issues

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// TestIssue2260 covers the type names that an application writes with whitespace
// after "(" or before ")". ClickHouse reads such a name as the type without the
// whitespace, so the client has to read it that way too. The driver answered
// `unsupported column type " Int8 "` for `Nullable( Int8 )`, and gave the same
// class of error for the other wrapped types.
func TestIssue2260(t *testing.T) {
	env, err := GetIssuesTestEnvironment()
	require.NoError(t, err)
	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		opts := clickhouse_tests.ClientOptionsFromEnv(env, clickhouse.Settings{}, protocol == clickhouse.HTTP)
		opts.MaxOpenConns, opts.MaxIdleConns = 1, 1

		conn, err := clickhouse.Open(&opts)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })

		ctx := context.Background()
		// The HTTP protocol takes the column names and types from the application,
		// so the client parses the type name there. The native protocol reads them
		// from the server, and the server writes no such whitespace.
		if protocol == clickhouse.HTTP {
			ctx = clickhouse.Context(ctx, clickhouse.WithColumnNamesAndTypes([]clickhouse.ColumnNameAndType{
				{Name: "v", Type: "Nullable( Int8 )"},
				{Name: "s", Type: "LowCardinality( String )"},
				{Name: "a", Type: "Array(Int8 )"},
				{Name: "f", Type: "FixedString( 4 )"},
			}))
		}

		batch, err := conn.PrepareBatch(ctx,
			"INSERT INTO function null('v Nullable(Int8), s LowCardinality(String), a Array(Int8), f FixedString(4)')")
		require.NoError(t, err)
		require.NoError(t, batch.Append(int8(1), "x", []int8{1, 2}, "abcd"))
		require.NoError(t, batch.Send())
	})
}
