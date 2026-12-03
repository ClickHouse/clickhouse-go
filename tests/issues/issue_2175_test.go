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

// Test2175 verifies that a Named string for a {name:Identifier} placeholder reaches the server as
// written, so the identifier is the one the caller passed.
// See https://github.com/ClickHouse/clickhouse-go/issues/2175.
func Test2175(t *testing.T) {
	testEnv, err := clickhouse_tests.GetTestEnvironment("issues")
	require.NoError(t, err)

	names := []string{"plain", `e\f`, "a\tb", "a\nb", `a\\b`, `a\tb`, "a`b", `a"b`, "a'b"}

	for _, protocol := range []clickhouse.Protocol{clickhouse.Native, clickhouse.HTTP} {
		t.Run(fmt.Sprintf("%v", protocol), func(t *testing.T) {
			conn, err := clickhouse_tests.GetConnection("issues", t, protocol, clickhouse_tests.TestClientDefaultSettings(testEnv), nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })
			ctx := context.Background()

			for _, name := range names {
				t.Run(name, func(t *testing.T) {
					rows, err := conn.Query(ctx, "SELECT 1 AS {name:Identifier}", clickhouse.Named("name", name))
					require.NoError(t, err)
					t.Cleanup(func() { rows.Close() })
					assert.Equal(t, []string{name}, rows.Columns())
				})
			}

			// A parameter of another type still takes the text form with escapes.
			var got string
			require.NoError(t, conn.QueryRow(ctx, "SELECT {v:String}", clickhouse.Named("v", "a\tb\\c")).Scan(&got))
			assert.Equal(t, "a\tb\\c", got)
		})
	}
}

// Test2175JSONPath reads a JSON path named by a Named string, the case from the issue.
func Test2175JSONPath(t *testing.T) {
	clickhouse_tests.SkipOnCloud(t, "JSON tests do not run on cloud")
	testEnv, err := clickhouse_tests.GetTestEnvironment("issues")
	require.NoError(t, err)

	for _, protocol := range []clickhouse.Protocol{clickhouse.Native, clickhouse.HTTP} {
		t.Run(fmt.Sprintf("%v", protocol), func(t *testing.T) {
			conn, err := clickhouse_tests.GetConnection("issues", t, protocol, clickhouse_tests.TestClientDefaultSettings(testEnv), nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })
			if !clickhouse_tests.CheckMinServerServerVersion(conn, 24, 8, 0) {
				t.Skip("unsupported clickhouse version for JSON type")
			}
			ctx := context.Background()

			tableName := fmt.Sprintf("test_2175_%v", protocol)
			require.NoError(t, conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (attributes JSON) ENGINE = MergeTree ORDER BY tuple()", tableName)))
			t.Cleanup(func() {
				if err := conn.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", tableName)); err != nil {
					t.Logf("DROP TABLE %s failed: %v", tableName, err)
				}
			})
			require.NoError(t, conn.Exec(ctx, fmt.Sprintf(`INSERT INTO %s FORMAT JSONEachRow {"attributes": {"e\\f": 3}}`, tableName)))
			var v *int64
			require.NoError(t, conn.QueryRow(ctx,
				fmt.Sprintf("SELECT attributes.{name:Identifier}::Nullable(Int64) FROM %s", tableName),
				clickhouse.Named("name", `e\f`)).Scan(&v))
			require.NotNil(t, v)
			assert.Equal(t, int64(3), *v)
		})
	}
}
