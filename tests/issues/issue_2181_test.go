package issues

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// Test2181 verifies that a columnar Append of a
// [][]byte value longer than FixedString(N) returns an error, and is not cut
// to N bytes and stored.
func Test2181(t *testing.T) {
	testEnv, err := clickhouse_tests.GetTestEnvironment("issues")
	require.NoError(t, err)
	for _, protocol := range []clickhouse.Protocol{clickhouse.Native, clickhouse.HTTP} {
		t.Run(fmt.Sprintf("%v", protocol), func(t *testing.T) {
			conn, err := clickhouse_tests.GetConnection("issues", t, protocol, clickhouse_tests.TestClientDefaultSettings(testEnv), nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })
			ctx := context.Background()

			table := fmt.Sprintf("test_2181_%v", protocol)
			require.NoError(t, conn.Exec(ctx, "CREATE TABLE "+table+" (x FixedString(16)) Engine MergeTree() ORDER BY tuple()"))
			t.Cleanup(func() { _ = conn.Exec(ctx, "DROP TABLE IF EXISTS "+table) })

			batch, err := conn.PrepareBatch(ctx, "INSERT INTO "+table)
			require.NoError(t, err)
			err = batch.Column(0).Append([][]byte{[]byte("this is NOT the correct length.")})
			if err == nil {
				require.NoError(t, batch.Send())
				var stored string
				require.NoError(t, conn.QueryRow(ctx, "SELECT x FROM "+table).Scan(&stored))
				t.Fatalf("Append returned nil; the server stored %q", stored)
			}
			require.ErrorContains(t, err, "exceeds FixedString(16) capacity")
			require.NoError(t, batch.Abort())
		})
	}
}
