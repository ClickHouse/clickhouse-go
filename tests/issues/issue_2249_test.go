package issues

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

func TestIssue2249_JSONTypedPathsIntoMap(t *testing.T) {
	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		conn, err := clickhouse_tests.GetConnection("issues", t, protocol, nil, nil, nil)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })
		if !clickhouse_tests.CheckMinServerServerVersion(conn, 25, 3, 0) {
			t.Skip("JSON is enabled by default on ClickHouse 25.3 and later")
		}

		const query = `SELECT '{"id":17,"label":"book","metadata":{"pages":852,"counts":{"hardcover":3},"editions":[1,2],"author":"Ada"}}'
			::JSON(id UInt8, metadata.pages Int64, metadata.counts Map(String, UInt8), metadata.editions Array(UInt8), metadata.note Nullable(String), metadata.author Nullable(String))`
		metadata := map[string]any{
			"pages":    int64(852),
			"counts":   map[string]uint8{"hardcover": 3},
			"editions": []uint8{1, 2},
			"note":     nil,
			"author":   "Ada",
		}

		var doc map[string]any
		require.NoError(t, conn.QueryRow(t.Context(), query).Scan(&doc))
		require.Equal(t, map[string]any{"id": uint8(17), "label": "book", "metadata": metadata}, doc)

		var product struct {
			Metadata map[string]any `json:"metadata"`
		}
		require.NoError(t, conn.QueryRow(t.Context(), query).Scan(&product))
		require.Equal(t, metadata, product.Metadata)
	})
}
