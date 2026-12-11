package issues

import (
	"context"
	"database/sql/driver"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
	clickhouse_std_tests "github.com/ClickHouse/clickhouse-go/v2/tests/std"
)

// jsonText2222 is a driver.Valuer that returns nil for an empty string.
type jsonText2222 string

func (j jsonText2222) Value() (driver.Value, error) {
	if j == "" {
		return nil, nil
	}
	return string(j), nil
}

type row2222 struct {
	id     uint8
	isNull uint8
	text   string
}

// Test2222 verifies that a driver.Valuer that returns nil is inserted as NULL into a
// Nullable(JSON) column.
// See https://github.com/ClickHouse/clickhouse-go/issues/2222.
func Test2222(t *testing.T) {
	env, err := GetIssuesTestEnvironment()
	require.NoError(t, err)

	const doc = `{"name":"east"}`
	// a NULL first row latches string serialization
	values := []jsonText2222{"", doc, ""}
	want := []row2222{{0, 1, ""}, {1, 0, doc}, {2, 1, ""}}
	const createTable = "CREATE TABLE %s (id UInt8, c Nullable(JSON)) ENGINE = MergeTree ORDER BY id"
	const selectRows = "SELECT id, c IS NULL, ifNull(toString(c), '') FROM %s ORDER BY id"

	clickhouse_tests.TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		settings := clickhouse_tests.TestClientDefaultSettings(env)
		settings["allow_experimental_json_type"] = 1
		opts := clickhouse_tests.ClientOptionsFromEnv(env, settings, protocol == clickhouse.HTTP)
		ctx := context.Background()

		t.Run("ClickHouse", func(t *testing.T) {
			conn, err := clickhouse.Open(&opts)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })
			if !clickhouse_tests.CheckMinServerServerVersion(conn, 25, 2, 0) {
				t.Skip("Nullable(JSON) requires ClickHouse 25.2")
			}

			table := fmt.Sprintf("test_2222_%s_api", protocol)
			require.NoError(t, conn.Exec(ctx, fmt.Sprintf(createTable, table)))
			t.Cleanup(func() {
				if err := conn.Exec(ctx, "DROP TABLE IF EXISTS "+table); err != nil {
					t.Logf("DROP TABLE %s failed: %v", table, err)
				}
			})

			batch, err := conn.PrepareBatch(ctx, "INSERT INTO "+table)
			require.NoError(t, err)
			for i, v := range values {
				require.NoError(t, batch.Append(uint8(i), v))
			}
			require.NoError(t, batch.Send())

			rows, err := conn.Query(ctx, fmt.Sprintf(selectRows, table))
			require.NoError(t, err)
			t.Cleanup(func() { rows.Close() })
			var got []row2222
			for rows.Next() {
				var r row2222
				require.NoError(t, rows.Scan(&r.id, &r.isNull, &r.text))
				got = append(got, r)
			}
			require.NoError(t, rows.Err())
			assert.Equal(t, want, got)
		})

		t.Run("database_sql", func(t *testing.T) {
			db := clickhouse.OpenDB(&opts)
			t.Cleanup(func() { db.Close() })
			if !clickhouse_std_tests.CheckMinServerVersion(db, 25, 2, 0) {
				t.Skip("Nullable(JSON) requires ClickHouse 25.2")
			}

			table := fmt.Sprintf("test_2222_%s_std", protocol)
			_, err := db.ExecContext(ctx, fmt.Sprintf(createTable, table))
			require.NoError(t, err)
			t.Cleanup(func() {
				if _, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS "+table); err != nil {
					t.Logf("DROP TABLE %s failed: %v", table, err)
				}
			})

			tx, err := db.BeginTx(ctx, nil)
			require.NoError(t, err)
			stmt, err := tx.PrepareContext(ctx, "INSERT INTO "+table)
			require.NoError(t, err)
			for i, v := range values {
				_, err := stmt.ExecContext(ctx, uint8(i), v)
				require.NoError(t, err)
			}
			require.NoError(t, tx.Commit())

			rows, err := db.QueryContext(ctx, fmt.Sprintf(selectRows, table))
			require.NoError(t, err)
			t.Cleanup(func() { rows.Close() })
			var got []row2222
			for rows.Next() {
				var r row2222
				require.NoError(t, rows.Scan(&r.id, &r.isNull, &r.text))
				got = append(got, r)
			}
			require.NoError(t, rows.Err())
			assert.Equal(t, want, got)
		})
	})
}
