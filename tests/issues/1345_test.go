package issues

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/tests"
)

func TestIssue1345(t *testing.T) {
	ctx := context.Background()

	conn, err := tests.GetConnectionTCP("issues", nil, nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	// The database name keeps the special characters of the issue and gets a suffix for each
	// run, so that two runs on one server (two CI runs on one ClickHouse Cloud service) do not
	// drop the database of the other run. CREATE DATABASE has no IF NOT EXISTS: a name that
	// another run uses fails here, before the cleanup that drops the database is registered.
	database := "_test_1345#$.ДБ_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	table := fmt.Sprintf("`%s`.`2. Таблица №2`", database)

	require.NoError(t, conn.Exec(ctx, fmt.Sprintf("CREATE DATABASE `%s`", database)))
	t.Cleanup(func() {
		require.NoError(t, conn.Exec(ctx, fmt.Sprintf("DROP DATABASE IF EXISTS `%s`", database)))
	})

	require.NoError(t, conn.Exec(ctx, "CREATE  TABLE  IF NOT EXISTS "+table+" (i UInt64, s String) ENGINE = MergeTree ORDER BY tuple()"))

	batch, err := conn.PrepareBatch(ctx, "INSERT INTO "+table)
	require.NoError(t, err)

	var (
		i = uint64(32)
		s = "b"
	)

	err = batch.Append(i, s)
	require.NoError(t, err)

	err = batch.Send()
	require.NoError(t, err)

	rows, err := conn.Query(ctx, "SELECT * FROM "+table)
	require.NoError(t, err)

	require.True(t, rows.Next())

	var (
		actualInt uint64
		actualStr string
	)
	err = rows.Scan(&actualInt, &actualStr)
	require.NoError(t, err)

	require.Equal(t, i, actualInt)
	require.Equal(t, s, actualStr)

	require.NoError(t, rows.Close())
	require.NoError(t, rows.Err())
}
