package tests

import (
	"context"
	"fmt"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
)

// TestCreateAndDropDatabases checks the helpers that create and drop the databases of a test
// run. createDatabases creates each database, and when a CREATE fails, it drops the databases
// that it created and keeps a database that existed before. dropDatabases drops each database.
// On an external server (ClickHouse Cloud), nothing else drops these databases.
func TestCreateAndDropDatabases(t *testing.T) {
	// A failed query closes the connection. On a service with more than one replica, the
	// checks after it can then go to a replica that does not see the DDL yet.
	SkipOnCloud(t, "a check after DDL can go to a replica that does not see the DDL yet")
	conn, err := GetConnectionTCP(testSet, nil, nil, nil)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	ctx := context.Background()

	env := ClickHouseTestEnvironment{Database: "clickhouse-go-create-databases-" + uuid.NewString()}
	databases := env.databases()
	require.Equal(t, []string{env.DatabaseFor(clickhouse.Native), env.DatabaseFor(clickhouse.HTTP)}, databases)
	t.Cleanup(func() {
		for _, database := range databases {
			assert.NoError(t, conn.Exec(ctx, fmt.Sprintf("DROP DATABASE IF EXISTS `%s`", database)))
		}
	})
	exists := func(t *testing.T, database string) bool {
		t.Helper()
		var count uint64
		require.NoError(t, conn.QueryRow(ctx, "SELECT count() FROM system.databases WHERE name = ?", database).Scan(&count))
		return count == 1
	}

	require.NoError(t, createDatabases(ctx, conn, databases))
	for _, database := range databases {
		assert.True(t, exists(t, database), database)
	}
	require.NoError(t, dropDatabases(ctx, conn, databases))
	for _, database := range databases {
		assert.False(t, exists(t, database), database)
	}

	// The second CREATE fails, because its database exists.
	require.NoError(t, conn.Exec(ctx, fmt.Sprintf("CREATE DATABASE `%s`", databases[1])))
	err = createDatabases(ctx, conn, databases)
	var exception *clickhouse.Exception
	require.ErrorAs(t, err, &exception)
	assert.Equal(t, int32(82), exception.Code) // DATABASE_ALREADY_EXISTS
	assert.False(t, exists(t, databases[0]), "the database that createDatabases created must be dropped")
	assert.True(t, exists(t, databases[1]), "the database that existed before must stay")
}
