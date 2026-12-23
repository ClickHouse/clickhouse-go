package std

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// TestStdGetPasswordRotation changes the password of a user while a sql.DB is open.
func TestStdGetPasswordRotation(t *testing.T) {
	for name, protocol := range map[string]clickhouse.Protocol{"Native": clickhouse.Native, "HTTP": clickhouse.HTTP} {
		t.Run(name, func(t *testing.T) {
			env, err := GetStdTestEnvironment()
			require.NoError(t, err)
			ctx := context.Background()

			admin, err := GetOpenDBConnection(testSet, clickhouse.Native, nil, nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { admin.Close() })

			username := fmt.Sprintf("std_get_password_user_%s", clickhouse_tests.RandAsciiString(6))
			first := clickhouse_tests.RandAsciiString(10) + "1#"
			second := clickhouse_tests.RandAsciiString(10) + "2@:/"
			_, err = admin.ExecContext(ctx, fmt.Sprintf("CREATE USER %s IDENTIFIED BY '%s'", username, first))
			require.NoError(t, err)
			t.Cleanup(func() {
				if _, err := admin.ExecContext(ctx, fmt.Sprintf("DROP USER IF EXISTS %s", username)); err != nil {
					t.Logf("DROP USER %s failed: %v", username, err)
				}
			})

			var password atomic.Value
			password.Store(first)

			opts := clickhouse_tests.ClientOptionsFromEnv(env, nil, protocol == clickhouse.HTTP)
			opts.Auth.Database = ""
			opts.Auth.Username = username
			opts.Auth.Password = ""
			opts.GetPassword = func(context.Context) (string, error) {
				return password.Load().(string), nil
			}
			db := clickhouse.OpenDB(&opts)
			t.Cleanup(func() { db.Close() })
			require.NoError(t, db.PingContext(ctx))

			_, err = admin.ExecContext(ctx, fmt.Sprintf("ALTER USER %s IDENTIFIED BY '%s'", username, second))
			require.NoError(t, err)
			password.Store(second)

			// Hold the pooled connection, so the next query opens a new one.
			held, err := db.Conn(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { held.Close() })

			var user string
			require.NoError(t, db.QueryRowContext(ctx, "SELECT currentUser()").Scan(&user))
			require.Equal(t, username, user)
		})
	}
}
