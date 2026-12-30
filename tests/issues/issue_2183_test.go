package issues

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// Test2183 verifies that a session query whose context is cancelled does not
// leave its session locked. Over HTTP, the server keeps running the query
// after the client goes away, so without the fix the next request in the
// session fails with SESSION_IS_LOCKED (code 373).
// See https://github.com/ClickHouse/clickhouse-go/issues/2183.
func Test2183(t *testing.T) {
	if clickhouse_tests.CloudClickHouse {
		// Behind the Cloud load balancer, the KILL QUERY can reach a replica
		// that is not running the query, so the fix is best effort there.
		t.Skip("KILL QUERY is best effort behind a load balancer")
	}
	testEnv, err := clickhouse_tests.GetTestEnvironment("issues")
	require.NoError(t, err)

	settings := clickhouse_tests.TestClientDefaultSettings(testEnv)
	settings["session_id"] = fmt.Sprintf("test_2183_%d", time.Now().UnixNano())
	options := clickhouse_tests.ClientOptionsFromEnv(testEnv, settings, true)
	// clickhouse.Open, not GetConnection: GetConnection retries on code 373
	// over HTTP, which would hide this bug.
	conn, err := clickhouse.Open(&options)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	run := map[string]func(ctx context.Context) error{
		"exec": func(ctx context.Context) error {
			return conn.Exec(ctx, "SELECT sleepEachRow(1) FROM numbers(4) SETTINGS max_block_size = 1")
		},
		"query": func(ctx context.Context) error {
			rows, err := conn.Query(ctx, "SELECT sleepEachRow(1) FROM numbers(4) SETTINGS max_block_size = 1")
			if err != nil {
				return err
			}
			for rows.Next() {
				// Read until the context timeout stops the stream.
			}
			if err := rows.Err(); err != nil {
				return err
			}
			return rows.Close()
		},
	}
	for name, slow := range run {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()
			err := slow(ctx)
			require.Error(t, err)
			require.True(t, errors.Is(err, context.DeadlineExceeded), "the caller gets the context error, got %v", err)

			// The next query in the same session must not fail with SESSION_IS_LOCKED.
			var one uint8
			require.NoError(t, conn.QueryRow(context.Background(), "SELECT 1").Scan(&one))
			require.Equal(t, uint8(1), one)
		})
	}
}
