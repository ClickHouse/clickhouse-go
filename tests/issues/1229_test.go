package issues

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

func Test1229(t *testing.T) {
	const (
		queryTimeout = 4 * time.Second
		concurrency  = 100
	)

	var (
		conn, err = clickhouse_tests.GetConnectionTCPWithOptions("issues", clickhouse.Settings{
			"max_execution_time": 60,
		}, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		}, func(o *clickhouse.Options) {
			o.MaxOpenConns = concurrency
			o.MaxIdleConns = concurrency
		})
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.NoError(t, conn.Close())
	})
	ctx := context.Background()
	const ddl = "CREATE TABLE IF NOT EXISTS test_1229 (`test1` String, `test2` String) Engine = MergeTree ORDER BY tuple()"
	require.NoError(t, conn.Exec(ctx, ddl))

	defer func() {
		require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS test_1229"))
	}()

	const insertQuery = "INSERT INTO test_1229 VALUES ('test1value%d', 'test2value%d')"
	for i := 0; i < concurrency; i++ {
		withTimeoutCtx, cancel := context.WithTimeout(ctx, queryTimeout)
		require.NoError(t, conn.Exec(withTimeoutCtx, fmt.Sprintf(insertQuery, i, i)))
		cancel()
	}

	wg := new(sync.WaitGroup)
	const selectQuery = "SELECT test1, test2 FROM test_1229"
	errTestQueryTimeout := queryTimeoutCause(queryTimeout)
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			withTimeoutCtx, cancel := context.WithTimeoutCause(ctx, queryTimeout, errTestQueryTimeout)
			defer cancel()
			rows, err := conn.Query(withTimeoutCtx, selectQuery)
			// Only close rows after Query succeeds. An error can leave a typed nil in the interface.
			if err != nil {
				if !queryBudgetExceeded(withTimeoutCtx, err) {
					assert.NoErrorf(t, err, "query failed; ctx cause=%v", context.Cause(withTimeoutCtx))
				}
				return
			}
			if closeErr := rows.Close(); closeErr != nil && !queryBudgetExceeded(withTimeoutCtx, closeErr) {
				assert.NoErrorf(t, closeErr, "rows.Close failed; ctx cause=%v", context.Cause(withTimeoutCtx))
			}
		}()
	}

	wg.Wait()

	assert.EventuallyWithT(t, func(ct *assert.CollectT) {
		openConnections := conn.Stats().Open
		assert.Zerof(ct, openConnections, "open connections: %d", openConnections)
	}, time.Second*5, time.Millisecond*10)

	// sleepEachRow runs for about a second, so this budget hits the timeout path
	// on a machine fast enough for the selects above to finish within 4s.
	t.Run("streaming query budget", func(t *testing.T) {
		const budget = 300 * time.Millisecond
		budgetCtx, cancel := context.WithTimeout(ctx, budget)
		defer cancel()

		const streamQuery = "SELECT sleepEachRow(0.001) FROM system.numbers LIMIT 1000 SETTINGS max_block_size=10"
		rows, err := conn.Query(budgetCtx, streamQuery)
		if err == nil {
			err = rows.Close()
		}
		require.Truef(t, queryBudgetExceeded(budgetCtx, err), "expected query budget timeout, got err=%v; ctx cause=%v", err, context.Cause(budgetCtx))

		assert.EventuallyWithT(t, func(ct *assert.CollectT) {
			openConnections := conn.Stats().Open
			assert.Zerof(ct, openConnections, "open connections: %d", openConnections)
		}, time.Second*5, time.Millisecond*10)
	})

	// PrepareBatch holds the single pool slot until Abort, so the second query
	// deterministically expires during acquisition without streaming rows.
	t.Run("acquisition query budget", func(t *testing.T) {
		oneSlotConn, err := clickhouse_tests.GetConnectionTCPWithOptions("issues", clickhouse.Settings{
			"max_execution_time": 60,
		}, nil, &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		}, func(o *clickhouse.Options) {
			o.MaxOpenConns = 1
			o.MaxIdleConns = 1
			if o.DialTimeout < time.Second {
				o.DialTimeout = time.Second
			}
		})
		require.NoError(t, err)
		t.Cleanup(func() {
			assert.NoError(t, oneSlotConn.Close())
		})

		batch, err := oneSlotConn.PrepareBatch(ctx, "INSERT INTO test_1229")
		require.NoError(t, err)
		aborted := false
		t.Cleanup(func() {
			if !aborted {
				assert.NoError(t, batch.Abort())
			}
		})
		require.Equal(t, 1, oneSlotConn.Stats().Open)

		const budget = 50 * time.Millisecond
		cause := queryTimeoutCause(budget)
		budgetCtx, cancel := context.WithTimeoutCause(ctx, budget, cause)
		defer cancel()

		rows, err := oneSlotConn.Query(budgetCtx, selectQuery)
		if rows != nil {
			assert.NoError(t, rows.Close())
		}
		require.Nil(t, rows)
		require.ErrorIs(t, err, cause)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Truef(t, queryBudgetExceeded(budgetCtx, err), "expected acquisition budget timeout, got err=%v; ctx cause=%v", err, context.Cause(budgetCtx))

		require.NoError(t, batch.Abort())
		aborted = true

		assert.EventuallyWithT(t, func(ct *assert.CollectT) {
			openConnections := oneSlotConn.Stats().Open
			assert.Zerof(ct, openConnections, "open connections: %d", openConnections)
		}, time.Second*5, time.Millisecond*10)
	})
}

func TestQueryBudgetExceeded(t *testing.T) {
	const budget = time.Millisecond
	cause := queryTimeoutCause(budget)
	expiredCtx, cancel := context.WithTimeoutCause(context.Background(), budget, cause)
	defer cancel()
	<-expiredCtx.Done()

	t.Run("expired acquisition timeout cause", func(t *testing.T) {
		acquireErr := context.Cause(expiredCtx)
		require.ErrorIs(t, acquireErr, cause)
		require.ErrorIs(t, acquireErr, context.DeadlineExceeded)
		assert.True(t, queryBudgetExceeded(expiredCtx, acquireErr))

		// Mirror acquire deriving a child WithTimeoutCause with DialTimeout.
		acquireCtx, acquireCancel := context.WithTimeoutCause(expiredCtx, time.Second, clickhouse.ErrAcquireConnTimeout)
		defer acquireCancel()
		derivedErr := context.Cause(acquireCtx)
		require.ErrorIs(t, derivedErr, cause)
		assert.True(t, queryBudgetExceeded(expiredCtx, derivedErr))
	})

	t.Run("nil error", func(t *testing.T) {
		assert.False(t, queryBudgetExceeded(expiredCtx, nil))
		assert.False(t, queryBudgetExceeded(context.Background(), nil))
	})

	t.Run("unrelated errors", func(t *testing.T) {
		assert.False(t, queryBudgetExceeded(expiredCtx, errors.New("connection reset by peer")))
		assert.False(t, queryBudgetExceeded(expiredCtx, fmt.Errorf("Test1229: query budget %s exceeded", budget)))
	})

	t.Run("unexpired context", func(t *testing.T) {
		activeCause := queryTimeoutCause(time.Hour)
		activeCtx, activeCancel := context.WithTimeoutCause(context.Background(), time.Hour, activeCause)
		defer activeCancel()

		assert.False(t, queryBudgetExceeded(activeCtx, activeCause))
		assert.False(t, queryBudgetExceeded(activeCtx, context.DeadlineExceeded))
		assert.False(t, queryBudgetExceeded(context.Background(), context.DeadlineExceeded))
	})

	futureCtx, futureCancel := context.WithTimeout(context.Background(), time.Hour)
	defer futureCancel()

	serverException := &clickhouse.Exception{
		Code:    159,
		Name:    "DB::Exception",
		Message: "Timeout exceeded",
	}
	wrappedSocketTimeout := fmt.Errorf("query processing: failed to read packet: %w", &net.OpError{
		Op:  "read",
		Net: "tcp",
		Err: os.ErrDeadlineExceeded,
	})

	cases := []struct {
		name    string
		expired bool
		err     error
		want    bool
	}{
		{
			name:    "server exception on expired context",
			expired: true,
			err:     serverException,
			want:    false,
		},
		{
			name:    "wrapped socket timeout on future deadline",
			expired: false,
			err:     wrappedSocketTimeout,
			want:    false,
		},
		{
			name:    "wrapped socket timeout on expired context",
			expired: true,
			err:     wrappedSocketTimeout,
			want:    true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := futureCtx
			if tc.expired {
				ctx = expiredCtx
			}
			assert.Equal(t, tc.want, queryBudgetExceeded(ctx, tc.err))
		})
	}
}

func queryTimeoutCause(budget time.Duration) error {
	return fmt.Errorf("Test1229: query budget %s exceeded: %w", budget, context.DeadlineExceeded)
}

// queryBudgetExceeded reports whether err is the client query budget expiring:
// the query context is done or its deadline has elapsed, and err is a timeout.
// Cancellation requires a done context. processImpl wraps the socket error,
// so match it with errors.Is and errors.As.
func queryBudgetExceeded(ctx context.Context, err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return ctx.Err() != nil
	}
	if ctx.Err() == nil {
		// The socket deadline can expire before the context timer runs.
		deadline, ok := ctx.Deadline()
		if !ok || time.Now().Before(deadline) {
			return false
		}
	}
	if errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}
