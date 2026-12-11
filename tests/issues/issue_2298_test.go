package issues

import (
	"net"
	"runtime"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
	clickhouse_std_tests "github.com/ClickHouse/clickhouse-go/v2/tests/std"
)

// https://github.com/ClickHouse/clickhouse-go/issues/2298
func Test2298(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	closedAddr := ln.Addr().String()
	require.NoError(t, ln.Close())
	useSSL, err := strconv.ParseBool(clickhouse_tests.GetEnv("CLICKHOUSE_USE_SSL", "false"))
	require.NoError(t, err)

	t.Run("environment", func(t *testing.T) {
		host, port, err := net.SplitHostPort(closedAddr)
		require.NoError(t, err)
		t.Setenv("CLICKHOUSE_USE_DOCKER", "false")
		t.Setenv("CLICKHOUSE_USE_SSL", "false")
		t.Setenv("CLICKHOUSE_HOST", host)
		t.Setenv("CLICKHOUSE_PORT", port)
		_, err = clickhouse_tests.GetTestEnvironment(testSet)
		require.Error(t, err)
	})

	for _, protocol := range []clickhouse.Protocol{clickhouse.Native, clickhouse.HTTP} {
		t.Run(protocol.String(), func(t *testing.T) {
			failing, err := clickhouse.Open(&clickhouse.Options{Addr: []string{closedAddr}, Protocol: protocol})
			require.NoError(t, err)
			t.Cleanup(func() { failing.Close() })
			requireTestFailure(t, func(tb testing.TB) { clickhouse_tests.CheckMinServerServerVersion(tb, failing, 1, 0, 0) })

			failingDB := clickhouse.OpenDB(&clickhouse.Options{Addr: []string{closedAddr}, Protocol: protocol})
			t.Cleanup(func() { failingDB.Close() })
			requireTestFailure(t, func(tb testing.TB) { clickhouse_std_tests.CheckMinServerVersion(tb, failingDB, 1, 0, 0) })

			conn, err := clickhouse_tests.GetConnection(testSet, t, protocol, nil, nil, nil)
			require.NoError(t, err)
			clickhouse_tests.CleanupNativeConn(t, conn)
			require.True(t, clickhouse_tests.CheckMinServerServerVersion(t, conn, 1, 0, 0))
			require.False(t, clickhouse_tests.CheckMinServerServerVersion(t, conn, 999, 0, 0))

			db, err := clickhouse_std_tests.GetDSNConnection(testSet, protocol, useSSL, nil)
			require.NoError(t, err)
			t.Cleanup(func() { db.Close() })
			require.True(t, clickhouse_std_tests.CheckMinServerVersion(t, db, 1, 0, 0))
			require.False(t, clickhouse_std_tests.CheckMinServerVersion(t, db, 999, 0, 0))
		})
	}
}

// requireTestFailure runs check with a testing.TB that records a failure, and requires that
// check failed that TB and stopped it, with no panic.
func requireTestFailure(t *testing.T, check func(testing.TB)) {
	t.Helper()
	rec := &failRecorder{TB: t}
	done := make(chan any)
	returned := false
	// The goroutine ends when check returns, panics, or calls rec.FailNow.
	go func() {
		defer func() { done <- recover() }()
		check(rec)
		returned = true
	}()
	require.Nil(t, <-done, "the check panicked")
	require.True(t, rec.failed, "the check did not fail the test")
	require.False(t, returned, "the check did not stop the test")
}

type failRecorder struct {
	testing.TB
	failed bool
}

func (r *failRecorder) Helper() {}

func (r *failRecorder) Error(...any) { r.failed = true }

func (r *failRecorder) Errorf(string, ...any) { r.failed = true }

func (r *failRecorder) Fatal(...any) { r.FailNow() }

func (r *failRecorder) Fatalf(string, ...any) { r.FailNow() }

func (r *failRecorder) FailNow() {
	r.failed = true
	runtime.Goexit()
}
