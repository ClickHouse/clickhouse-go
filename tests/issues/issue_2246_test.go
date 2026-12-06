package issues

import (
	"context"
	"crypto/tls"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
	clickhouse_std_tests "github.com/ClickHouse/clickhouse-go/v2/tests/std"
)

// Test2246_BindDSTRepeatedHour verifies that client-side parameter binding keeps
// the exact instant for a time.Time in the second occurrence of a DST fall-back
// repeated hour across native, HTTP, and database/sql.
// See https://github.com/ClickHouse/clickhouse-go/issues/2246.
func Test2246_BindDSTRepeatedHour(t *testing.T) {
	useSSL, err := strconv.ParseBool(clickhouse_tests.GetEnv("CLICKHOUSE_USE_SSL", "false"))
	require.NoError(t, err)
	var tlsConfig *tls.Config
	if useSSL {
		tlsConfig = &tls.Config{}
	}

	berlin, err := time.LoadLocation("Europe/Berlin")
	require.NoError(t, err)
	newYork, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	lordHowe, err := time.LoadLocation("Australia/Lord_Howe")
	require.NoError(t, err)

	berlinFirst := time.Date(2024, 10, 27, 0, 30, 0, 123456789, time.UTC).In(berlin)
	berlinSecond := time.Date(2024, 10, 27, 1, 30, 0, 123456789, time.UTC).In(berlin)
	nyFirst := time.Date(2024, 11, 3, 5, 30, 0, 0, time.UTC).In(newYork)
	nySecond := time.Date(2024, 11, 3, 6, 30, 0, 0, time.UTC).In(newYork)
	lhFirst := time.Date(2024, 4, 6, 14, 45, 0, 0, time.UTC).In(lordHowe)
	lhSecond := time.Date(2024, 4, 6, 15, 15, 0, 0, time.UTC).In(lordHowe)

	ctx := context.Background()

	for _, protocol := range []clickhouse.Protocol{clickhouse.Native, clickhouse.HTTP} {
		t.Run("native/"+protocol.String(), func(t *testing.T) {
			conn, err := clickhouse_tests.GetConnection("issues", t, protocol, nil, nil, nil)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })

			runDSTSelectAssertions(t, func(dest any, query string, args ...any) error {
				return conn.QueryRow(ctx, query, args...).Scan(dest)
			}, berlinFirst, berlinSecond, nyFirst, nySecond, lhFirst, lhSecond)

			tableName := fmt.Sprintf("test_2246_native_%v", protocol)
			require.NoError(t, conn.Exec(ctx, fmt.Sprintf(
				"CREATE TABLE %s (id UInt8, d DateTime('Europe/Berlin'), d3 DateTime64(3, 'Europe/Berlin')) ENGINE = MergeTree ORDER BY id",
				tableName)))
			t.Cleanup(func() {
				if err := conn.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", tableName)); err != nil {
					t.Logf("DROP TABLE %s failed: %v", tableName, err)
				}
			})

			require.NoError(t, conn.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (1, @d, @d3)", tableName),
				clickhouse.Named("d", berlinFirst), clickhouse.DateNamed("d3", berlinFirst, clickhouse.MilliSeconds)))
			require.NoError(t, conn.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (2, @d, @d3)", tableName),
				clickhouse.Named("d", berlinSecond), clickhouse.DateNamed("d3", berlinSecond, clickhouse.MilliSeconds)))
			require.NoError(t, conn.Exec(ctx, fmt.Sprintf("INSERT INTO %s VALUES (3, ?, ?)", tableName),
				berlinSecond, berlinSecond))

			var id uint8
			var gotSec uint32
			var gotMilli int64
			require.NoError(t, conn.QueryRow(ctx,
				fmt.Sprintf("SELECT id, toUnixTimestamp(d), toUnixTimestamp64Milli(d3) FROM %s WHERE d = ? ORDER BY id LIMIT 1", tableName),
				berlinSecond).Scan(&id, &gotSec, &gotMilli))
			assert.Equal(t, uint8(2), id)
			assert.Equal(t, uint32(berlinSecond.Unix()), gotSec)
			assert.Equal(t, berlinSecond.UnixMilli(), gotMilli)

			var count uint64
			require.NoError(t, conn.QueryRow(ctx,
				fmt.Sprintf("SELECT count() FROM %s WHERE d = ?", tableName),
				berlinSecond).Scan(&count))
			assert.Equal(t, uint64(2), count)
		})

		t.Run("std/"+protocol.String(), func(t *testing.T) {
			db, err := clickhouse_std_tests.GetOpenDBConnection("issues", protocol, nil, tlsConfig, nil)
			require.NoError(t, err)
			t.Cleanup(func() { db.Close() })

			runDSTSelectAssertions(t, func(dest any, query string, args ...any) error {
				return db.QueryRowContext(ctx, query, args...).Scan(dest)
			}, berlinFirst, berlinSecond, nyFirst, nySecond, lhFirst, lhSecond)
		})
	}
}

func runDSTSelectAssertions(
	t *testing.T,
	queryRow queryRowFunc,
	berlinFirst, berlinSecond, nyFirst, nySecond, lhFirst, lhSecond time.Time,
) {
	t.Helper()

	for _, tc := range []struct {
		name string
		val  time.Time
	}{
		{"berlin_first", berlinFirst},
		{"berlin_second", berlinSecond},
		{"new_york_first", nyFirst},
		{"new_york_second", nySecond},
		{"lord_howe_first", lhFirst},
		{"lord_howe_second", lhSecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got uint32
			require.NoError(t, queryRow(&got, "SELECT toUnixTimestamp(?)", tc.val))
			assert.Equal(t, uint32(tc.val.Unix()), got)

			got = 0
			require.NoError(t, queryRow(&got, "SELECT toUnixTimestamp(@p)", clickhouse.Named("p", tc.val)))
			assert.Equal(t, uint32(tc.val.Unix()), got)
		})
	}

	t.Run("DateNamed_scales", func(t *testing.T) {
		var gotMilli int64
		require.NoError(t, queryRow(&gotMilli, "SELECT toUnixTimestamp64Milli(@p)",
			clickhouse.DateNamed("p", berlinSecond, clickhouse.MilliSeconds)))
		assert.Equal(t, berlinSecond.UnixMilli(), gotMilli)

		var gotMicro int64
		require.NoError(t, queryRow(&gotMicro, "SELECT toUnixTimestamp64Micro(@p)",
			clickhouse.DateNamed("p", berlinSecond, clickhouse.MicroSeconds)))
		assert.Equal(t, berlinSecond.UnixMicro(), gotMicro)

		var gotNano int64
		require.NoError(t, queryRow(&gotNano, "SELECT toUnixTimestamp64Nano(@p)",
			clickhouse.DateNamed("p", berlinSecond, clickhouse.NanoSeconds)))
		assert.Equal(t, berlinSecond.UnixNano(), gotNano)
	})
}
