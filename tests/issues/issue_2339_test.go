package issues

import (
	"testing"

	"github.com/stretchr/testify/require"

	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// https://github.com/ClickHouse/clickhouse-go/issues/2339
func Test2339(t *testing.T) {
	for _, name := range []string{"CLICKHOUSE_PORT", "CLICKHOUSE_HTTP_PORT", "CLICKHOUSE_SSL_PORT", "CLICKHOUSE_HTTPS_PORT"} {
		for _, value := range []string{"9000x", ""} {
			t.Run(name+"="+value, func(t *testing.T) {
				t.Setenv(name, value)
				_, err := clickhouse_tests.GetExternalTestEnvironment(testSet)
				require.ErrorContains(t, err, name)
				require.ErrorContains(t, err, "invalid syntax")
			})
		}
	}
}
