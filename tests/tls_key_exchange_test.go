package tests

import (
	"context"
	"crypto/tls"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
)

// TestCloudTLSKeyExchange checks that the default TLS settings of the client use TLS 1.3 and the
// hybrid post-quantum key exchange group X25519MLKEM768 with ClickHouse Cloud.
// Every Go version that go.mod allows offers X25519MLKEM768 by default, so the test has no runtime skip.
// It fails when a handshake uses another group: for example, with a Cloud service that selects a
// classical group, or with GODEBUG=tlsmlkem=0.
func TestCloudTLSKeyExchange(t *testing.T) {
	SkipNotCloud(t)
	env, err := GetTestEnvironment(testSet)
	require.NoError(t, err)

	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		opts := ClientOptionsFromEnv(env, clickhouse.Settings{}, protocol == clickhouse.HTTP)
		require.NotNil(t, opts.TLS, "the test needs CLICKHOUSE_USE_SSL=true")
		var (
			mu     sync.Mutex
			states []tls.ConnectionState
		)
		// Only records each handshake. The key exchange settings of the client stay unchanged.
		opts.TLS.VerifyConnection = func(state tls.ConnectionState) error {
			mu.Lock()
			defer mu.Unlock()
			states = append(states, state)
			return nil
		}
		conn, err := clickhouse.Open(&opts)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		require.NoError(t, conn.Ping(context.Background()))

		mu.Lock()
		defer mu.Unlock()
		require.NotEmpty(t, states, "no TLS handshake")
		for _, state := range states {
			t.Logf("TLS version %s, key exchange group %s", tls.VersionName(state.Version), state.CurveID)
			require.Equal(t, tls.VersionName(tls.VersionTLS13), tls.VersionName(state.Version))
			require.Equal(t, tls.X25519MLKEM768.String(), state.CurveID.String())
		}
	})
}
