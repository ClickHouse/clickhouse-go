package tests

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
)

// TestCloudTLSKeyExchange checks that the default TLS settings of the client use TLS 1.3 and the
// hybrid post-quantum key exchange group X25519MLKEM768 with ClickHouse Cloud.
// Every Go version that go.mod allows offers X25519MLKEM768 by default, so a Cloud service that
// selects a classical group fails the test. Only a Go runtime whose defaults do not offer the group
// (for example, with GODEBUG=tlsmlkem=0) skips.
func TestCloudTLSKeyExchange(t *testing.T) {
	SkipNotCloud(t)
	if !runtimeOffersHybridGroup(t) {
		t.Skipf("%s does not offer X25519MLKEM768 (for example, because of GODEBUG=tlsmlkem=0)", runtime.Version())
	}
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

// errClientHelloRead stops the handshake of runtimeOffersHybridGroup after the ClientHello.
var errClientHelloRead = errors.New("the probe needs only the ClientHello")

// runtimeOffersHybridGroup reports whether the default TLS settings of the Go runtime offer
// X25519MLKEM768 in the ClientHello. The handshake runs in memory and stops after the ClientHello.
func runtimeOffersHybridGroup(t *testing.T) bool {
	t.Helper()
	clientConn, serverConn := net.Pipe()
	// Also ends the client handshake when a require below stops the test.
	defer serverConn.Close()
	deadline := time.Now().Add(10 * time.Second)
	require.NoError(t, clientConn.SetDeadline(deadline))
	require.NoError(t, serverConn.SetDeadline(deadline))
	clientErr := make(chan error, 1)
	// The goroutine ends when the client handshake fails: the server stops it after the
	// ClientHello, the server end of the pipe closes, or the deadline passes.
	go func() {
		client := tls.Client(clientConn, &tls.Config{ServerName: "localhost"})
		clientErr <- errors.Join(client.Handshake(), clientConn.Close())
	}()
	var offered []tls.CurveID
	server := tls.Server(serverConn, &tls.Config{
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			offered = hello.SupportedCurves
			return nil, errClientHelloRead
		},
	})
	require.ErrorIs(t, server.Handshake(), errClientHelloRead)
	require.NoError(t, serverConn.Close())
	require.Error(t, <-clientErr)
	return slices.Contains(offered, tls.X25519MLKEM768)
}
