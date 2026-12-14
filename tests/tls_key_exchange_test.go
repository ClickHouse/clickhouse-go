package tests

import (
	"context"
	"crypto/tls"
	"os"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
)

const (
	// envExpectTLS13 turns TestTLSKeyExchange on for a server that is not
	// ClickHouse Cloud: with CH_EXPECT_TLS13=1, the TLS handshake with the
	// server must use TLS 1.3.
	envExpectTLS13 = "CH_EXPECT_TLS13"
	// envExpectHybridKEX turns the strict mode of TestTLSKeyExchange on: with
	// CH_EXPECT_HYBRID_KEX=1, the TLS handshake must also use a hybrid
	// post-quantum key exchange.
	envExpectHybridKEX = "CH_EXPECT_HYBRID_KEX"
)

// hybridKeyExchanges are the hybrid post-quantum key exchanges of crypto/tls.
var hybridKeyExchanges = []tls.CurveID{tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024}

// cloudHostName matches a ClickHouse Cloud host name, for example in the
// names of a certificate.
var cloudHostName = regexp.MustCompile(`(?i)[a-z0-9*.-]+\.(clickhouse\.cloud|clickhouse-staging\.com)`)

// TestTLSKeyExchange connects to the server over native TLS and over HTTPS,
// with the TLS configuration of the other tests: the default key exchange
// settings of crypto/tls. It runs on ClickHouse Cloud, or when
// CH_EXPECT_TLS13 or CH_EXPECT_HYBRID_KEX is set, because a self-hosted
// server can allow only TLS 1.2.
//
// The handshake must use TLS 1.3. The test passes with the hybrid group
// X25519MLKEM768 and with a classical group, because the server selects the
// group: an endpoint that does not offer the hybrid group yet must not fail
// the test. In strict mode, the key exchange must be hybrid.
//
// Go offers X25519MLKEM768 by default since Go 1.24, and go.mod requires a
// newer Go, so each runtime that builds this test has hybrid support.
//
// The test logs one PQ-TLS line for each TLS connection, with the same keys
// as the tests of the other ClickHouse clients. No message of the test names
// the host or the user.
func TestTLSKeyExchange(t *testing.T) {
	expectTLS13 := CloudClickHouse || envFlag(t, envExpectTLS13)
	strict := envFlag(t, envExpectHybridKEX)
	if !expectTLS13 && !strict {
		t.Skipf("runs on ClickHouse Cloud, or with %s=1", envExpectTLS13)
	}
	useSSL, err := strconv.ParseBool(GetEnv("CLICKHOUSE_USE_SSL", "false"))
	require.NoError(t, err)
	if !useSSL {
		t.Fatalf("the TLS handshake check needs CLICKHOUSE_USE_SSL=true")
	}
	env, err := GetNativeTestEnvironment()
	require.NoError(t, err)
	redact := func(e error) string {
		msg := e.Error()
		for _, s := range []string{env.Host, env.Username, env.Password} {
			if s != "" {
				msg = strings.ReplaceAll(msg, s, "<redacted>")
			}
		}
		return cloudHostName.ReplaceAllString(msg, "<redacted>")
	}
	strictFlag := 0
	if strict {
		strictFlag = 1
	}

	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		useHTTP := protocol == clickhouse.HTTP
		logProtocol := "native"
		if useHTTP {
			logProtocol = "https"
		}
		opts := ClientOptionsFromEnv(env, nil, useHTTP)
		require.NotNil(t, opts.TLS)
		// VerifyConnection only records the state of each handshake. It does
		// not change the key exchange settings of the connection. In TLS 1.3,
		// the key exchange comes before the certificate, so the state has the
		// group. In TLS 1.2, it comes after, so the group is logged as unknown.
		var (
			mu     sync.Mutex
			states []tls.ConnectionState
		)
		opts.TLS.VerifyConnection = func(state tls.ConnectionState) error {
			mu.Lock()
			defer mu.Unlock()
			states = append(states, state)
			return nil
		}

		conn, err := clickhouse.Open(&opts)
		if err != nil {
			t.Fatalf("open: %s", redact(err))
		}
		t.Cleanup(func() {
			if closeErr := conn.Close(); closeErr != nil {
				t.Errorf("close: %s", redact(closeErr))
			}
		})
		if err := conn.Ping(context.Background()); err != nil {
			t.Fatalf("ping: %s", redact(err))
		}

		mu.Lock()
		handshakes := slices.Clone(states)
		mu.Unlock()
		require.NotEmpty(t, handshakes, "the client made no TLS handshake")
		for _, state := range handshakes {
			t.Logf("PQ-TLS protocol=%s tls=%s group=%s hybrid_support=yes stack=Go %s crypto/tls cloud=%s strict=%d",
				logProtocol,
				tlsVersionName(state.Version),
				keyExchangeGroupName(state.CurveID),
				strings.TrimPrefix(runtime.Version(), "go"),
				cloudProviderRegion(env.Host),
				strictFlag,
			)
		}
		for _, state := range handshakes {
			require.Equal(t, uint16(tls.VersionTLS13), state.Version,
				"TLS version is %s, want TLSv1.3", tlsVersionName(state.Version))
			if strict && !slices.Contains(hybridKeyExchanges, state.CurveID) {
				t.Fatalf("key exchange group is %s, want a hybrid post-quantum group such as X25519MLKEM768 (%s=1)",
					keyExchangeGroupName(state.CurveID), envExpectHybridKEX)
			}
		}
	})
}

// envFlag returns the value of a boolean environment variable, and false if
// it is not set or empty.
func envFlag(t *testing.T, name string) bool {
	t.Helper()
	s := os.Getenv(name)
	if s == "" {
		return false
	}
	v, err := strconv.ParseBool(s)
	if err != nil {
		t.Fatalf("%s=%q is invalid: %v", name, s, err)
	}
	return v
}

// tlsVersionName returns the name of a TLS version in the form TLSv1.3.
func tlsVersionName(v uint16) string {
	name := tls.VersionName(v)
	if rest, ok := strings.CutPrefix(name, "TLS "); ok {
		return "TLSv" + rest
	}
	return name
}

// keyExchangeGroupName returns the name of the key exchange group of a
// connection, or "unknown" when the state has no group.
func keyExchangeGroupName(id tls.CurveID) string {
	if id == 0 {
		return "unknown"
	}
	return id.String()
}

// cloudProviderRegion returns "<provider>/<region>" for a ClickHouse Cloud
// host name of the form <id>.<region>.<provider>.clickhouse.cloud, and
// "unknown" for any other host name.
func cloudProviderRegion(host string) string {
	name, ok := strings.CutSuffix(strings.ToLower(strings.TrimSuffix(host, ".")), ".clickhouse.cloud")
	if !ok {
		return "unknown"
	}
	parts := strings.Split(name, ".")
	if len(parts) != 3 || slices.Contains(parts, "") {
		return "unknown"
	}
	return parts[2] + "/" + parts[1]
}

func TestTLSKeyExchangeLogFields(t *testing.T) {
	t.Run("cloudProviderRegion", func(t *testing.T) {
		for _, tt := range []struct {
			host string
			want string
		}{
			{"abc123.us-east-2.aws.clickhouse.cloud", "aws/us-east-2"},
			{"abc123.europe-west4.gcp.clickhouse.cloud", "gcp/europe-west4"},
			{"ABC123.EastUS2.Azure.ClickHouse.Cloud.", "azure/eastus2"},
			{"abc123.us-east-2.vpce.aws.clickhouse.cloud", "unknown"},
			{"abc123.clickhouse.cloud", "unknown"},
			{"abc123..aws.clickhouse.cloud", "unknown"},
			{"abc123.us-east-2.aws.clickhouse.cloud.example.com", "unknown"},
			{"abc123.us-east-2.aws.clickhouse-staging.com", "unknown"},
			{"clickhouse.cloud", "unknown"},
			{"localhost", "unknown"},
			{"127.0.0.1", "unknown"},
		} {
			require.Equal(t, tt.want, cloudProviderRegion(tt.host), tt.host)
		}
	})
	t.Run("cloudHostName", func(t *testing.T) {
		require.Equal(t,
			"x509: certificate is valid for <redacted>, <redacted>, <redacted>, not db.example.com",
			cloudHostName.ReplaceAllString(
				"x509: certificate is valid for *.us-east-2.aws.clickhouse.cloud, abc123.us-east-2.aws.ClickHouse.Cloud, abc123.us-west-2.aws.clickhouse-staging.com, not db.example.com",
				"<redacted>"))
	})
	t.Run("tlsVersionName", func(t *testing.T) {
		require.Equal(t, "TLSv1.3", tlsVersionName(tls.VersionTLS13))
		require.Equal(t, "TLSv1.2", tlsVersionName(tls.VersionTLS12))
		require.Equal(t, "0x0305", tlsVersionName(0x0305))
	})
	t.Run("keyExchangeGroupName", func(t *testing.T) {
		require.Equal(t, "X25519MLKEM768", keyExchangeGroupName(tls.X25519MLKEM768))
		require.Equal(t, "X25519", keyExchangeGroupName(tls.X25519))
		require.Equal(t, "CurveP256", keyExchangeGroupName(tls.CurveP256))
		require.Equal(t, "unknown", keyExchangeGroupName(0))
	})
}
