package tests

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
)

const (
	// envExpectTLS13 turns TestTLSKeyExchange on: with CH_EXPECT_TLS13=1, the
	// TLS handshake with the server must use TLS 1.3.
	envExpectTLS13 = "CH_EXPECT_TLS13"
	// envExpectHybridKEX turns the strict mode of TestTLSKeyExchange on: with
	// CH_EXPECT_HYBRID_KEX=1, the TLS handshake must also use a hybrid
	// post-quantum key exchange.
	envExpectHybridKEX = "CH_EXPECT_HYBRID_KEX"
)

// hybridKeyExchanges are the hybrid post-quantum key exchanges of crypto/tls.
var hybridKeyExchanges = []tls.CurveID{tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024}

// defaultModeKeyExchanges are the key exchanges that pass when strict mode is
// off with no HelloRetryRequest: the hybrid ones, and the classical ones that
// a server can select from the key shares of a client with the default
// settings of crypto/tls. That client sends a share for X25519MLKEM768 and one
// classical share: X25519, or P-384 in the Go releases that send P-384 in
// place of X25519 (for example Go 1.26.12; GODEBUG tlsdemote256ecc). X25519 is
// also the classical fallback of ClickHouse Cloud.
var defaultModeKeyExchanges = append(slices.Clone(hybridKeyExchanges), tls.X25519, tls.CurveP384)

// defaultModeAccepts reports whether a TLS 1.3 handshake passes when strict
// mode is off. Another classical group passes only after a HelloRetryRequest,
// because a server usually sends it to ask for a group of the client's list
// that has no key share (it can also send it with a cookie only). With no
// HelloRetryRequest, the server selected the group of a key share of the
// client, so a client that sends only a P-256 or a P-521 share fails. The
// state cannot show which groups the client offers: a client that offers
// only classical groups can pass after a HelloRetryRequest. Strict mode fails
// it.
func defaultModeAccepts(state tls.ConnectionState) bool {
	return slices.Contains(defaultModeKeyExchanges, state.CurveID) ||
		(state.HelloRetryRequest && state.CurveID != 0)
}

// cloudHostName matches a ClickHouse Cloud host name, for example in the
// names of a certificate.
var cloudHostName = regexp.MustCompile(`(?i)[a-z0-9*.-]+\.(clickhouse\.cloud|clickhouse-staging\.com)`)

// ipAddress matches an IP address with a port, as in the error of a
// connection: an IPv4 address, or an IPv6 address in brackets. A version such
// as 26.11.7.10 has no port, so it does not match.
var ipAddress = regexp.MustCompile(`\b\d{1,3}(?:\.\d{1,3}){3}:\d+|\[[0-9A-Fa-f:.]+(?:%[^\]\s]+)?\]:\d+`)

// TestTLSKeyExchange connects to the server over native TLS and over HTTPS,
// with the default key exchange settings of crypto/tls: through Open and
// through OpenDB with the TLS configuration of the other tests, and through
// Open with the TLS configuration that ParseDSN makes for secure=true. The
// "Tests cloud" workflow runs it with ClickHouse Cloud. It runs only when
// CH_EXPECT_TLS13 or CH_EXPECT_HYBRID_KEX is set, because a self-hosted
// server can allow only TLS 1.2.
//
// Each connect and ping must make exactly one TLS connection, with TLS 1.3.
// The test passes with the hybrid group X25519MLKEM768 and with a classical
// group that defaultModeAccepts allows, because the server selects the group:
// an endpoint that does not offer the hybrid group yet must not fail the
// test. In strict mode, the key exchange must be hybrid.
//
// Go offers X25519MLKEM768 by default since Go 1.24, and go.mod requires a
// newer Go, so each runtime that builds this test has hybrid support, unless
// GODEBUG turns it off.
//
// The test logs one PQ-TLS line for each TLS connection, with the same keys
// as the tests of the other ClickHouse clients. No message of the test names
// the host, the user or the password, the error of a connection does not
// show its IP address, and a server error shows only its code.
func TestTLSKeyExchange(t *testing.T) {
	expectTLS13 := envFlag(t, envExpectTLS13)
	strict := envFlag(t, envExpectHybridKEX)
	if !expectTLS13 && !strict {
		t.Skipf("set %s=1 to check the TLS handshake with the server", envExpectTLS13)
	}
	useSSL, err := strconv.ParseBool(GetEnv("CLICKHOUSE_USE_SSL", "false"))
	require.NoError(t, err)
	if !useSSL {
		t.Fatalf("%s and %s need CLICKHOUSE_USE_SSL=true", envExpectTLS13, envExpectHybridKEX)
	}
	env := suiteEnvironment(t)
	describe := func(e error) string {
		return describeConnectionError(e, env.Host, env.Username, env.Password)
	}
	strictFlag := 0
	if strict {
		strictFlag = 1
	}
	hybridSupport := hybridSupport(godebugSettings())

	optionsFromEnv := func(t *testing.T, useHTTP bool) *clickhouse.Options {
		opts := ClientOptionsFromEnv(env, nil, useHTTP)
		return &opts
	}
	// The ping has a deadline, because the transport of OpenDB over HTTPS has
	// no timeout for the TLS handshake.
	pingContext := func(t *testing.T) context.Context {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		t.Cleanup(cancel)
		return ctx
	}
	open := func(t *testing.T, opts *clickhouse.Options) error {
		conn, err := clickhouse.Open(opts)
		if err != nil {
			return fmt.Errorf("open: %w", err)
		}
		t.Cleanup(func() {
			if closeErr := conn.Close(); closeErr != nil {
				t.Errorf("close: %s", describe(closeErr))
			}
		})
		return conn.Ping(pingContext(t))
	}
	entryPoints := []struct {
		name    string
		options func(t *testing.T, useHTTP bool) *clickhouse.Options
		ping    func(t *testing.T, opts *clickhouse.Options) error
	}{
		{"Open", optionsFromEnv, open},
		{"OpenDB", optionsFromEnv, func(t *testing.T, opts *clickhouse.Options) error {
			db := clickhouse.OpenDB(opts)
			t.Cleanup(func() {
				if closeErr := db.Close(); closeErr != nil {
					t.Errorf("close: %s", describe(closeErr))
				}
			})
			return db.PingContext(pingContext(t))
		}},
		// ParseDSN makes its own TLS configuration for secure=true.
		{"ParseDSN", func(t *testing.T, useHTTP bool) *clickhouse.Options {
			opts := ClientOptionsFromEnv(env, nil, useHTTP)
			parsed, err := clickhouse.ParseDSN(OptionsToDSN(&opts))
			if err != nil {
				// The error can show the DSN, which has the password.
				t.Fatal("ParseDSN cannot parse the DSN of the test options")
			}
			return parsed
		}, open},
	}

	TestProtocols(t, func(t *testing.T, protocol clickhouse.Protocol) {
		useHTTP := protocol == clickhouse.HTTP
		logProtocol := "native"
		if useHTTP {
			logProtocol = "https"
		}
		for _, entryPoint := range entryPoints {
			t.Run(entryPoint.name, func(t *testing.T) {
				opts := entryPoint.options(t, useHTTP)
				require.NotNil(t, opts.TLS)
				// VerifyConnection only records the state of each handshake. It
				// does not change the key exchange settings of the connection.
				// In TLS 1.3, the key exchange comes before the certificate, so
				// the state has the group. In TLS 1.2, it comes after, so the
				// group is logged as unknown.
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

				pingErr := entryPoint.ping(t, opts)

				// Log the handshakes also when the ping fails after them.
				mu.Lock()
				handshakes := slices.Clone(states)
				mu.Unlock()
				for _, state := range handshakes {
					t.Logf("PQ-TLS protocol=%s tls=%s group=%s hybrid_support=%s stack=Go %s crypto/tls cloud=%s strict=%d",
						logProtocol,
						tlsVersionName(state.Version),
						keyExchangeGroupName(state.CurveID),
						hybridSupport,
						strings.TrimPrefix(runtime.Version(), "go"),
						cloudProviderRegion(env.Host),
						strictFlag,
					)
				}
				if pingErr != nil {
					t.Fatalf("ping: %s", describe(pingErr))
				}
				// A second TLS connection could be a try with other groups.
				if n := len(handshakes); n != 1 {
					t.Fatalf("the client made %d TLS connections for one connect and ping, want 1", n)
				}
				state := handshakes[0]
				require.Equal(t, uint16(tls.VersionTLS13), state.Version,
					"TLS version is %s, want TLSv1.3", tlsVersionName(state.Version))
				require.NotZero(t, state.CurveID, "the TLS 1.3 handshake has no key exchange group")
				group := keyExchangeGroupName(state.CurveID)
				switch {
				case strict && !slices.Contains(hybridKeyExchanges, state.CurveID):
					t.Fatalf("key exchange group is %s, want a hybrid post-quantum group such as X25519MLKEM768 (%s=1)",
						group, envExpectHybridKEX)
				case !defaultModeAccepts(state):
					t.Fatalf("key exchange group is %s with no HelloRetryRequest, want a hybrid post-quantum group such as X25519MLKEM768, or X25519 or CurveP384",
						group)
				}
			})
		}
	})
}

// suiteEnvironment returns the environment that Runtime saved for this test
// set. For an external server, GetTestEnvironment opens a new connection to
// read the server version each time, and does not close it.
func suiteEnvironment(t *testing.T) ClickHouseTestEnvironment {
	t.Helper()
	saved := os.Getenv(fmt.Sprintf("CLICKHOUSE_%s_ENV", strings.ToUpper(testSet)))
	require.NotEmpty(t, saved, "Runtime saved no test environment")
	var env ClickHouseTestEnvironment
	require.NoError(t, json.Unmarshal([]byte(saved), &env))
	return env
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

// describeConnectionError returns the text of an error of a connection for a
// test failure. A server error gives only its code, and an HTTP error with no
// server error only its status, because the message of the server can name
// the user or the identity provider. Other errors, such as the errors of the
// TLS handshake, give their message with the redactions of
// redactConnectionError.
func describeConnectionError(err error, host, user, password string) string {
	var exception *clickhouse.Exception
	if errors.As(err, &exception) {
		if exception.CodeName != "" {
			return fmt.Sprintf("server error code %d (%s)", exception.Code, exception.CodeName)
		}
		return fmt.Sprintf("server error code %d", exception.Code)
	}
	var httpErr *clickhouse.HTTPError
	if errors.As(err, &httpErr) {
		return fmt.Sprintf("HTTP status %d", httpErr.StatusCode)
	}
	return redactConnectionError(err.Error(), host, user, password)
}

// redactConnectionError removes the host, the user, the password, the names
// of ClickHouse Cloud hosts and the IP addresses of connections from the
// message of an error. It removes the host in any letter case and with no
// trailing dot. It removes the user only as a whole word, because the
// built-in user default is also a part of words such as default_format.
func redactConnectionError(msg, host, user, password string) string {
	if name := strings.TrimSuffix(host, "."); name != "" {
		msg = regexp.MustCompile(`(?i)`+regexp.QuoteMeta(name)).ReplaceAllLiteralString(msg, "<redacted>")
	}
	if password != "" {
		msg = strings.ReplaceAll(msg, password, "<redacted>")
	}
	if user != "" {
		word := regexp.MustCompile(`(^|[^0-9A-Za-z_])` + regexp.QuoteMeta(user) + `($|[^0-9A-Za-z_])`)
		// A match takes the character after the user, so a user right after a
		// match is left for the second pass. Two passes find each user.
		for range 2 {
			msg = word.ReplaceAllString(msg, "${1}<redacted>${2}")
		}
	}
	msg = cloudHostName.ReplaceAllString(msg, "<redacted>")
	return ipAddress.ReplaceAllString(msg, "<redacted>")
}

// godebugSettings returns the GODEBUG settings of the test binary: the
// defaults of the build (from go.mod and //go:debug lines), then the GODEBUG
// environment variable, whose settings win.
func godebugSettings() string {
	settings := os.Getenv("GODEBUG")
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "DefaultGODEBUG" && s.Value != "" {
				settings = s.Value + "," + settings
			}
		}
	}
	return settings
}

// hybridSupport returns the hybrid_support field of the PQ-TLS line for a
// GODEBUG value: "yes", or "no:tlsmlkem_disabled" when tlsmlkem=0 turns the
// hybrid groups of crypto/tls off. The last setting of a key wins.
func hybridSupport(godebug string) string {
	enabled := true
	for _, setting := range strings.Split(godebug, ",") {
		if key, value, ok := strings.Cut(setting, "="); ok && key == "tlsmlkem" {
			enabled = value != "0"
		}
	}
	if !enabled {
		return "no:tlsmlkem_disabled"
	}
	return "yes"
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
	t.Run("ipAddress", func(t *testing.T) {
		require.Equal(t,
			"dial tcp <redacted>: i/o timeout; read tcp <redacted>-><redacted>: connection reset; dial tcp <redacted>: connection refused; dial tcp <redacted>: no route; dial tcp <redacted>, <redacted>: no route (version 26.11.7.10)",
			ipAddress.ReplaceAllString(
				"dial tcp 203.0.113.7:9440: i/o timeout; read tcp 10.1.2.3:51234->203.0.113.7:8443: connection reset; dial tcp [2001:db8::7]:8443: connection refused; dial tcp [fe80::1%eth0]:9440: no route; dial tcp [fe80::1%br-1a2b]:9440, [fe80::2%veth_x]:9440: no route (version 26.11.7.10)",
				"<redacted>"))
	})
	t.Run("redactConnectionError", func(t *testing.T) {
		for _, tt := range []struct {
			msg, user, want string
		}{
			{
				msg:  `Post "https://abc123.us-east-2.aws.clickhouse.cloud:8443?default_format=Native": dial tcp 203.0.113.7:8443: i/o timeout`,
				user: "default",
				want: `Post "https://<redacted>:8443?default_format=Native": dial tcp <redacted>: i/o timeout`,
			},
			{
				msg:  "code: 516, message: default: Authentication failed: password is incorrect, or there is no user with such name (pw-secret)",
				user: "default",
				want: "code: 516, message: <redacted>: Authentication failed: password is incorrect, or there is no user with such name (<redacted>)",
			},
			{
				msg:  "default default,default default",
				user: "default",
				want: "<redacted> <redacted>,<redacted> <redacted>",
			},
			{
				// The replacement holds this user: the two passes still end.
				msg:  "message: redacted: failed",
				user: "redacted",
				want: "message: <<redacted>>: failed",
			},
			{
				msg:  "user ci.bot: denied; user ci_bot: denied",
				user: "ci.bot",
				want: "user <redacted>: denied; user ci_bot: denied",
			},
		} {
			require.Equal(t, tt.want, redactConnectionError(tt.msg, "abc123.us-east-2.aws.clickhouse.cloud", tt.user, "pw-secret"), tt.msg)
		}
		// A host that is not a ClickHouse Cloud name: any letter case, and no
		// trailing dot.
		for _, host := range []string{"DB.Example.com", "db.example.com."} {
			require.Equal(t,
				`lookup <redacted>: no such host; x509: certificate is valid for <redacted>, not <redacted>`,
				redactConnectionError(`lookup db.example.com: no such host; x509: certificate is valid for DB.EXAMPLE.COM, not db.Example.com`, host, "", ""),
				host)
		}
	})
	t.Run("describeConnectionError", func(t *testing.T) {
		exception := &clickhouse.Exception{Code: 516, CodeName: "AUTHENTICATION_FAILED", Message: "default: Authentication failed (pw-secret)"}
		for _, tt := range []struct {
			err  error
			want string
		}{
			{exception, "server error code 516 (AUTHENTICATION_FAILED)"},
			{&clickhouse.Exception{Code: 999999, Message: "default: failed"}, "server error code 999999"},
			{fmt.Errorf("failed to query server hello info: %w", &clickhouse.HTTPError{StatusCode: 403, Err: exception}), "server error code 516 (AUTHENTICATION_FAILED)"},
			{&clickhouse.HTTPError{StatusCode: 503, Err: errors.New("Service Unavailable: default at db.example.com")}, "HTTP status 503"},
			{errors.New(`Post "https://abc123.us-east-2.aws.clickhouse.cloud:8443": dial tcp 203.0.113.7:8443: i/o timeout`), `Post "https://<redacted>:8443": dial tcp <redacted>: i/o timeout`},
		} {
			require.Equal(t, tt.want, describeConnectionError(tt.err, "abc123.us-east-2.aws.clickhouse.cloud", "default", "pw-secret"))
		}
	})
	t.Run("defaultModeAccepts", func(t *testing.T) {
		for _, id := range []tls.CurveID{tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024, tls.X25519, tls.CurveP384} {
			require.True(t, defaultModeAccepts(tls.ConnectionState{CurveID: id}), id.String())
			require.True(t, defaultModeAccepts(tls.ConnectionState{CurveID: id, HelloRetryRequest: true}), id.String())
		}
		for _, id := range []tls.CurveID{tls.CurveP256, tls.CurveP521} {
			require.False(t, defaultModeAccepts(tls.ConnectionState{CurveID: id}), id.String())
			require.True(t, defaultModeAccepts(tls.ConnectionState{CurveID: id, HelloRetryRequest: true}), id.String())
		}
		require.False(t, defaultModeAccepts(tls.ConnectionState{HelloRetryRequest: true}))
	})
	t.Run("hybridSupport", func(t *testing.T) {
		for _, tt := range []struct {
			godebug string
			want    string
		}{
			{"", "yes"},
			{"tlsmlkem=1", "yes"},
			{"x509sha1=1,tlsmlkem=0", "no:tlsmlkem_disabled"},
			{"tlsmlkem=0,tlsmlkem=1", "yes"},
			{"tlsmlkem=1,tlsmlkem=0", "no:tlsmlkem_disabled"},
			{"tlsmlkem", "yes"},
		} {
			require.Equal(t, tt.want, hybridSupport(tt.godebug), tt.godebug)
		}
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
