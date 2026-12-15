package tests

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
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

// defaultModeAccepts reports whether a TLS 1.3 handshake passes when strict
// mode is off. defaultKeyShares are the groups of the key shares that a plain
// crypto/tls client with the default settings sends. With the default GODEBUG
// settings, they are X25519MLKEM768 and one classical share, which a Go
// release can change (Go 1.26.11 and Go 1.27.4 send X25519, Go 1.26.12 and Go
// 1.27.5 send P-384). FIPS 140-3 mode and GODEBUG settings such as tlsmlkem=0
// change them too.
//
// The handshake passes with a hybrid group, with the group of a default key
// share, and with another group only after a HelloRetryRequest: a server
// usually sends it to ask for a group of the client's list that has no key
// share (it can also send it with a cookie only). With no HelloRetryRequest,
// the server selected the group of a key share of the client, so a client
// that sends another classical share fails. The state cannot show which
// groups the client offers: a client that offers only classical groups can
// pass after a HelloRetryRequest. Strict mode fails it.
func defaultModeAccepts(state tls.ConnectionState, defaultKeyShares []tls.CurveID) bool {
	return slices.Contains(hybridKeyExchanges, state.CurveID) ||
		(state.CurveID != 0 && slices.Contains(defaultKeyShares, state.CurveID)) ||
		(state.HelloRetryRequest && state.CurveID != 0)
}

// cloudHostName matches a ClickHouse Cloud host name, for example in the
// names of a certificate.
var cloudHostName = regexp.MustCompile(`(?i)[a-z0-9*.-]+\.(clickhouse\.cloud|clickhouse-staging\.com)`)

// ipAddress matches an IP address with a port, as in the error of a
// connection: an IPv4 address, or an IPv6 address in brackets. A version such
// as 26.11.7.10 has no port, so it does not match.
var ipAddress = regexp.MustCompile(`\b\d{1,3}(?:\.\d{1,3}){3}:\d+|\[[0-9A-Fa-f:.]+(?:%[^\]\s]+)?\]:\d+`)

// urlText matches a URL, as in the error of an HTTP request. The URL of a
// redirect can name another host and a user.
var urlText = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.-]*://[^\s"']+`)

// dottedName matches a word with a dot, such as a host name, a certificate
// name or an IPv4 address with no port.
var dottedName = regexp.MustCompile(`[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)+`)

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
	// The key shares of a plain crypto/tls client with the default settings,
	// from its ClientHello to a local listener, because a Go release can change
	// them. They do not come from the TLS configuration of the client, so that
	// a change of that configuration cannot also change what passes.
	var defaultKeyShares []tls.CurveID
	if !strict {
		defaultKeyShares = plainDefaultHello(t).KeyShares
	}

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
				case !defaultModeAccepts(state, defaultKeyShares):
					t.Fatalf("key exchange group is %s with no HelloRetryRequest, want a hybrid post-quantum group such as X25519MLKEM768, or a group of the default key shares %v",
						group, defaultKeyShares)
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

// plainDefaultHello returns the groups of the ClientHello that a plain
// crypto/tls client with the default settings sends.
func plainDefaultHello(t *testing.T) clientHello {
	t.Helper()
	hellos := recordClientHellos(t, func(ctx context.Context, addr string) error {
		_, err := (&tls.Dialer{Config: &tls.Config{ServerName: "localhost"}}).DialContext(ctx, "tcp", addr)
		return err
	})
	require.Len(t, hellos, 1)
	require.NotEmpty(t, hellos[0].KeyShares)
	return hellos[0]
}

// clientHello holds the groups of a ClientHello: the offered groups
// (supported_groups) and the groups of the key shares (key_share).
type clientHello struct {
	SupportedCurves []tls.CurveID
	KeyShares       []tls.CurveID
}

// errHelloRecorded stops each handshake with the listener of
// recordClientHellos after the ClientHello.
var errHelloRecorded = errors.New("ClientHello recorded")

// helloRecordingConn keeps the bytes that the server reads, so that the
// listener of recordClientHellos can read the key shares of the ClientHello.
type helloRecordingConn struct {
	net.Conn
	read bytes.Buffer
}

func (c *helloRecordingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.read.Write(p[:n])
	return n, err
}

// recordClientHellos calls dial with the address of a local TLS listener, and
// returns the ClientHello of each TLS connection to it. The listener stops
// each handshake after the ClientHello, so dial must return an error.
func recordClientHellos(t *testing.T, dial func(ctx context.Context, addr string) error) []clientHello {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	var (
		mu     sync.Mutex
		hellos []clientHello
		errs   []error
		wg     sync.WaitGroup
	)
	addErr := func(err error) {
		mu.Lock()
		defer mu.Unlock()
		errs = append(errs, err)
	}
	config := &tls.Config{
		GetConfigForClient: func(info *tls.ClientHelloInfo) (*tls.Config, error) {
			conn, ok := info.Conn.(*helloRecordingConn)
			if !ok {
				return nil, fmt.Errorf("connection is %T", info.Conn)
			}
			keyShares, err := keyShareGroups(conn.read.Bytes())
			if err != nil {
				return nil, err
			}
			mu.Lock()
			defer mu.Unlock()
			hellos = append(hellos, clientHello{
				SupportedCurves: slices.Clone(info.SupportedCurves),
				KeyShares:       keyShares,
			})
			return nil, errHelloRecorded
		},
	}
	// The accept loop stops when ln is closed below. Each connection stops
	// when its handshake ends, at the latest at the deadline of the connection.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
					addErr(err)
				}
				if err := tls.Server(&helloRecordingConn{Conn: conn}, config).Handshake(); !errors.Is(err, errHelloRecorded) {
					addErr(fmt.Errorf("handshake: %v", err))
				}
				if err := conn.Close(); err != nil {
					addErr(err)
				}
			}()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	dialErr := dial(ctx, ln.Addr().String())
	require.NoError(t, ln.Close())
	wg.Wait()
	require.Error(t, dialErr, "the listener stops each handshake")
	mu.Lock()
	defer mu.Unlock()
	require.Empty(t, errs, "listener of the ClientHello")
	return slices.Clone(hellos)
}

// keyShareGroups returns the groups of the key_share extension of the
// ClientHello at the start of the bytes that a client sent (RFC 8446,
// section 4.2.8).
func keyShareGroups(data []byte) ([]tls.CurveID, error) {
	const (
		recordTypeHandshake      = 22
		handshakeTypeClientHello = 1
		extensionKeyShare        = 51
	)
	// The ClientHello can span more than one handshake record.
	var msg []byte
	for len(data) >= 5 && data[0] == recordTypeHandshake {
		n := int(binary.BigEndian.Uint16(data[3:5]))
		if len(data) < 5+n {
			return nil, errors.New("short TLS record")
		}
		msg = append(msg, data[5:5+n]...)
		data = data[5+n:]
	}
	hello := &helloReader{b: msg}
	if typ := hello.next(1); hello.bad || typ[0] != handshakeTypeClientHello {
		return nil, errors.New("no ClientHello")
	}
	body := hello.vector(3)
	body.next(2 + 32) // legacy_version, random
	body.vector(1)    // legacy_session_id
	body.vector(2)    // cipher_suites
	body.vector(1)    // legacy_compression_methods
	extensions := body.vector(2)
	for !extensions.bad && len(extensions.b) > 0 {
		typ := extensions.next(2)
		extension := extensions.vector(2)
		if extensions.bad || binary.BigEndian.Uint16(typ) != extensionKeyShare {
			continue
		}
		shares := extension.vector(2)
		var groups []tls.CurveID
		for !shares.bad && len(shares.b) > 0 {
			group := shares.next(2)
			shares.vector(2) // key_exchange
			if !shares.bad {
				groups = append(groups, tls.CurveID(binary.BigEndian.Uint16(group)))
			}
		}
		if shares.bad || len(groups) == 0 {
			return nil, errors.New("invalid key_share extension")
		}
		return groups, nil
	}
	return nil, errors.New("no key_share extension")
}

// helloReader reads the fields of a TLS handshake message. A read past the
// end sets bad and returns nil.
type helloReader struct {
	b   []byte
	bad bool
}

func (r *helloReader) next(n int) []byte {
	if r.bad || len(r.b) < n {
		r.bad = true
		return nil
	}
	v := r.b[:n]
	r.b = r.b[n:]
	return v
}

// vector reads a field with a length prefix of lenBytes bytes.
func (r *helloReader) vector(lenBytes int) *helloReader {
	n := 0
	for _, b := range r.next(lenBytes) {
		n = n<<8 | int(b)
	}
	v := r.next(n)
	return &helloReader{b: v, bad: r.bad}
}

// plainClientHello returns the first TLS record that a plain crypto/tls
// client with config sends: its ClientHello. When the client stops before it
// sends a ClientHello, for example because a GODEBUG setting allows none of
// the groups of config, plainClientHello returns nil and the error of the
// client.
func plainClientHello(t *testing.T, config *tls.Config) ([]byte, error) {
	t.Helper()
	client, server := net.Pipe()
	// The handshake stops when the server side is closed below, or when the
	// client stops by itself. Then the client side is closed, so that a read of
	// the server side ends.
	handshakeErr := make(chan error, 1)
	go func() {
		err := tls.Client(client, config).Handshake()
		if closeErr := client.Close(); closeErr != nil {
			err = errors.Join(err, closeErr)
		}
		handshakeErr <- err
	}()
	require.NoError(t, server.SetDeadline(time.Now().Add(10*time.Second)))
	header := make([]byte, 5)
	_, headerErr := io.ReadFull(server, header)
	var (
		body    []byte
		bodyErr error
	)
	if headerErr == nil {
		body = make([]byte, binary.BigEndian.Uint16(header[3:5]))
		_, bodyErr = io.ReadFull(server, body)
	}
	require.NoError(t, server.Close())
	clientErr := <-handshakeErr
	require.Error(t, clientErr, "a handshake with no server must fail")
	if errors.Is(headerErr, io.EOF) {
		// The client closed its side and sent nothing.
		return nil, clientErr
	}
	require.NoError(t, headerErr)
	require.NoError(t, bodyErr)
	return append(header, body...), nil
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
// test failure. A server error gives only its numeric code, and an HTTP error
// with no server error only its status, because the message of the server can
// name the user or the identity provider. The code name is not given either:
// over HTTP, the client takes it from the message when the response has no
// name header. Other errors, such as the errors of the TLS handshake, give
// their message with the redactions of redactConnectionError.
func describeConnectionError(err error, host, user, password string) string {
	var exception *clickhouse.Exception
	if errors.As(err, &exception) {
		return fmt.Sprintf("server error code %d", exception.Code)
	}
	var httpErr *clickhouse.HTTPError
	if errors.As(err, &httpErr) {
		return fmt.Sprintf("HTTP status %d", httpErr.StatusCode)
	}
	return redactConnectionError(err.Error(), host, user, password)
}

// redactConnectionError removes the host, the user, the password, URLs, the
// names of ClickHouse Cloud hosts, the IP addresses of connections and every
// other word with a dot from the message of an error. It removes the host in
// any letter case and with no trailing dot. It removes the user only as a
// whole word, because the built-in user default is also a part of words such
// as default_format.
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
	msg = urlText.ReplaceAllString(msg, "<redacted>")
	msg = cloudHostName.ReplaceAllString(msg, "<redacted>")
	msg = ipAddress.ReplaceAllString(msg, "<redacted>")
	return dottedName.ReplaceAllString(msg, "<redacted>")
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
				want: `Post "<redacted>": dial tcp <redacted>: i/o timeout`,
			},
			{
				// A redirect to another host, with a user in the URL.
				msg:  `Post "https://abc123.us-east-2.aws.clickhouse.cloud:8443/": Post "https://admin:pw2@other-host.example.net/x?user=admin": dial tcp 198.51.100.4:443: connect: connection refused`,
				user: "default",
				want: `Post "<redacted>": Post "<redacted>": dial tcp <redacted>: connect: connection refused`,
			},
			{
				// Names with a dot that are not the host: a certificate name, an
				// IP address with no port, a version.
				msg:  "x509: certificate is valid for proxy.internal.example, not default; lookup: 198.51.100.4; server 26.11.7.10",
				user: "default",
				want: "x509: certificate is valid for <redacted>, not <redacted>; lookup: <redacted>; server <redacted>",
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
			{exception, "server error code 516"},
			// A code name that the client took from the message of the server.
			{&clickhouse.Exception{Code: 516, CodeName: "ACME_ADMIN", Message: "default: Authentication failed (ACME_ADMIN)"}, "server error code 516"},
			{fmt.Errorf("failed to query server hello info: %w", &clickhouse.HTTPError{StatusCode: 403, Err: exception}), "server error code 516"},
			{&clickhouse.HTTPError{StatusCode: 503, Err: errors.New("Service Unavailable: default at db.example.com")}, "HTTP status 503"},
			{errors.New(`Post "https://abc123.us-east-2.aws.clickhouse.cloud:8443": dial tcp 203.0.113.7:8443: i/o timeout`), `Post "<redacted>": dial tcp <redacted>: i/o timeout`},
		} {
			require.Equal(t, tt.want, describeConnectionError(tt.err, "abc123.us-east-2.aws.clickhouse.cloud", "default", "pw-secret"))
		}
	})
	t.Run("defaultModeAccepts", func(t *testing.T) {
		// The key shares of Go 1.26.12 and Go 1.27.5, and of Go 1.26.11 and Go
		// 1.27.4.
		for _, shares := range [][]tls.CurveID{
			{tls.X25519MLKEM768, tls.CurveP384},
			{tls.X25519MLKEM768, tls.X25519},
		} {
			for _, id := range append(slices.Clone(hybridKeyExchanges), shares[1]) {
				require.True(t, defaultModeAccepts(tls.ConnectionState{CurveID: id}, shares), "%s %v", id, shares)
				require.True(t, defaultModeAccepts(tls.ConnectionState{CurveID: id, HelloRetryRequest: true}, shares), "%s %v", id, shares)
			}
			for _, id := range []tls.CurveID{tls.X25519, tls.CurveP256, tls.CurveP384, tls.CurveP521} {
				if id == shares[1] {
					continue
				}
				require.False(t, defaultModeAccepts(tls.ConnectionState{CurveID: id}, shares), "%s %v", id, shares)
				require.True(t, defaultModeAccepts(tls.ConnectionState{CurveID: id, HelloRetryRequest: true}, shares), "%s %v", id, shares)
			}
			require.False(t, defaultModeAccepts(tls.ConnectionState{HelloRetryRequest: true}, shares))
			require.False(t, defaultModeAccepts(tls.ConnectionState{}, append(slices.Clone(shares), 0)))
		}
	})
	t.Run("keyShareGroups", func(t *testing.T) {
		dial := func(config *tls.Config) func(ctx context.Context, addr string) error {
			return func(ctx context.Context, addr string) error {
				_, err := (&tls.Dialer{Config: config.Clone()}).DialContext(ctx, "tcp", addr)
				return err
			}
		}
		// Lists whose key shares are the same in each Go release. FIPS 140-3
		// mode and GODEBUG settings such as tlsmlkem=0 and tlskex remove groups
		// from some lists, so a list that crypto/tls does not offer as it is
		// given is skipped.
		for _, tt := range []struct {
			curves, shares []tls.CurveID
		}{
			{[]tls.CurveID{tls.CurveP256}, []tls.CurveID{tls.CurveP256}},
			{[]tls.CurveID{tls.X25519, tls.CurveP256}, []tls.CurveID{tls.X25519}},
			{[]tls.CurveID{tls.X25519MLKEM768, tls.X25519}, []tls.CurveID{tls.X25519MLKEM768, tls.X25519}},
		} {
			config := &tls.Config{ServerName: "localhost", CurvePreferences: tt.curves}
			hello, clientErr := plainClientHello(t, config)
			if hello == nil {
				t.Logf("skip %v: crypto/tls sends no ClientHello (%v)", tt.curves, clientErr)
				continue
			}
			hellos := recordClientHellos(t, dial(config))
			require.Len(t, hellos, 1)
			if !slices.Equal(tt.curves, hellos[0].SupportedCurves) {
				t.Logf("skip %v: crypto/tls offers %v", tt.curves, hellos[0].SupportedCurves)
				continue
			}
			// recordClientHellos gives the key shares, not the offered groups.
			require.Equal(t, tt.shares, hellos[0].KeyShares, "%v", tt.curves)
			groups, err := keyShareGroups(hello)
			require.NoError(t, err)
			require.Equal(t, tt.shares, groups, "%v", tt.curves)
			// The same ClientHello in records of 100 bytes.
			msg := hello[5:]
			var split []byte
			for len(msg) > 0 {
				n := min(100, len(msg))
				split = append(split, 22, 3, 1, byte(n>>8), byte(n))
				split = append(split, msg[:n]...)
				msg = msg[n:]
			}
			groups, err = keyShareGroups(split)
			require.NoError(t, err)
			require.Equal(t, tt.shares, groups, "%v", tt.curves)
			// A record with the first half of the ClientHello: the message is
			// shorter than its length.
			half := hello[5 : 5+(len(hello)-5)/2]
			_, err = keyShareGroups(append([]byte{22, 3, 1, byte(len(half) >> 8), byte(len(half))}, half...))
			require.Error(t, err)
		}
		for _, data := range [][]byte{
			nil,
			{22, 3, 1, 0, 9},    // a record that the data does not hold
			{22, 3, 1, 0, 1, 2}, // not a ClientHello
		} {
			_, err := keyShareGroups(data)
			require.Error(t, err, "%v", data)
		}
		// The ClientHello of a plain client with the default settings, which
		// plainDefaultHello must give. GODEBUG settings can remove all its
		// groups, or all but one.
		defaultConfig := &tls.Config{ServerName: "localhost"}
		if hello, clientErr := plainClientHello(t, defaultConfig); hello == nil {
			t.Logf("skip the default settings: crypto/tls sends no ClientHello (%v)", clientErr)
			return
		}
		hellos := recordClientHellos(t, dial(defaultConfig))
		require.Len(t, hellos, 1)
		require.Equal(t, hellos[0], plainDefaultHello(t))
		offered, shares := hellos[0].SupportedCurves, hellos[0].KeyShares
		require.Subset(t, offered, shares)
		// crypto/tls sends at most two key shares, so with more offered groups
		// the recorder must not give the offered groups.
		if len(offered) > 2 {
			require.Less(t, len(shares), len(offered), "key shares %v, offered groups %v", shares, offered)
		}
		if slices.Contains(offered, tls.X25519MLKEM768) {
			require.Contains(t, shares, tls.X25519MLKEM768)
		}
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
