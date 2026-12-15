package clickhouse

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	chproto "github.com/ClickHouse/ch-go/proto"

	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

// startGODEBUG is the GODEBUG variable that the process got at its exec, from
// execGODEBUG.
var startGODEBUG, startGODEBUGSet = execGODEBUG()

// execGODEBUG returns the GODEBUG variable that the process got at its exec.
// On Linux, it reads /proc/self/environ, which a change of the variable does
// not change: so a change that the client makes before the tests start (in an
// init function of one of its packages, or in a variable of the package that is
// initialized before this file) is a change too. Where /proc/self/environ
// cannot be read, it returns the variable as it is now.
func execGODEBUG() (string, bool) {
	environ, err := os.ReadFile("/proc/self/environ")
	if err != nil {
		return os.LookupEnv("GODEBUG")
	}
	// The first entry counts, as for os.LookupEnv.
	for _, entry := range strings.Split(string(environ), "\x00") {
		if value, ok := strings.CutPrefix(entry, "GODEBUG="); ok {
			return value, true
		}
	}
	return "", false
}

// TestTLSKeyExchangeGroup checks the key exchange of the TLS handshake. The
// client must offer the same groups, cipher suites and TLS versions, and send
// key shares for the same groups, as a crypto/tls client with the same
// configuration: the crypto/tls defaults when the user sets none, else the
// groups, the TLS versions and the cipher suites of the user. A copy of the default
// groups in CurvePreferences can change the key shares only. With the
// defaults, a server that accepts the hybrid post-quantum group X25519MLKEM768
// must negotiate it, also when it accepts the classical X25519 too. A server
// that accepts only X25519 must still get a completed handshake, with X25519.
//
// Each connect makes exactly one TCP connection, with one TLS ClientHello, to
// each address that accepts its TCP connection: the client does not try again
// with other groups when the server refuses its first ClientHello (with an
// alert, by closing the connection, with a TCP reset, or with no answer). After a first
// address that refuses each ClientHello, the client sends the second address
// the same ClientHello as the first. A refused connect ends with an error
// before the timeout of the client, except with a server that does not answer.
// Each client connects two times, also
// after a failed handshake, and the test checks the connections after each
// connect. Each ClientHello must be the same as the reference: when a case
// changes the crypto/tls defaults after the client was created, and again
// after its first connection, the reference follows the change. After each
// connect, the TLS configuration of the user and the GODEBUG variable must be
// unchanged, and the client must have verified the certificate with the CA of
// the user in each completed handshake.
func TestTLSKeyExchangeGroup(t *testing.T) {
	const (
		dialTimeout = 5 * time.Second
		// silentTimeout is the dial timeout with a server that does not
		// answer the ClientHello.
		silentTimeout = 200 * time.Millisecond
	)
	cert, roots := newTLSTestCertificate(t)
	reference := referenceClientHello(t, cert, dialTimeout)

	protocols := []struct {
		name      string
		protocol  Protocol
		dsnScheme string
		serve     func(*testing.T, *tls.Config) (string, *tlsHandshakes)
	}{
		{"native", Native, "clickhouse", serveNativeTLSHello},
		{"http", HTTP, "https", serveHTTPTLSHello},
	}
	// userTLS returns the tls.Config of a user with the groups curves and
	// the minimum TLS version minVersion. With tls12, the maximum TLS version
	// is TLS 1.2, with the one cipher suite tls12Suite.
	const tls12Suite = tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384
	userTLS := func(curves []tls.CurveID, minVersion uint16, tls12 bool) *tls.Config {
		cfg := &tls.Config{RootCAs: roots, CurvePreferences: curves, MinVersion: minVersion}
		if tls12 {
			cfg.MaxVersion, cfg.CipherSuites = tls.VersionTLS12, []uint16{tls12Suite}
		}
		return cfg
	}
	const (
		// The first address refuses the TCP connection, so the client dials
		// the second address.
		firstRefusesTCP = 1 + iota
		// The first address refuses each ClientHello, so the client dials the
		// second address after a failed TLS handshake.
		firstRefusesTLS
	)
	// Each entry point opens a client with the addresses addrs. Each call of
	// the connect function that it returns makes one connection of that client
	// to the last address: the TLS handshake, the server hello, and on the
	// native protocol a ping. The TLS configuration comes from Options.TLS or
	// from a DSN with secure=true. An entry point that takes the TLS
	// configuration of a user gives it to user first, which completes it.
	type userConfig func(*tls.Config) *tls.Config
	entryPoints := []struct {
		name string
		// userTLS is true when the user gives the tls.Config, and can thus set
		// its CurvePreferences.
		userTLS bool
		// httpOnly is true for an option of the HTTP transport.
		httpOnly bool
		// noHTTPHandshakeTimeout is true when, over HTTP, the client has no
		// timeout for the TLS handshake.
		noHTTPHandshakeTimeout bool
		first                  int
		open                   func(t *testing.T, protocol Protocol, dsnScheme string, addrs []string, user userConfig, timeout time.Duration) (connect func() error)
	}{
		{
			name:    "Open/Options.TLS",
			userTLS: true,
			open: func(t *testing.T, protocol Protocol, _ string, addrs []string, user userConfig, timeout time.Duration) func() error {
				return openClient(t, &Options{Addr: addrs, Protocol: protocol, TLS: user(&tls.Config{}), DialTimeout: timeout})
			},
		},
		{
			name:    "Open/ParseDSN",
			userTLS: true,
			open: func(t *testing.T, _ Protocol, dsnScheme string, addrs []string, user userConfig, timeout time.Duration) func() error {
				require.Len(t, addrs, 1)
				opt, err := ParseDSN(fmt.Sprintf("%s://%s?secure=true", dsnScheme, addrs[0]))
				require.NoError(t, err)
				require.NotNil(t, opt.TLS)
				opt.TLS = user(opt.TLS)
				opt.DialTimeout = timeout
				return openClient(t, opt)
			},
		},
		{
			name:    "Open/Options.TLS/second address",
			userTLS: true,
			first:   firstRefusesTCP,
			open: func(t *testing.T, protocol Protocol, _ string, addrs []string, user userConfig, timeout time.Duration) func() error {
				return openClient(t, &Options{Addr: addrs, Protocol: protocol, TLS: user(&tls.Config{}), DialTimeout: timeout})
			},
		},
		{
			name:    "Open/Options.TLS/second address after a TLS refusal",
			userTLS: true,
			first:   firstRefusesTLS,
			open: func(t *testing.T, protocol Protocol, _ string, addrs []string, user userConfig, timeout time.Duration) func() error {
				return openClient(t, &Options{Addr: addrs, Protocol: protocol, TLS: user(&tls.Config{}), DialTimeout: timeout})
			},
		},
		{
			// The transport makes the TLS connection on the TCP connection of
			// the dialer of the user. On the native protocol, a dialer of the
			// user also makes the TLS connection, so the client makes none.
			name:     "Open/Options.TLS/DialContext",
			userTLS:  true,
			httpOnly: true,
			open: func(t *testing.T, protocol Protocol, _ string, addrs []string, user userConfig, timeout time.Duration) func() error {
				dialer := &net.Dialer{Timeout: timeout}
				var dials atomic.Int32
				connect := openClient(t, &Options{
					Addr: addrs, Protocol: protocol, TLS: user(&tls.Config{}), DialTimeout: timeout,
					DialContext: func(ctx context.Context, addr string) (net.Conn, error) {
						dials.Add(1)
						return dialer.DialContext(ctx, "tcp", addr)
					},
				})
				return func() error {
					before := dials.Load()
					err := connect()
					// Each connect makes its one TCP connection with the
					// dialer of the user.
					require.Equal(t, before+1, dials.Load(), "TCP connections from the DialContext of the user")
					return err
				}
			},
		},
		{
			// The transport makes the TLS connection in a tunnel of the proxy.
			name:     "Open/Options.TLS/HTTPProxyURL",
			userTLS:  true,
			httpOnly: true,
			open: func(t *testing.T, protocol Protocol, _ string, addrs []string, user userConfig, timeout time.Duration) func() error {
				require.Len(t, addrs, 1)
				proxy, tunnels := connectProxy(t, addrs[0], timeout)
				connect := openClient(t, &Options{
					Addr: addrs, Protocol: protocol, TLS: user(&tls.Config{}), DialTimeout: timeout,
					HTTPProxyURL: proxy,
				})
				return func() error {
					before := tunnels.Load()
					err := connect()
					// Each connect makes its one TCP connection in a tunnel
					// of the proxy.
					require.Equal(t, before+1, tunnels.Load(), "tunnels of the proxy")
					return err
				}
			},
		},
		{
			// The TransportFunc of the user gets the transport of the client,
			// and returns a RoundTripper that sends the requests with it, so
			// that transport makes the TLS connection.
			name:     "Open/Options.TLS/TransportFunc",
			userTLS:  true,
			httpOnly: true,
			open: func(t *testing.T, protocol Protocol, _ string, addrs []string, user userConfig, timeout time.Duration) func() error {
				trips := new(atomic.Int32)
				connect := openClient(t, &Options{
					Addr: addrs, Protocol: protocol, TLS: user(&tls.Config{}), DialTimeout: timeout,
					TransportFunc: func(rt *http.Transport) (http.RoundTripper, error) {
						return countingRoundTripper{Transport: rt, trips: trips}, nil
					},
				})
				return func() error {
					before := trips.Load()
					err := connect()
					// The client sends each request with the RoundTripper
					// that the TransportFunc of the user returns.
					require.Greater(t, trips.Load(), before, "requests through the RoundTripper of the TransportFunc of the user")
					return err
				}
			},
		},
		{
			name:    "OpenDB/Options.TLS",
			userTLS: true,
			open: func(t *testing.T, protocol Protocol, _ string, addrs []string, user userConfig, timeout time.Duration) func() error {
				return openSQL(t, OpenDB(&Options{Addr: addrs, Protocol: protocol, TLS: user(&tls.Config{}), DialTimeout: timeout}), protocol, connectLimit(len(addrs), timeout))
			},
		},
		{
			name:    "OpenDB/Options.TLS/second address",
			userTLS: true,
			first:   firstRefusesTCP,
			open: func(t *testing.T, protocol Protocol, _ string, addrs []string, user userConfig, timeout time.Duration) func() error {
				return openSQL(t, OpenDB(&Options{Addr: addrs, Protocol: protocol, TLS: user(&tls.Config{}), DialTimeout: timeout}), protocol, connectLimit(len(addrs), timeout))
			},
		},
		{
			name:    "OpenDB/Options.TLS/second address after a TLS refusal",
			userTLS: true,
			first:   firstRefusesTLS,
			open: func(t *testing.T, protocol Protocol, _ string, addrs []string, user userConfig, timeout time.Duration) func() error {
				return openSQL(t, OpenDB(&Options{Addr: addrs, Protocol: protocol, TLS: user(&tls.Config{}), DialTimeout: timeout}), protocol, connectLimit(len(addrs), timeout))
			},
		},
		{
			name:    "sql.OpenDB/Connector",
			userTLS: true,
			open: func(t *testing.T, protocol Protocol, _ string, addrs []string, user userConfig, timeout time.Duration) func() error {
				return openSQL(t, sql.OpenDB(Connector(&Options{Addr: addrs, Protocol: protocol, TLS: user(&tls.Config{}), DialTimeout: timeout})), protocol, connectLimit(len(addrs), timeout))
			},
		},
		{
			// sql.Open takes only a DSN, and a DSN cannot name a CA, so the
			// client does not verify the certificate here.
			name:                   "sql.Open/DSN",
			noHTTPHandshakeTimeout: true,
			open: func(t *testing.T, protocol Protocol, dsnScheme string, addrs []string, _ userConfig, timeout time.Duration) func() error {
				require.Len(t, addrs, 1)
				db, err := sql.Open("clickhouse", fmt.Sprintf("%s://%s?secure=true&skip_verify=true&dial_timeout=%s", dsnScheme, addrs[0], timeout))
				require.NoError(t, err)
				return openSQL(t, db, protocol, connectLimit(len(addrs), timeout))
			},
		},
	}
	cases := []struct {
		name         string
		serverGroups []tls.CurveID
		// refuse is the way in which the server refuses a ClientHello that
		// offers X25519MLKEM768. Zero means that the server does not refuse
		// it.
		refuse refusal
		// clientGroups is the CurvePreferences of the user. Nil means the
		// crypto/tls defaults. A user who sets groups also sets TLS 1.3 as
		// the minimum version, unless noMinVersion is true.
		clientGroups []tls.CurveID
		noMinVersion bool
		// tls12 is true when the user also sets TLS 1.2 as the maximum version
		// and one TLS 1.2 cipher suite, and the server accepts TLS 1.2 too.
		tls12 bool
		// godebug holds a GODEBUG setting for each connect. The test adds it
		// to GODEBUG after the client is created, before that connect.
		godebug []string
		// want is the negotiated group. Zero means that the handshake must
		// fail.
		want tls.CurveID
	}{
		{
			name:         "default/server hybrid post-quantum only",
			serverGroups: []tls.CurveID{tls.X25519MLKEM768},
			want:         tls.X25519MLKEM768,
		},
		{
			name:         "default/server classical X25519 only",
			serverGroups: []tls.CurveID{tls.X25519},
			want:         tls.X25519,
		},
		{
			name:         "default/server hybrid and X25519",
			serverGroups: []tls.CurveID{tls.X25519MLKEM768, tls.X25519},
			want:         tls.X25519MLKEM768,
		},
		{
			// A client that then tries again with classical groups only
			// would lose the post-quantum key exchange with no error. The
			// server sends the internal_error alert of crypto/tls.
			name:         "default/server refuses a hybrid ClientHello",
			serverGroups: []tls.CurveID{tls.X25519},
			refuse:       refuseAlert,
		},
		{
			// The alert of a server that has no group in common with the
			// client.
			name:         "default/server sends handshake_failure on a hybrid ClientHello",
			serverGroups: []tls.CurveID{tls.X25519},
			refuse:       refuseHandshakeFailure,
		},
		{
			// The same, when the server closes the connection with no alert.
			name:         "default/server closes on a hybrid ClientHello",
			serverGroups: []tls.CurveID{tls.X25519},
			refuse:       refuseClose,
		},
		{
			// The same, when the server, or a middlebox, resets the TCP
			// connection.
			name:         "default/server resets on a hybrid ClientHello",
			serverGroups: []tls.CurveID{tls.X25519},
			refuse:       refuseReset,
		},
		{
			// The same, when the server, or a middlebox, reads the ClientHello
			// and does not answer, so that the timeout of the client ends the
			// handshake.
			name:         "default/server is silent on a hybrid ClientHello",
			serverGroups: []tls.CurveID{tls.X25519},
			refuse:       refuseSilent,
		},
		{
			// GODEBUG settings that remove groups from the crypto/tls
			// defaults: os.Setenv makes the runtime read GODEBUG again, and
			// crypto/tls reads these settings at each handshake. A client
			// with a copy of the default groups offers the removed groups
			// (Go 1.27; Go 1.26 removes them from a CurvePreferences list
			// too).
			name:         "changed default/server classical X25519 only",
			serverGroups: []tls.CurveID{tls.X25519},
			godebug:      []string{"tlssecpmlkem=0", "tlsmlkem=0"},
			want:         tls.X25519,
		},
		{
			name:         "user X25519/server hybrid and X25519",
			serverGroups: []tls.CurveID{tls.X25519MLKEM768, tls.X25519},
			clientGroups: []tls.CurveID{tls.X25519},
			want:         tls.X25519,
		},
		{
			name:         "user X25519 with no minimum version/server hybrid and X25519",
			serverGroups: []tls.CurveID{tls.X25519MLKEM768, tls.X25519},
			clientGroups: []tls.CurveID{tls.X25519},
			noMinVersion: true,
			want:         tls.X25519,
		},
		{
			name:         "user hybrid and X25519/server classical X25519 only",
			serverGroups: []tls.CurveID{tls.X25519},
			clientGroups: []tls.CurveID{tls.X25519MLKEM768, tls.X25519},
			want:         tls.X25519,
		},
		{
			// A group list of the user, when GODEBUG turns the hybrid group
			// off after the client is created. Go 1.27 keeps the list of the
			// user, Go 1.26 removes the group from it too: the reference shows
			// the change.
			name:         "user X25519 and hybrid with a changed default/server classical X25519 only",
			serverGroups: []tls.CurveID{tls.X25519},
			clientGroups: []tls.CurveID{tls.X25519, tls.X25519MLKEM768},
			godebug:      []string{"tlsmlkem=0"},
			want:         tls.X25519,
		},
		{
			// A list of three groups: the client must keep the third too.
			name:         "user hybrid, X25519 and P-256/server P-256 only",
			serverGroups: []tls.CurveID{tls.CurveP256},
			clientGroups: []tls.CurveID{tls.X25519MLKEM768, tls.X25519, tls.CurveP256},
			want:         tls.CurveP256,
		},
		{
			// TLS 1.2 only, with one cipher suite: the client must keep the
			// maximum version and the cipher suites of the user.
			name:         "user TLS 1.2 with one cipher suite/server TLS 1.2 and 1.3 X25519",
			serverGroups: []tls.CurveID{tls.X25519},
			clientGroups: []tls.CurveID{tls.X25519},
			noMinVersion: true,
			tls12:        true,
			want:         tls.X25519,
		},
		{
			// With no minimum version, the client must also offer TLS 1.2,
			// as a crypto/tls client does with this list.
			name:         "user hybrid and X25519 with no minimum version/server classical X25519 only",
			serverGroups: []tls.CurveID{tls.X25519},
			clientGroups: []tls.CurveID{tls.X25519MLKEM768, tls.X25519},
			noMinVersion: true,
			want:         tls.X25519,
		},
		{
			name:         "user hybrid only/server classical X25519 only",
			serverGroups: []tls.CurveID{tls.X25519},
			clientGroups: []tls.CurveID{tls.X25519MLKEM768},
		},
		{
			name:         "user SecP256r1MLKEM768/server two hybrid groups",
			serverGroups: []tls.CurveID{tls.X25519MLKEM768, tls.SecP256r1MLKEM768},
			clientGroups: []tls.CurveID{tls.SecP256r1MLKEM768},
			want:         tls.SecP256r1MLKEM768,
		},
	}

	for _, c := range cases {
		for _, p := range protocols {
			for _, e := range entryPoints {
				if (c.clientGroups != nil && !e.userTLS) || (e.httpOnly && p.protocol != HTTP) {
					continue
				}
				// Over HTTP, the timeout is for the whole connect: with a silent
				// first address, the client never dials the second address. The
				// native protocol has a timeout for each address, and the time
				// limit of the test for a connect (connectLimit) has room for a
				// timeout of each address. Open also limits its whole acquire to
				// the dial timeout: if its native dial starts to use that
				// context, Open stops after a silent first address, as over
				// HTTP, and its cases here fail. That is a change of the
				// failover, which the test reports.
				if c.refuse == refuseSilent && e.first == firstRefusesTLS && p.protocol == HTTP {
					continue
				}
				t.Run(p.name+"/"+e.name+"/"+c.name, func(t *testing.T) {
					if c.refuse == refuseSilent && e.noHTTPHandshakeTimeout && p.protocol == HTTP {
						t.Skip("over HTTP, the client waits for the TLS handshake with no end: https://github.com/ClickHouse/clickhouse-go/issues/2342")
					}
					requireStartGODEBUG(t)
					serverTLS := &tls.Config{
						Certificates:     []tls.Certificate{cert},
						MinVersion:       tls.VersionTLS13,
						CurvePreferences: c.serverGroups,
					}
					if c.tls12 {
						serverTLS.MinVersion = tls.VersionTLS12
					}
					if c.refuse != 0 {
						serverTLS.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
							if !slices.Contains(hello.SupportedCurves, tls.X25519MLKEM768) {
								return nil, nil
							}
							return nil, refuseClientHello(hello, c.refuse)
						}
					}
					addr, handshakes := p.serve(t, serverTLS)
					addrs := []string{addr}
					var firstHandshakes *tlsHandshakes
					switch e.first {
					case firstRefusesTCP:
						addrs = []string{refusedAddr(), addr}
					case firstRefusesTLS:
						refuse := c.refuse
						if refuse == 0 {
							refuse = refuseAlert
						}
						var first string
						first, firstHandshakes = p.serve(t, &tls.Config{
							Certificates: []tls.Certificate{cert},
							MinVersion:   tls.VersionTLS13,
							GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
								return nil, refuseClientHello(hello, refuse)
							},
						})
						addrs = []string{first, addr}
					}

					// The reference comes before the client is created, so that
					// a client that changes a setting of the process when it is
					// created fails. A case that changes GODEBUG reads the
					// reference again after each change.
					var minVersion uint16
					if c.clientGroups != nil && !c.noMinVersion {
						minVersion = tls.VersionTLS13
					}
					want := reference(t, userTLS(c.clientGroups, minVersion, c.tls12))
					if c.refuse == refuseSilent {
						// The silent cases change no setting of the process,
						// and wait for the timeouts of the client, so they run
						// at the same time. The shared reference server must
						// be read before.
						t.Parallel()
					}
					var (
						mu sync.Mutex
						// verified counts the handshakes in which the client
						// verified the certificate with the CA of the user.
						verified     int
						userSettings map[string]any
						userConfig   *tls.Config
					)
					user := func(cfg *tls.Config) *tls.Config {
						// The client gets its own copy of the pool and of the
						// groups, so that it cannot change the pool of the other
						// subtests or the groups of the cases.
						cfg.RootCAs = roots.Clone()
						if c.clientGroups != nil {
							cfg.CurvePreferences = slices.Clone(c.clientGroups)
						}
						if minVersion != 0 {
							cfg.MinVersion = minVersion
						}
						if c.tls12 {
							cfg.MaxVersion, cfg.CipherSuites = tls.VersionTLS12, []uint16{tls12Suite}
						}
						// VerifyConnection does not change the key exchange.
						// It counts the handshakes, and requires a certificate
						// chain that the client verified: a client that does
						// not verify the certificate fails. Then it returns the
						// result of the VerifyConnection that the configuration
						// had, if any. Today no entry point gives one, but a
						// configuration that ParseDSN makes could.
						next := cfg.VerifyConnection
						cfg.VerifyConnection = func(state tls.ConnectionState) error {
							mu.Lock()
							verified++
							mu.Unlock()
							if len(state.VerifiedChains) == 0 {
								return errors.New("the client did not verify the certificate of the server")
							}
							if next != nil {
								return next(state)
							}
							return nil
						}
						userConfig, userSettings = cfg, tlsSettings(cfg)
						return cfg
					}
					timeout := dialTimeout
					if c.refuse == refuseSilent {
						// The client gives up after its timeout.
						timeout = silentTimeout
					}
					connect := e.open(t, p.protocol, p.dsnScheme, addrs, user, timeout)
					var (
						wantOffered                 []clientHello
						wantNegotiated              []tls.CurveID
						wantGODEBUG, wantGODEBUGSet = startGODEBUG, startGODEBUGSet
					)
					for i := range 2 {
						if i < len(c.godebug) {
							// The last setting of a key wins.
							wantGODEBUG, wantGODEBUGSet = strings.TrimPrefix(os.Getenv("GODEBUG")+","+c.godebug[i], ","), true
							t.Setenv("GODEBUG", wantGODEBUG)
							want = reference(t, userTLS(c.clientGroups, minVersion, c.tls12))
						}
						wantOffered = append(wantOffered, want)
						start := time.Now()
						err := connect()
						elapsed := time.Since(start)
						if c.want == 0 {
							require.Error(t, err, "connect %d", i+1)
							// A refused connect ends with the error of the
							// refusal. A connect that waits for the timeout
							// could hide a retry that the timeout cuts off
							// before its TCP connection. Only a silent server
							// makes the client wait for its timeout.
							if c.refuse != refuseSilent {
								require.Less(t, elapsed, timeout, "connect %d: a refused connect must end before the timeout of the client", i+1)
							}
						} else {
							require.NoError(t, err, "connect %d", i+1)
							wantNegotiated = append(wantNegotiated, c.want)
						}

						// A test server records the ClientHello of a connection
						// before it answers it, refuses it or closes the
						// connection, and connect waits for one of these. A
						// silent server answers nothing, so the test waits for
						// the record of each silent server: the first address
						// can record its ClientHello after the last address.
						if c.refuse == refuseSilent {
							handshakes.wait(t, len(wantOffered), dialTimeout)
							if firstHandshakes != nil {
								firstHandshakes.wait(t, len(wantOffered), dialTimeout)
							}
						}
						offered, negotiated := handshakes.get(t)
						require.Equal(t, wantOffered, offered,
							"after connect %d, first ClientHello of each TLS connection: got %v, want %v", i+1, offered, wantOffered)
						require.Equal(t, wantNegotiated, negotiated,
							"after connect %d, group of each completed handshake: got %v, want %v", i+1, negotiated, wantNegotiated)
						require.Equal(t, len(offered), handshakes.tcpConnections(),
							"after connect %d, TCP connections: each must send one ClientHello", i+1)
						if firstHandshakes != nil {
							offered, negotiated := firstHandshakes.get(t)
							require.Equal(t, wantOffered, offered,
								"after connect %d, first ClientHello of each TLS connection to the first address: got %v, want %v", i+1, offered, wantOffered)
							require.Empty(t, negotiated, "completed handshakes with the first address: %v", negotiated)
							require.Equal(t, len(offered), firstHandshakes.tcpConnections(),
								"after connect %d, TCP connections to the first address: each must send one ClientHello", i+1)
						}
						if userConfig != nil {
							require.Empty(t, changedTLSSettings(userSettings, tlsSettings(userConfig)),
								"after connect %d, fields of the TLS configuration of the user that the client changed", i+1)
							mu.Lock()
							n := verified
							mu.Unlock()
							require.Equal(t, len(wantNegotiated), n,
								"after connect %d, handshakes in which the client verified the certificate with the CA of the user", i+1)
						}
						value, set := os.LookupEnv("GODEBUG")
						require.Equal(t, [2]any{wantGODEBUG, wantGODEBUGSet}, [2]any{value, set},
							"after connect %d, the client changed the GODEBUG variable (value, set)", i+1)
					}
				})
			}
		}
	}

	// A user who turns TLS on with no CA and no skip_verify. The client
	// verifies the certificate with the roots of the system, which do not
	// trust the test certificate. In TLS 1.3, the key exchange comes before
	// the certificate: the client must make the same ClientHello as with a CA,
	// and complete the key exchange with the only group of the server,
	// X25519MLKEM768, before it fails on the certificate.
	for _, p := range protocols {
		for _, e := range []struct {
			name string
			open func(t *testing.T, protocol Protocol, dsnScheme, addr string) func() error
		}{
			{
				name: "Open/ParseDSN",
				open: func(t *testing.T, _ Protocol, dsnScheme, addr string) func() error {
					opt, err := ParseDSN(fmt.Sprintf("%s://%s?secure=true", dsnScheme, addr))
					require.NoError(t, err)
					opt.DialTimeout = dialTimeout
					return openClient(t, opt)
				},
			},
			{
				name: "sql.Open/DSN",
				open: func(t *testing.T, protocol Protocol, dsnScheme, addr string) func() error {
					db, err := sql.Open("clickhouse", fmt.Sprintf("%s://%s?secure=true&dial_timeout=%s", dsnScheme, addr, dialTimeout))
					require.NoError(t, err)
					return openSQL(t, db, protocol, connectLimit(1, dialTimeout))
				},
			},
		} {
			t.Run(p.name+"/"+e.name+"/default trust/server hybrid post-quantum only", func(t *testing.T) {
				requireStartGODEBUG(t)
				addr, handshakes := p.serve(t, &tls.Config{
					Certificates:     []tls.Certificate{cert},
					MinVersion:       tls.VersionTLS13,
					CurvePreferences: []tls.CurveID{tls.X25519MLKEM768},
				})
				// The CA does not change the ClientHello.
				want := reference(t, userTLS(nil, 0, false))
				connect := e.open(t, p.protocol, p.dsnScheme, addr)
				var wantOffered []clientHello
				for i := range 2 {
					wantOffered = append(wantOffered, want)
					start := time.Now()
					err := connect()
					elapsed := time.Since(start)
					var unknownAuthority x509.UnknownAuthorityError
					require.ErrorAs(t, err, &unknownAuthority, "connect %d: the error must be about the certificate", i+1)
					require.Less(t, elapsed, dialTimeout, "connect %d: a refused connect must end before the timeout of the client", i+1)
					offered, negotiated := handshakes.get(t)
					require.Equal(t, wantOffered, offered,
						"after connect %d, first ClientHello of each TLS connection: got %v, want %v", i+1, offered, wantOffered)
					require.Empty(t, negotiated, "after connect %d, completed handshakes: %v", i+1, negotiated)
					require.Equal(t, len(offered), handshakes.tcpConnections(),
						"after connect %d, TCP connections: each must send one ClientHello", i+1)
				}
			})
		}
	}
}

// requireStartGODEBUG fails the test when the GODEBUG variable is not the
// same as at the start of the process.
func requireStartGODEBUG(t *testing.T) {
	t.Helper()
	value, set := os.LookupEnv("GODEBUG")
	require.Equal(t, [2]any{startGODEBUG, startGODEBUGSet}, [2]any{value, set}, "the GODEBUG variable (value, set) changed after the start of the process")
}

// TestTLSExecGODEBUG checks execGODEBUG, the reference of the GODEBUG checks of
// TestTLSKeyExchangeGroup.
func TestTLSExecGODEBUG(t *testing.T) {
	// No code of the client or of the tests changes GODEBUG before the tests
	// start. The test does not log the value.
	value, set := execGODEBUG()
	now, nowSet := os.LookupEnv("GODEBUG")
	require.True(t, value == now && set == nowSet, "the GODEBUG variable of the process is not the one that the process got at its exec")
	if _, err := os.ReadFile("/proc/self/environ"); err != nil {
		t.Log("/proc/self/environ cannot be read: execGODEBUG gives the variable as it is now")
		return
	}
	// A change of the variable does not change what execGODEBUG returns. The
	// change adds a key that Go does not know, so it changes no setting.
	changedValue := strings.TrimPrefix(now+",polyglotunknownsetting=1", ",")
	t.Setenv("GODEBUG", changedValue)
	changed, changedSet := execGODEBUG()
	require.True(t, changed == value && changedSet == set, "execGODEBUG returns the GODEBUG variable as it is now, not as the process got it at its exec")
}

// referenceClientHello starts a TLS server, and returns a function that gives
// the parts of the first ClientHello of a crypto/tls client with the given
// tls.Config that the tests compare. The server starts once, before the
// subtests. It refuses each ClientHello after it records it, so the reference
// does not depend on the groups that the server accepts.
func referenceClientHello(t *testing.T, cert tls.Certificate, timeout time.Duration) func(*testing.T, *tls.Config) clientHello {
	t.Helper()
	addr, handshakes := serveNativeTLSHello(t, &tls.Config{
		Certificates: []tls.Certificate{cert},
		GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			return nil, refuseClientHello(hello, refuseAlert)
		},
	})
	return func(t *testing.T, cfg *tls.Config) clientHello {
		t.Helper()
		before, _ := handshakes.get(t)
		dialer := &tls.Dialer{NetDialer: &net.Dialer{Timeout: timeout}, Config: cfg}
		_, err := dialer.Dial("tcp", addr)
		require.Error(t, err, "the reference server refuses each ClientHello")
		offered, _ := handshakes.get(t)
		require.Equal(t, len(before)+1, len(offered), "ClientHellos of one dial of the reference (dial error: %v)", err)
		if slices.Contains(offered[len(before)].Versions, tls.VersionTLS13) {
			require.NotEmpty(t, offered[len(before)].KeyShares)
		}
		return offered[len(before)]
	}
}

// TestTLSClientHelloKeyShares checks that the test servers of
// TestTLSKeyExchangeGroup read the groups of the key shares of a ClientHello.
func TestTLSClientHelloKeyShares(t *testing.T) {
	const dialTimeout = 5 * time.Second
	cert, roots := newTLSTestCertificate(t)

	type keyShareCase struct {
		curves, shares []tls.CurveID
	}
	// A crypto/tls client sends the same key shares for these lists in each Go
	// release.
	keyShareCases := []keyShareCase{
		{[]tls.CurveID{tls.CurveP256}, []tls.CurveID{tls.CurveP256}},
		// Only these two lists name P-521, so a server that records only the
		// groups of the other lists fails.
		{[]tls.CurveID{tls.CurveP521}, []tls.CurveID{tls.CurveP521}},
		{[]tls.CurveID{tls.CurveP384, tls.CurveP521}, []tls.CurveID{tls.CurveP384}},
		{[]tls.CurveID{tls.X25519, tls.CurveP256}, []tls.CurveID{tls.X25519}},
		// crypto/tls can put a list in an order of its own (FIPS 140-3 mode
		// does), and then the list does not run: one of the two orders runs.
		{[]tls.CurveID{tls.CurveP256, tls.CurveP384}, []tls.CurveID{tls.CurveP256}},
		{[]tls.CurveID{tls.CurveP384, tls.CurveP256}, []tls.CurveID{tls.CurveP384}},
		{[]tls.CurveID{tls.X25519MLKEM768, tls.X25519}, []tls.CurveID{tls.X25519MLKEM768, tls.X25519}},
		{[]tls.CurveID{tls.SecP256r1MLKEM768, tls.CurveP256}, []tls.CurveID{tls.SecP256r1MLKEM768, tls.CurveP256}},
		{[]tls.CurveID{tls.SecP384r1MLKEM1024, tls.CurveP384}, []tls.CurveID{tls.SecP384r1MLKEM1024, tls.CurveP384}},
		// One hybrid key share, also when the list has another group.
		{[]tls.CurveID{tls.X25519MLKEM768, tls.CurveP384}, []tls.CurveID{tls.X25519MLKEM768}},
		// Hybrid groups only, as GODEBUG tlskex=pq allows.
		{[]tls.CurveID{tls.X25519MLKEM768, tls.SecP384r1MLKEM1024}, []tls.CurveID{tls.X25519MLKEM768}},
		{[]tls.CurveID{tls.X25519MLKEM768}, []tls.CurveID{tls.X25519MLKEM768}},
	}
	for _, c := range keyShareCases {
		t.Run(fmt.Sprint(c.curves), func(t *testing.T) {
			// FIPS 140-3 mode and GODEBUG settings (tlsmlkem, tlssecpmlkem,
			// tlskex) can remove groups. Then crypto/tls offers other groups
			// than the list, or sends no ClientHello, and the list does not
			// run.
			if offered := plainOffer(t, c.curves).Groups; !slices.Equal(offered, c.curves) {
				t.Skipf("crypto/tls offers %v, not %v", offered, c.curves)
			}
			record := plainClientHelloRecord(t, &tls.Config{ServerName: "127.0.0.1", CurvePreferences: c.curves})
			shares, err := parseKeyShareGroups(record)
			require.NoError(t, err)
			require.Equal(t, c.shares, shares)

			// The same ClientHello in records of 100 bytes.
			msg := record[5:]
			var split []byte
			for len(msg) > 0 {
				n := min(100, len(msg))
				split = append(split, 22, 3, 1, byte(n>>8), byte(n))
				split = append(split, msg[:n]...)
				msg = msg[n:]
			}
			shares, err = parseKeyShareGroups(split)
			require.NoError(t, err)
			require.Equal(t, c.shares, shares, "ClientHello in records of 100 bytes")

			// A record with the first half of the ClientHello: the message is
			// shorter than its length.
			half := record[5 : 5+(len(record)-5)/2]
			_, err = parseKeyShareGroups(append([]byte{22, 3, 1, byte(len(half) >> 8), byte(len(half))}, half...))
			require.Error(t, err, "first half of the ClientHello")

			// The record without its last byte, and the record with the
			// header of a record that the data does not hold.
			_, err = parseKeyShareGroups(record[:len(record)-1])
			require.Error(t, err, "record without its last byte")
			_, err = parseKeyShareGroups(append(slices.Clone(record), 22, 3, 1, 0, 9))
			require.Error(t, err, "ClientHello and a short record")

			// A handshake message length that is one byte short.
			short := slices.Clone(record)
			n := int(short[6])<<16 | int(short[7])<<8 | int(short[8])
			n--
			short[6], short[7], short[8] = byte(n>>16), byte(n>>8), byte(n)
			_, err = parseKeyShareGroups(short)
			require.Error(t, err, "handshake message length one byte short")
		})
	}

	// The servers record each connection on its own: one listener gets a
	// connection with the default groups, then one with each list of the table
	// that runs. The expected groups, cipher suites and TLS versions come from
	// a crypto/tls server, the expected key shares from the table. The default groups are
	// more than three, and some lists have more groups than key shares.
	for _, s := range []struct {
		name  string
		serve func(*testing.T, *tls.Config) (string, *tlsHandshakes)
	}{
		{"native", serveNativeTLSHello},
		{"http", serveHTTPTLSHello},
	} {
		t.Run("server/"+s.name, func(t *testing.T) {
			var conns []keyShareCase
			// FIPS 140-3 mode can make crypto/tls send no ClientHello with the
			// default groups.
			if plainOffer(t, nil).Groups != nil {
				conns = append(conns, keyShareCase{})
			}
			// The lists of the table that run, chosen as in the subtests above.
			for _, c := range keyShareCases {
				if slices.Equal(plainOffer(t, c.curves).Groups, c.curves) {
					conns = append(conns, c)
				}
			}
			if len(conns) == 0 {
				t.Skip("crypto/tls sends no ClientHello with the default groups or a list of the table")
			}
			// The server accepts each group that a list of the table has.
			addr, handshakes := s.serve(t, &tls.Config{
				Certificates: []tls.Certificate{cert},
				MinVersion:   tls.VersionTLS13,
				CurvePreferences: []tls.CurveID{
					tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024,
					tls.X25519, tls.CurveP256, tls.CurveP384, tls.CurveP521,
				},
			})
			for _, c := range conns {
				dialer := &tls.Dialer{
					NetDialer: &net.Dialer{Timeout: dialTimeout},
					Config:    &tls.Config{RootCAs: roots, CurvePreferences: c.curves},
				}
				conn, err := dialer.Dial("tcp", addr)
				require.NoError(t, err, "groups %v", c.curves)
				require.NoError(t, conn.Close())
			}
			offered, _ := handshakes.get(t)
			require.Len(t, offered, len(conns))
			for i, c := range conns {
				plain := plainOffer(t, c.curves)
				require.Equal(t, plain.Groups, offered[i].Groups, "groups of the ClientHello with groups %v", c.curves)
				require.Equal(t, plain.CipherSuites, offered[i].CipherSuites, "cipher suites of the ClientHello with groups %v", c.curves)
				require.Equal(t, plain.Versions, offered[i].Versions, "TLS versions of the ClientHello with groups %v", c.curves)
				if c.curves != nil {
					require.Equal(t, c.shares, offered[i].KeyShares, "key shares of the ClientHello with groups %v", c.curves)
				}
			}
		})
	}

	t.Run("synthetic", func(t *testing.T) {
		// One key share for X25519, with a key of 2 bytes.
		x25519 := []byte{0x00, 0x1d, 0x00, 0x02, 0xaa, 0xbb}
		shares, err := parseKeyShareGroups(clientHelloRecord(x25519))
		require.NoError(t, err)
		require.Equal(t, []tls.CurveID{tls.X25519}, shares)
		// Two key shares, X25519 and P-256.
		shares, err = parseKeyShareGroups(clientHelloRecord(append(slices.Clone(x25519), 0x00, 0x17, 0x00, 0x02, 0xcc, 0xdd)))
		require.NoError(t, err)
		require.Equal(t, []tls.CurveID{tls.X25519, tls.CurveP256}, shares)
		// No key share: the client asks the server to select a group (RFC
		// 8446, section 4.2.8).
		shares, err = parseKeyShareGroups(clientHelloRecord(nil))
		require.NoError(t, err)
		require.Empty(t, shares, "empty key_share list")

		// The same ClientHello with supported_versions in place of key_share.
		noKeyShare := clientHelloRecord(x25519)
		noKeyShare[52], noKeyShare[53] = 0x00, 0x2b
		for _, c := range []struct {
			name string
			data []byte
		}{
			{"no data", nil},
			{"record longer than the data", []byte{22, 3, 1, 0, 9}},
			{"not a ClientHello", []byte{22, 3, 1, 0, 1, 2}},
			{"no key_share extension", noKeyShare},
			// The second key share says that its key has 5 bytes, but the
			// list has only 1 byte after its length.
			{"truncated second key share", clientHelloRecord(append(slices.Clone(x25519), 0x00, 0x17, 0x00, 0x05, 0x01))},
		} {
			_, err := parseKeyShareGroups(c.data)
			require.Error(t, err, c.name)
		}
	})
}

// plainOffer returns the groups, the cipher suites and the TLS versions that a
// crypto/tls client with the given CurvePreferences offers, as a crypto/tls
// server reads them, or a zero clientHello when the client sends no
// ClientHello. It does not use the test servers or the key_share parser.
func plainOffer(t *testing.T, curves []tls.CurveID) clientHello {
	t.Helper()
	client, server := net.Pipe()
	deadline := time.Now().Add(10 * time.Second)
	require.NoError(t, client.SetDeadline(deadline))
	require.NoError(t, server.SetDeadline(deadline))
	var offer clientHello
	serverDone := make(chan error, 1)
	// The goroutine stops when the server handshake fails: after the
	// ClientHello, or when the client closes its end with no ClientHello.
	go func() {
		err := tls.Server(server, &tls.Config{
			GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
				offer = clientHello{
					Groups:       slices.Clone(hello.SupportedCurves),
					CipherSuites: slices.Clone(hello.CipherSuites),
					Versions:     slices.Clone(hello.SupportedVersions),
				}
				return nil, errors.New("ClientHello read")
			},
		}).Handshake()
		serverDone <- errors.Join(err, server.Close())
	}()
	clientErr := tls.Client(client, &tls.Config{ServerName: "127.0.0.1", CurvePreferences: curves}).Handshake()
	require.Error(t, clientErr, "handshake with a server that refuses each ClientHello")
	require.NoError(t, client.Close())
	require.Error(t, <-serverDone)
	return offer
}

// clientHelloRecord returns a TLS record with a ClientHello that has one
// extension, key_share, with the client_shares list shares. Its first
// extension type is at bytes 52 and 53.
func clientHelloRecord(shares []byte) []byte {
	ext := []byte{0x00, 0x33, byte((len(shares) + 2) >> 8), byte(len(shares) + 2), byte(len(shares) >> 8), byte(len(shares))}
	ext = append(ext, shares...)
	body := make([]byte, 2+32)                  // legacy_version, random
	body = append(body, 0)                      // legacy_session_id
	body = append(body, 0x00, 0x02, 0x13, 0x01) // cipher_suites
	body = append(body, 0x01, 0x00)             // legacy_compression_methods
	body = append(body, byte(len(ext)>>8), byte(len(ext)))
	body = append(body, ext...)
	msg := append([]byte{1, byte(len(body) >> 16), byte(len(body) >> 8), byte(len(body))}, body...)
	return append([]byte{22, 3, 1, byte(len(msg) >> 8), byte(len(msg))}, msg...)
}

// plainClientHelloRecord returns the first TLS record that a crypto/tls client
// with cfg sends: its ClientHello.
func plainClientHelloRecord(t *testing.T, cfg *tls.Config) []byte {
	t.Helper()
	client, server := net.Pipe()
	// The cleanup also closes the server end when a read below fails.
	t.Cleanup(func() { require.NoError(t, server.Close()) })
	handshake := make(chan error, 1)
	// The goroutine stops when the handshake fails: the test closes the server
	// end of the pipe after it reads the ClientHello, or when the test ends.
	go func() {
		err := tls.Client(client, cfg).Handshake()
		handshake <- errors.Join(err, client.Close())
	}()
	require.NoError(t, server.SetDeadline(time.Now().Add(10*time.Second)))
	header := make([]byte, 5)
	_, err := io.ReadFull(server, header)
	require.NoError(t, err)
	body := make([]byte, binary.BigEndian.Uint16(header[3:5]))
	_, err = io.ReadFull(server, body)
	require.NoError(t, err)
	require.NoError(t, server.Close())
	require.Error(t, <-handshake, "handshake with no server")
	return append(header, body...)
}

// refusal is a way in which a test server stops the TLS handshake after the
// ClientHello.
type refusal int

const (
	// refuseAlert: crypto/tls sends an internal_error alert.
	refuseAlert refusal = 1 + iota
	// refuseHandshakeFailure: the server sends a handshake_failure alert, the
	// alert of a server that has no group in common with the client, and
	// closes the connection.
	refuseHandshakeFailure
	// refuseClose: the server closes the connection with no alert.
	refuseClose
	// refuseReset: the server resets the TCP connection.
	refuseReset
	// refuseSilent: the server reads and sends nothing, until the client
	// closes the connection. Over HTTP, the client does not close it after its
	// timeout. Then the HTTPS test server closes it at the end of the test.
	refuseSilent
)

// refuseClientHello stops the TLS handshake of hello in the way mode, and
// returns the error for GetConfigForClient.
func refuseClientHello(hello *tls.ClientHelloInfo, mode refusal) error {
	err := errors.New("the test server refuses the ClientHello")
	switch mode {
	case refuseHandshakeFailure:
		// A fatal handshake_failure alert record (RFC 8446, section 6).
		_, writeErr := hello.Conn.Write([]byte{21, 3, 3, 0, 2, 2, 40})
		return errors.Join(err, writeErr, hello.Conn.Close())
	case refuseClose:
		// The server then cannot send its alert.
		return errors.Join(err, hello.Conn.Close())
	case refuseReset:
		recording, ok := hello.Conn.(*helloRecordingConn)
		if !ok {
			return errors.Join(err, fmt.Errorf("the test server reads a %T, not a helloRecordingConn", hello.Conn))
		}
		tcp, ok := recording.Conn.(*net.TCPConn)
		if !ok {
			return errors.Join(err, fmt.Errorf("the test server reads a %T, not a TCP connection", recording.Conn))
		}
		// With a linger time of 0, Close sends a TCP reset.
		return errors.Join(err, tcp.SetLinger(0), hello.Conn.Close())
	case refuseSilent:
		_, readErr := io.Copy(io.Discard, hello.Conn)
		return errors.Join(err, readErr, hello.Conn.Close())
	}
	return err
}

// connectProxy starts an HTTP proxy that opens tunnels (CONNECT) to target,
// and to no other address, and returns its URL and the number of tunnels that
// it opened. Each tunnel is one TCP connection to target, so the test server
// counts the connections of the tunnels too.
func connectProxy(t *testing.T, target string, timeout time.Duration) (*url.URL, *atomic.Int32) {
	t.Helper()
	tunnels := new(atomic.Int32)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect || r.Host != target {
			http.Error(w, "the test proxy opens tunnels to the test server only", http.StatusForbidden)
			return
		}
		server, err := net.DialTimeout("tcp", target, timeout)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer server.Close()
		client, buffered, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer client.Close()
		// The count comes before the answer, so the client sees it.
		tunnels.Add(1)
		if _, err := client.Write([]byte("HTTP/1.1 200 Connection established\r\n\r\n")); err != nil {
			return
		}
		// The tunnel ends when one of the two ends closes its connection.
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = io.Copy(server, buffered)
			_ = server.Close()
		}()
		// A reset of the connection to target resets the connection to the
		// client too, as with no proxy.
		if _, err := io.Copy(client, server); errors.Is(err, syscall.ECONNRESET) {
			if tcp, ok := client.(*net.TCPConn); ok {
				_ = tcp.SetLinger(0)
			}
		}
		_ = client.Close()
		<-done
	}))
	t.Cleanup(srv.Close)
	proxy, err := url.Parse(srv.URL)
	require.NoError(t, err)
	return proxy, tunnels
}

// tlsSettings returns each exported field of a TLS configuration, by name, also
// the fields of a later Go release. A list, a map, an array and a struct are
// copies, element by element and also the lists and maps in them, so a change
// in place, such as a new order of a list or a new entry of a map, is a change.
// A certificate pool is given by its address and a copy made with
// CertPool.Clone, so another pool, also with the same certificates, and a
// certificate that is added to the pool are changes. Another pointer field, also of a struct
// that a pointer field points to, is given by its address and by the value that
// it points to (for a struct, its exported fields, in the same way), so a
// change in place through the pointer is a change too. A pointer in an element
// of a list, of a map or of a struct value is compared with reflect.DeepEqual:
// the same pointer is always the same there, but the TLS configurations of
// TestTLSKeyExchangeGroup have no such pointer. A function is given by the
// address of its code: a field that is set or cleared, or that gets another
// pointer or function, is a change. Another closure of the same function
// literal is not. An interface is given by its dynamic value: a value that
// holds a function, such as a struct with a function field, always counts as
// changed, and so does a function in an element of a list or a map, but the TLS
// configurations of TestTLSKeyExchangeGroup set no interface field and no such
// list or map. Other values are given as they are.
func tlsSettings(c *tls.Config) map[string]any {
	return exportedSettings(reflect.ValueOf(c).Elem(), map[uintptr]bool{})
}

// exportedSettings returns each exported field of a struct, by name, with
// settingValue. seen holds the pointers that the fields of v are behind, so
// that a pointer back to one of them ends the copy.
func exportedSettings(v reflect.Value, seen map[uintptr]bool) map[string]any {
	settings := map[string]any{}
	for i := 0; i < v.NumField(); i++ {
		if field := v.Type().Field(i); field.IsExported() {
			settings[field.Name] = settingValue(v.Field(i), seen)
		}
	}
	return settings
}

// certPoolSetting is a certificate pool in tlsSettings: its address, and a copy
// of the pool. A nil pool is the system pool of the client.
type certPoolSetting struct {
	address uintptr
	pool    *x509.CertPool
}

// certPoolType is the type of a certificate pool field.
var certPoolType = reflect.TypeFor[*x509.CertPool]()

// pointerSetting is the value of a pointer in tlsSettings: its address, and
// the value that it points to.
type pointerSetting struct {
	address uintptr
	value   any
}

// settingValue returns the value of a field for tlsSettings.
func settingValue(v reflect.Value, seen map[uintptr]bool) any {
	switch v.Kind() {
	case reflect.Pointer:
		if v.Type() == certPoolType {
			if v.IsNil() {
				return certPoolSetting{}
			}
			return certPoolSetting{address: v.Pointer(), pool: v.Interface().(*x509.CertPool).Clone()}
		}
		if v.IsNil() {
			return pointerSetting{}
		}
		address := v.Pointer()
		if seen[address] {
			return pointerSetting{address: address}
		}
		seen[address] = true
		defer delete(seen, address)
		if v.Elem().Kind() == reflect.Struct {
			return pointerSetting{address: address, value: exportedSettings(v.Elem(), seen)}
		}
		return pointerSetting{address: address, value: settingValue(v.Elem(), seen)}
	case reflect.Func, reflect.Chan, reflect.UnsafePointer:
		return v.Pointer()
	case reflect.Interface:
		if v.IsNil() {
			return nil
		}
		return settingValue(v.Elem(), seen)
	case reflect.Slice, reflect.Map, reflect.Array, reflect.Struct:
		return copySetting(v).Interface()
	default:
		return v.Interface()
	}
}

// copySetting returns a copy of a list, a map, an array or a struct, with a
// copy of each element and of each exported field of a struct. An unexported
// field of a struct and the value of a pointer, a function or an interface are
// not copied.
func copySetting(v reflect.Value) reflect.Value {
	switch v.Kind() {
	case reflect.Slice:
		if v.IsNil() {
			return v
		}
		c := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := 0; i < v.Len(); i++ {
			c.Index(i).Set(copySetting(v.Index(i)))
		}
		return c
	case reflect.Array:
		c := reflect.New(v.Type()).Elem()
		for i := 0; i < v.Len(); i++ {
			c.Index(i).Set(copySetting(v.Index(i)))
		}
		return c
	case reflect.Map:
		if v.IsNil() {
			return v
		}
		c := reflect.MakeMapWithSize(v.Type(), v.Len())
		for entry := v.MapRange(); entry.Next(); {
			c.SetMapIndex(copySetting(entry.Key()), copySetting(entry.Value()))
		}
		return c
	case reflect.Struct:
		c := reflect.New(v.Type()).Elem()
		c.Set(v)
		for i := 0; i < v.NumField(); i++ {
			if v.Type().Field(i).IsExported() {
				c.Field(i).Set(copySetting(v.Field(i)))
			}
		}
		return c
	default:
		return v
	}
}

// changedTLSSettings returns the sorted names of the settings of tlsSettings
// that differ. It returns no values, because a value such as ServerName can
// name a host.
func changedTLSSettings(before, after map[string]any) []string {
	var changed []string
	for name, value := range before {
		if !equalSetting(value, after[name]) {
			changed = append(changed, name)
		}
	}
	slices.Sort(changed)
	return changed
}

// equalSetting reports whether two values of settingValue are the same. Two
// certificate pools are the same when they are the same pool, with the same
// certificates.
func equalSetting(a, b any) bool {
	switch a := a.(type) {
	case certPoolSetting:
		b, ok := b.(certPoolSetting)
		return ok && a.address == b.address && a.pool.Equal(b.pool)
	case pointerSetting:
		b, ok := b.(pointerSetting)
		return ok && a.address == b.address && equalSetting(a.value, b.value)
	case map[string]any:
		b, ok := b.(map[string]any)
		if !ok || len(a) != len(b) {
			return false
		}
		for name, value := range a {
			other, ok := b[name]
			if !ok || !equalSetting(value, other) {
				return false
			}
		}
		return true
	default:
		return reflect.DeepEqual(a, b)
	}
}

// holdsFunc reports whether a value of a type is a function, or has one in its
// elements or its fields, other than behind a pointer or an interface.
func holdsFunc(typ reflect.Type) bool {
	return holdsFuncVisited(typ, map[reflect.Type]bool{})
}

// holdsFuncVisited is holdsFunc for a type that is not in visited yet. A type
// can contain itself through a list or a map.
func holdsFuncVisited(typ reflect.Type, visited map[reflect.Type]bool) bool {
	if visited[typ] {
		return false
	}
	visited[typ] = true
	switch typ.Kind() {
	case reflect.Func:
		return true
	case reflect.Array, reflect.Slice, reflect.Map:
		return holdsFuncVisited(typ.Elem(), visited)
	case reflect.Struct:
		for i := 0; i < typ.NumField(); i++ {
			if holdsFuncVisited(typ.Field(i).Type, visited) {
				return true
			}
		}
	}
	return false
}

// TestTLSChangedSettings checks the comparison of the TLS configuration of the
// user in TestTLSKeyExchangeGroup.
func TestTLSChangedSettings(t *testing.T) {
	cert, _ := newTLSTestCertificate(t)
	otherCert, _ := newTLSTestCertificate(t)
	// Clone shares the lists and the pools, so each case gets a new
	// configuration, with its own copy of the certificate.
	newConfig := func() *tls.Config {
		own := cert
		own.Certificate = [][]byte{slices.Clone(cert.Certificate[0])}
		roots, clients := x509.NewCertPool(), x509.NewCertPool()
		roots.AddCert(cert.Leaf)
		clients.AddCert(cert.Leaf)
		return &tls.Config{
			Certificates:     []tls.Certificate{own},
			RootCAs:          roots,
			ClientCAs:        clients,
			CipherSuites:     []uint16{tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256, tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256},
			CurvePreferences: []tls.CurveID{tls.X25519MLKEM768, tls.X25519},
			NextProtos:       []string{"http/1.1"},
			VerifyConnection: func(tls.ConnectionState) error { return nil },
			KeyLogWriter:     io.Discard,
		}
	}
	unchanged := newConfig()
	require.Empty(t, changedTLSSettings(tlsSettings(unchanged), tlsSettings(unchanged)))
	require.Empty(t, changedTLSSettings(tlsSettings(unchanged), tlsSettings(unchanged.Clone())))
	// changed makes a change on the configuration itself, after its settings
	// are read, as a client would make it, and returns the names of the
	// changed settings.
	changed := func(change func(*tls.Config)) []string {
		c := newConfig()
		before := tlsSettings(c)
		change(c)
		return changedTLSSettings(before, tlsSettings(c))
	}
	// Changes of lists and pools in place, a function that is cleared or
	// replaced, and the interface fields.
	interfaceFields := map[string]func(*tls.Config){
		"ClientSessionCache": func(c *tls.Config) { c.ClientSessionCache = tls.NewLRUClientSessionCache(1) },
		"KeyLogWriter":       func(c *tls.Config) { c.KeyLogWriter = os.Stderr },
		"Rand":               func(c *tls.Config) { c.Rand = rand.Reader },
	}
	for name, change := range map[string]func(*tls.Config){
		"Certificates":     func(c *tls.Config) { c.Certificates[0].OCSPStaple = []byte{1} },
		"CipherSuites":     func(c *tls.Config) { c.CipherSuites[0], c.CipherSuites[1] = c.CipherSuites[1], c.CipherSuites[0] },
		"CurvePreferences": func(c *tls.Config) { c.CurvePreferences[0] = tls.X25519 },
		"NextProtos":       func(c *tls.Config) { c.NextProtos[0] = "h2" },
		"VerifyConnection": func(c *tls.Config) { c.VerifyConnection = nil },
		"RootCAs":          func(c *tls.Config) { c.RootCAs.AddCert(otherCert.Leaf) },
		"ClientCAs":        func(c *tls.Config) { c.ClientCAs.AddCert(otherCert.Leaf) },
	} {
		require.Equal(t, []string{name}, changed(change), name)
	}
	// Another pool with the same certificates.
	require.Equal(t, []string{"RootCAs"}, changed(func(c *tls.Config) { c.RootCAs = c.RootCAs.Clone() }))
	// A change in place of a list in an element of a list.
	require.Equal(t, []string{"Certificates"}, changed(func(c *tls.Config) { c.Certificates[0].Certificate[0][0] ^= 0xff }))
	require.Equal(t, []string{"VerifyConnection"}, changed(func(c *tls.Config) {
		c.VerifyConnection = func(tls.ConnectionState) error { return errors.New("another check") }
	}))
	for name, change := range interfaceFields {
		require.Equal(t, []string{name}, changed(change), name)
	}
	// Each exported field of tls.Config, also a field of a later Go release,
	// is compared: a non-zero value of its type is a change. The interface
	// fields have their cases above.
	var nonZero func(reflect.Type) (reflect.Value, bool)
	nonZero = func(typ reflect.Type) (reflect.Value, bool) {
		v := reflect.New(typ).Elem()
		switch typ.Kind() {
		case reflect.Bool:
			v.SetBool(true)
		case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			v.SetInt(1)
		case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
			v.SetUint(1)
		case reflect.Float32, reflect.Float64:
			v.SetFloat(1)
		case reflect.Complex64, reflect.Complex128:
			v.SetComplex(1)
		case reflect.String:
			v.SetString("x")
		case reflect.Chan:
			// MakeChan makes only a channel in both directions.
			v.Set(reflect.MakeChan(reflect.ChanOf(reflect.BothDir, typ.Elem()), 0).Convert(typ))
		case reflect.Slice:
			v.Set(reflect.MakeSlice(typ, 1, 1))
		case reflect.Map:
			v.Set(reflect.MakeMap(typ))
		case reflect.Pointer:
			v.Set(reflect.New(typ.Elem()))
		case reflect.Func:
			v.Set(reflect.MakeFunc(typ, func([]reflect.Value) []reflect.Value {
				out := make([]reflect.Value, typ.NumOut())
				for i := range out {
					out[i] = reflect.Zero(typ.Out(i))
				}
				return out
			}))
		case reflect.Array:
			element, ok := nonZero(typ.Elem())
			if !ok || typ.Len() == 0 {
				return v, false
			}
			v.Index(0).Set(element)
		default:
			return v, false
		}
		return v, true
	}
	config := reflect.TypeOf(tls.Config{})
	compared := 0
	for i := 0; i < config.NumField(); i++ {
		field := config.Field(i)
		if !field.IsExported() {
			continue
		}
		compared++
		value, ok := nonZero(field.Type)
		if !ok {
			// An interface or a struct. tlsSettings compares it by its value,
			// so a new field of a later Go release does not fail the test.
			if _, tested := interfaceFields[field.Name]; !tested {
				t.Logf("tls.Config.%s has no case of its own", field.Name)
			}
			continue
		}
		require.Equal(t, []string{field.Name}, changed(func(c *tls.Config) {
			reflect.ValueOf(c).Elem().Field(i).Set(value)
		}), field.Name)
		if field.Type.Kind() != reflect.Map {
			continue
		}
		// A map with an entry: the same map is no change, an entry that is
		// removed in place is.
		key, keyOK := nonZero(field.Type.Key())
		element, elementOK := nonZero(field.Type.Elem())
		if !keyOK || !elementOK || holdsFunc(field.Type.Elem()) {
			// tlsSettings always gives a map with a function in it as changed.
			t.Logf("tls.Config.%s has no case for a change in place", field.Name)
			continue
		}
		c := newConfig()
		entries := reflect.MakeMap(field.Type)
		entries.SetMapIndex(key, element)
		reflect.ValueOf(c).Elem().Field(i).Set(entries)
		before := tlsSettings(c)
		require.Empty(t, changedTLSSettings(before, tlsSettings(c)), field.Name)
		entries.SetMapIndex(key, reflect.Value{})
		require.Equal(t, []string{field.Name}, changedTLSSettings(before, tlsSettings(c)), field.Name)
	}
	require.Len(t, tlsSettings(newConfig()), compared)
	// holdsFunc finds a function in a list, a map and a struct, also in a type
	// that contains itself, but not behind a pointer or an interface.
	require.True(t, holdsFunc(reflect.TypeFor[map[string]func()]()))
	require.True(t, holdsFunc(reflect.TypeFor[[]struct{ check func() error }]()))
	require.False(t, holdsFunc(reflect.TypeFor[map[string]*tls.Certificate]()))
	require.False(t, holdsFunc(reflect.TypeFor[[]any]()))
	require.False(t, holdsFunc(reflect.TypeFor[tls.Certificate]()))
	type selfTree struct{ Children []selfTree }
	type selfCheck struct {
		Children []selfCheck
		Check    func() error
	}
	require.False(t, holdsFunc(reflect.TypeFor[map[string][]selfTree]()))
	require.True(t, holdsFunc(reflect.TypeFor[map[string][]selfCheck]()))
}

// refusedAddr returns the address of a TCP port that refuses connections. No
// server can listen on port 0, also not a server of another test process.
func refusedAddr() string {
	return "127.0.0.1:0"
}

// countingRoundTripper sends each request with Transport, and counts the
// requests in trips.
type countingRoundTripper struct {
	*http.Transport
	trips *atomic.Int32
}

func (c countingRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	c.trips.Add(1)
	return c.Transport.RoundTrip(r)
}

// connectLimit returns the time limit of the test for a connect of a client
// with n addresses and the dial timeout dialTimeout: one dial timeout for each
// address, and one more. A client that dials each address with the context of
// the connect, and with the dial timeout as the limit of each dial, still
// reaches the last address.
func connectLimit(n int, dialTimeout time.Duration) time.Duration {
	return time.Duration(n+1) * dialTimeout
}

// openClient opens a client with Open, and returns a function that makes a
// new connection of the client: on the native protocol a ping with the time
// limit of connectLimit, which also sends a ping on the new connection, and over HTTP a ServerVersion, whose
// hello query is a request on the new connection. Each call waits until the
// lifetime of the connections in the pool has expired, so that the client
// dials again.
func openClient(t *testing.T, opt *Options) func() error {
	t.Helper()
	// The pool checks the lifetimes with a ticker of this period, so a very
	// short lifetime keeps a CPU busy.
	const lifetime = 5 * time.Millisecond
	opt.ConnMaxLifetime = lifetime
	conn, err := Open(opt)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	return func() error {
		time.Sleep(2 * lifetime)
		if opt.Protocol == Native {
			ctx, cancel := context.WithTimeout(context.Background(), connectLimit(len(opt.Addr), opt.DialTimeout))
			defer cancel()
			return conn.Ping(ctx)
		}
		_, err := conn.ServerVersion()
		return err
	}
}

// openSQL returns a function that makes a new connection of db, and on the
// native protocol sends a ping on it, with the time limit limit. Each
// connection stays open until the test ends, so each call dials.
func openSQL(t *testing.T, db *sql.DB, protocol Protocol, limit time.Duration) func() error {
	t.Helper()
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return func() error {
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		defer cancel()
		conn, err := db.Conn(ctx)
		if err != nil {
			return err
		}
		t.Cleanup(func() { require.NoError(t, conn.Close()) })
		if protocol == Native {
			return conn.PingContext(ctx)
		}
		return nil
	}
}

// newTLSTestCertificate returns a self-signed server certificate for 127.0.0.1
// and a pool that trusts it.
func newTLSTestCertificate(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, roots
}

// clientHello holds the parts of a ClientHello that the tests compare: the
// groups of the supported_groups extension, the groups of the key_share
// extension, the cipher suites in their order, and the TLS versions of the
// supported_versions extension.
type clientHello struct {
	Groups       []tls.CurveID
	KeyShares    []tls.CurveID
	CipherSuites []uint16
	Versions     []uint16
}

// tlsHandshakes records the TLS connections of a test server: the key exchange
// groups of the first ClientHello of each connection, and the group of each
// connection whose handshake completed (on the HTTPS server, a connection that
// also sent a request). A second ClientHello after a HelloRetryRequest is part
// of the same connection, and is not recorded.
type tlsHandshakes struct {
	mu         sync.Mutex
	offered    []clientHello
	negotiated []tls.CurveID
	// completed holds the client addresses of the connections in negotiated.
	completed map[string]bool
	// errs holds the ClientHellos whose key shares the server could not read.
	errs []error
	// tcp counts the TCP connections that the server accepted.
	tcp int
}

// get returns the connections that the server recorded until now.
func (h *tlsHandshakes) get(t *testing.T) (offered []clientHello, negotiated []tls.CurveID) {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	require.Empty(t, h.errs, "key shares of the ClientHellos")
	return slices.Clone(h.offered), slices.Clone(h.negotiated)
}

// wait waits until the server recorded n ClientHellos, at most for timeout.
func (h *tlsHandshakes) wait(t *testing.T, n int, timeout time.Duration) {
	t.Helper()
	require.Eventually(t, func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return len(h.offered) >= n
	}, timeout, time.Millisecond, "the server records %d ClientHellos", n)
}

// tcpConnections returns the number of TCP connections that the server
// accepted until now. The server accepts a connection before it reads its
// ClientHello.
func (h *tlsHandshakes) tcpConnections() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.tcp
}

// complete records the group of the completed handshake of the connection from
// clientAddr. It records each client address once.
func (h *tlsHandshakes) complete(clientAddr string, group tls.CurveID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.completed[clientAddr] {
		return
	}
	h.completed[clientAddr] = true
	h.negotiated = append(h.negotiated, group)
}

// recordTLSHandshakes returns a copy of cfg that records the first ClientHello
// of each connection, and then calls the GetConfigForClient of cfg, if any. The
// server must read the connections through a helloRecordingListener.
func recordTLSHandshakes(cfg *tls.Config) (*tls.Config, *tlsHandshakes) {
	h := &tlsHandshakes{completed: make(map[string]bool)}
	cfg = cfg.Clone()
	next := cfg.GetConfigForClient
	cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		keyShares, err := keyShareGroups(hello.Conn)
		if errors.Is(err, errNoKeyShare) && !slices.Contains(hello.SupportedVersions, tls.VersionTLS13) {
			// A ClientHello that does not offer TLS 1.3 has no key shares.
			err = nil
		}
		h.mu.Lock()
		h.offered = append(h.offered, clientHello{
			Groups:       slices.Clone(hello.SupportedCurves),
			KeyShares:    keyShares,
			CipherSuites: slices.Clone(hello.CipherSuites),
			Versions:     slices.Clone(hello.SupportedVersions),
		})
		if err != nil {
			h.errs = append(h.errs, err)
		}
		h.mu.Unlock()
		if err != nil {
			return nil, err
		}
		if next == nil {
			return nil, nil
		}
		return next(hello)
	}
	return cfg, h
}

// helloRecordingListener gives each connection that it accepts as a
// helloRecordingConn, and counts it in handshakes.
type helloRecordingListener struct {
	net.Listener
	handshakes *tlsHandshakes
}

func (l helloRecordingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	l.handshakes.mu.Lock()
	l.handshakes.tcp++
	l.handshakes.mu.Unlock()
	return &helloRecordingConn{Conn: conn}, nil
}

// helloRecordingConn keeps the bytes that the TLS server reads before
// keyShareGroups reads them: the ClientHello.
type helloRecordingConn struct {
	net.Conn
	read bytes.Buffer
	// done is true after keyShareGroups read the ClientHello. The TLS server
	// sets it in the goroutine that reads the ClientHello, before it reads
	// more data from the connection.
	done bool
}

func (c *helloRecordingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if !c.done {
		c.read.Write(p[:n])
	}
	return n, err
}

// keyShareGroups returns the groups of the key_share extension of the
// ClientHello that the TLS server read from conn, a helloRecordingConn.
func keyShareGroups(conn net.Conn) ([]tls.CurveID, error) {
	c, ok := conn.(*helloRecordingConn)
	if !ok {
		return nil, fmt.Errorf("the test server reads a %T, not a helloRecordingConn", conn)
	}
	c.done = true
	return parseKeyShareGroups(c.read.Bytes())
}

// parseKeyShareGroups returns the groups of the key_share extension of the
// ClientHello at the start of the bytes that a client sent (RFC 8446, sections
// 4.1.2 and 4.2.8).
func parseKeyShareGroups(data []byte) ([]tls.CurveID, error) {
	const (
		recordTypeHandshake      = 22
		handshakeTypeClientHello = 1
		extensionKeyShare        = 51
	)
	// The ClientHello can be in more than one handshake record.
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
		if shares.bad {
			return nil, errors.New("invalid key_share extension")
		}
		// An empty list asks the server to select a group.
		return groups, nil
	}
	return nil, errNoKeyShare
}

// errNoKeyShare is the error of parseKeyShareGroups for a ClientHello with no
// key_share extension.
var errNoKeyShare = errors.New("no key_share extension")

// helloReader reads the fields of a TLS handshake message. A read past the end
// sets bad and returns nil.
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

// serveNativeTLSHello starts a TLS listener that answers the native protocol
// hello with server version 26.9.1.
func serveNativeTLSHello(t *testing.T, cfg *tls.Config) (string, *tlsHandshakes) {
	t.Helper()
	cfg, handshakes := recordTLSHandshakes(cfg)
	tcp, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	ln := tls.NewListener(helloRecordingListener{tcp, handshakes}, cfg)
	t.Cleanup(func() { require.NoError(t, ln.Close()) })

	// The accept loop stops when the cleanup closes the listener.
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go serveNativeTLSConn(c.(*tls.Conn), handshakes)
		}
	}()
	return ln.Addr().String(), handshakes
}

// serveNativeTLSConn returns when the client closes the connection, or when the
// deadline expires.
func serveNativeTLSConn(conn *tls.Conn, handshakes *tlsHandshakes) {
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		return
	}
	if err := conn.Handshake(); err != nil {
		return
	}
	handshakes.complete(conn.RemoteAddr().String(), conn.ConnectionState().CurveID)

	// An old protocol revision keeps the hello short: the client reads no field
	// after the version patch, and it sends no addendum.
	var hello chproto.Buffer
	hello.PutByte(proto.ServerHello)
	hello.PutString("test")
	hello.PutUVarInt(26)
	hello.PutUVarInt(9)
	hello.PutUVarInt(proto.DBMS_MIN_REVISION_WITH_VERSION_PATCH)
	hello.PutString("UTC")  // server timezone
	hello.PutString("test") // display name
	hello.PutUVarInt(1)     // version patch
	if _, err := conn.Write(hello.Buf); err != nil {
		return
	}
	// Read the client hello, then answer each ping with a pong, until the
	// client closes the connection.
	r := bufio.NewReader(conn)
	if err := readNativeClientHello(r); err != nil {
		return
	}
	for {
		packet, err := binary.ReadUvarint(r)
		if err != nil || packet != proto.ClientPing {
			return
		}
		if _, err := conn.Write([]byte{proto.ServerPong}); err != nil {
			return
		}
	}
}

// readNativeClientHello reads the client hello of the native protocol: the
// packet type, the client name, the client version, the protocol revision,
// the database, the user and the password.
func readNativeClientHello(r *bufio.Reader) error {
	packet, err := binary.ReadUvarint(r)
	if err != nil {
		return err
	}
	if packet != proto.ClientHello {
		return fmt.Errorf("packet %d, not a client hello", packet)
	}
	number := func() error {
		_, err := binary.ReadUvarint(r)
		return err
	}
	text := func() error {
		n, err := binary.ReadUvarint(r)
		if err != nil {
			return err
		}
		_, err = r.Discard(int(n))
		return err
	}
	for _, read := range []func() error{text, number, number, number, text, text, text} {
		if err := read(); err != nil {
			return err
		}
	}
	return nil
}

// serveHTTPTLSHello starts an HTTPS server that answers each request with the
// result of the server hello query.
func serveHTTPTLSHello(t *testing.T, cfg *tls.Config) (string, *tlsHandshakes) {
	t.Helper()
	cfg, handshakes := recordTLSHandshakes(cfg)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The server calls the handler after the TLS handshake of the
		// connection completed.
		handshakes.complete(r.RemoteAddr, r.TLS.CurveID)
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		body, err := encodeNativeHello("UTC")
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(body)
	}))
	srv.TLS = cfg
	srv.Listener = helloRecordingListener{srv.Listener, handshakes}
	// The failure cases cause TLS handshake errors on purpose.
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().String(), handshakes
}
