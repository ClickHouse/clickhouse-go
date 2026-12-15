package tests

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"errors"
	"fmt"
	"go/version"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/url"
	"os"
	"reflect"
	"regexp"
	"runtime"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
)

// envExpectTLS13 turns TestTLSKeyExchange on. The "TLS key exchange" step of
// the "Tests cloud" workflow sets CH_EXPECT_TLS13=1.
const envExpectTLS13 = "CH_EXPECT_TLS13"

// hybridKeyExchanges are the hybrid post-quantum key exchanges of crypto/tls.
var hybridKeyExchanges = []tls.CurveID{tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024}

// goHybridSupport is the support for a hybrid post-quantum key exchange that
// each Go release must have, as rows of the first release that has it:
// crypto/tls offers X25519MLKEM768 by default since Go 1.24 (Go 1.23 offers
// only the draft group X25519Kyber768Draft00). go.mod requires a newer Go, so
// each runtime that builds this test must have support.
//
// GODEBUG settings (also the defaults of go.mod) and FIPS 140-3 mode are not
// in the table. checkHybridSupport compares the table with a handshake of the
// runtime, so a setting that turns the hybrid groups off fails the test, and
// so does a Go release that the table does not describe.
var goHybridSupport = []struct {
	since   string
	support string
}{
	{"go1", "no:go_before_1.24"},
	{"go1.24", "yes"},
}

// startGODEBUG is the GODEBUG variable of the process at its start. It is read
// when the package starts, before TestMain makes the setup connections of
// Runtime through the client, with execGODEBUG.
var startGODEBUG, startGODEBUGSet = execGODEBUG()

// execGODEBUG returns the GODEBUG variable that the process got at its exec.
// On Linux, it reads /proc/self/environ, which a change of the variable does
// not change: so a change that the client makes in the init function of one of
// its packages, which runs before this package starts, is a change too. Where
// /proc/self/environ cannot be read, it returns the variable as it is now.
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

// lateConnectionWindow is the time that the test waits after the ping before
// it counts the connections, so that it also sees a connection that the client
// starts in the first 500 ms after the ping.
const lateConnectionWindow = 500 * time.Millisecond

// connectTimeLimit is the time limit of each connect and ping of
// TestTLSKeyExchange, as a context deadline. A timeout of the client can be an
// idle timeout, which a server that sends its answer slowly does not reach,
// but the deadline is absolute. The native dial and hello take no context:
// each ends at the DialTimeout of the client.
const connectTimeLimit = time.Minute

// unknownGoRelease is the support of a Go release that goHybridSupport does
// not describe, for example a development build. The test fails with it.
const unknownGoRelease = "no:unknown_go_release"

// expectedHybridSupport returns the support of goHybridSupport for a Go
// release such as go1.26.12: "yes", "no:<reason>", or unknownGoRelease.
func expectedHybridSupport(goVersion string) string {
	support := unknownGoRelease
	if !version.IsValid(goVersion) {
		return support
	}
	for _, row := range goHybridSupport {
		if version.Compare(goVersion, row.since) >= 0 {
			support = row.support
		}
	}
	return support
}

// cloudHostName matches a ClickHouse Cloud host name, for example in the
// names of a certificate.
var cloudHostName = regexp.MustCompile(`(?i)[a-z0-9*.-]+\.(clickhouse\.cloud|clickhouse-staging\.com)`)

// ipAddress matches an IP address with a port, as in the error of a
// connection: an IPv4 address, or an IPv6 address in brackets. A version such
// as 26.11.7.10 has no port, so it does not match.
var ipAddress = regexp.MustCompile(`\b\d{1,3}(?:\.\d{1,3}){3}:\d+|\[[0-9A-Fa-f:.]+(?:%[^\]\s]+)?\]:\d+`)

// ipv6Text matches a word with two colons or more, which can be an IPv6
// address with no port, with a zone or not. redactIPv6 removes only an IPv6
// address, so a time such as 09:44:00 stays.
var ipv6Text = regexp.MustCompile(`[0-9A-Fa-f]*:[0-9A-Fa-f.]*:[0-9A-Fa-f:.]*(?:%[0-9A-Za-z_.-]+)?`)

// quotedText matches a text in double quotes, with Go escapes. An error quotes
// a value that it got from the server or the request, such as a URL, or the
// Location header of a redirect, which can have no scheme.
var quotedText = regexp.MustCompile(`"(?:\\.|[^"\\])*"`)

// urlText matches a URL, as in the error of an HTTP request. The URL of a
// redirect can name another host and a user. The error writes the URL in
// double quotes with Go escapes, so the URL ends at a space or at a double
// quote with no backslash before it.
var urlText = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.-]*://(?:\\.|[^\s"\\])*`)

// dottedName matches a word with a dot, such as a host name, a certificate
// name or an IPv4 address with no port.
var dottedName = regexp.MustCompile(`[A-Za-z0-9_-]+(?:\.[A-Za-z0-9_-]+)+`)

// TestTLSKeyExchange connects to the server over native TLS and over HTTPS,
// with the default key exchange settings of crypto/tls: through Open and
// through OpenDB with the TLS configuration of the other tests, and through
// Open with the TLS configuration that ParseDSN makes for secure=true. The
// "Tests cloud" workflow runs it with ClickHouse Cloud. It runs only when
// CH_EXPECT_TLS13 is set, because a self-hosted server can allow only TLS 1.2
// or only classical groups.
//
// Each connect and ping must make exactly one TLS connection, with TLS 1.3
// and a hybrid post-quantum key exchange, such as X25519MLKEM768. Over HTTPS,
// the requests of the ping must also make exactly one TCP connection. A server
// that selects a classical group fails the test, so it fails until the Cloud
// rollout of the hybrid group reaches the service. While the rollout reaches
// only a part of the connections, the test can fail on one run and pass on
// the next one. On a Go release that has no hybrid support by
// goHybridSupport, the key exchange must be classical.
//
// The client must also verify the certificate of the server, and call the
// VerifyPeerCertificate and the VerifyConnection of the TLS configuration once
// for the connection. The TLS configuration of each entry point must have the
// settings of a new tls.Config. After the handshake, each exported field of
// the TLS configuration and of the client options of the test (also their
// connection factory, such as DialContext and TransportFunc) must be the same
// as before the connect, because a pool of the client gives them to each later
// connection. The GODEBUG variable must be the same as at the process start,
// and the result of the hybrid probe the same as at the test start. After
// Close of each client of the test, the TLS configuration and the options must
// still be the same as before its connect, because the caller can use them
// again. The Close must not change the GODEBUG variable.
//
// Before that connect and ping, each entry point connects with a TLS
// configuration whose VerifyPeerCertificate returns an error, then with one
// whose VerifyConnection returns an error. Each of these two connects must
// fail with the error of the callback, call the callback once, and leave the
// configuration and the options as they were. Over HTTPS, each of them must
// also make one TCP connection and start one TLS handshake.
//
// The test logs one PQ-TLS line for each TLS connection, with the same keys
// as the tests of the other ClickHouse clients, and the key client for the
// entry point. No message of the test names the host, the user or the
// password, the error of a connection does not show its IP address, and a
// server error shows only its code.
func TestTLSKeyExchange(t *testing.T) {
	if !envFlag(t, envExpectTLS13) {
		t.Skipf("set %s=1 to check the TLS handshake with the server", envExpectTLS13)
	}
	useSSL, err := strconv.ParseBool(GetEnv("CLICKHOUSE_USE_SSL", "false"))
	require.NoError(t, err)
	if !useSSL {
		t.Fatalf("%s needs CLICKHOUSE_USE_SSL=true", envExpectTLS13)
	}
	env := suiteEnvironment(t)
	describe := func(e error) string {
		return describeConnectionError(e, env.Host, env.Username, env.Password)
	}
	goVersion := runtime.Version()
	hybridSupport := expectedHybridSupport(goVersion)
	// A runtime that does not do what the table says fails the test, but the
	// connections below still run, so that their PQ-TLS lines show what they
	// negotiate.
	probeGroup, probeErr := hybridHandshakeProbe(t)
	if err := checkHybridSupport(goVersion, hybridSupport, probeGroup, probeErr); err != nil {
		t.Error(err)
	}

	optionsFromEnv := func(t *testing.T, useHTTP bool) *clickhouse.Options {
		opts := ClientOptionsFromEnv(env, nil, useHTTP)
		return &opts
	}
	open := func(ctx context.Context, t *testing.T, opts *clickhouse.Options) error {
		conn, err := clickhouse.Open(opts)
		if err != nil {
			return fmt.Errorf("open: %w", err)
		}
		t.Cleanup(func() {
			if closeErr := conn.Close(); closeErr != nil {
				t.Errorf("close: %s", describe(closeErr))
			}
		})
		return conn.Ping(ctx)
	}
	entryPoints := []struct {
		name    string
		options func(t *testing.T, useHTTP bool) *clickhouse.Options
		ping    func(ctx context.Context, t *testing.T, opts *clickhouse.Options) error
	}{
		{"Open", optionsFromEnv, open},
		{"OpenDB", optionsFromEnv, func(ctx context.Context, t *testing.T, opts *clickhouse.Options) error {
			db := clickhouse.OpenDB(opts)
			t.Cleanup(func() {
				if closeErr := db.Close(); closeErr != nil {
					t.Errorf("close: %s", describe(closeErr))
				}
			})
			return db.PingContext(ctx)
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
				// A verify callback of the TLS configuration that returns an
				// error must fail the connect with that error. A client that
				// gives the handshake a copy of the configuration without the
				// callback, or that drops the error of the callback, connects.
				// After the late-connection window of the connect below, each
				// callback must have been called once, and the configuration must
				// be the same: a client that tries again after a handshake that
				// the callback fails, for example with classical groups, or that
				// changes the configuration or the options after it, fails. A
				// client that tries again only after an alert of the server is not
				// seen here, except over HTTPS: there, a trace of the context of
				// each of these connects must count one TCP connection and one TLS
				// handshake, as for the connect below.
				type rejectedConnect struct {
					callback    string
					tls         *tls.Config
					settings    map[string]any
					opts        *clickhouse.Options
					options     map[string]any
					calls       atomic.Int64
					connections connectionTrace
				}
				var rejected []*rejectedConnect
				// checkAfterClose registers a check that runs after the Cleanup
				// of ping has closed the client of a connect: that Cleanup is
				// registered later, so it runs first. The TLS configuration and
				// the options must still be the same as before the connect, and
				// the Close must not change the GODEBUG variable.
				// The caller registers the returned function as a Cleanup after
				// ping, so that it reads GODEBUG just before that Close: the
				// Cleanups of the three connects of a subtest run in the reverse
				// order of their connects, after all of them.
				checkAfterClose := func(connect string, c *tls.Config, settings map[string]any, o *clickhouse.Options, options map[string]any) (beforeClose func()) {
					godebug, godebugSet := os.LookupEnv("GODEBUG")
					t.Cleanup(func() {
						if changed := changedSettings(settings, tlsSettings(c)); len(changed) > 0 {
							t.Errorf("after Close of the client of the %s, the TLS configuration of the test differs from before the connect: %s", connect, strings.Join(changed, ", "))
						}
						if changed := changedSettings(options, optionSettings(o)); len(changed) > 0 {
							t.Errorf("after Close of the client of the %s, the options of the test differ from before the connect: %s", connect, strings.Join(changed, ", "))
						}
						if value, set := os.LookupEnv("GODEBUG"); value != godebug || set != godebugSet {
							t.Errorf("Close of the client of the %s changed the GODEBUG variable of the process", connect)
							// Set it back to the value of the process start, so
							// that the next subtests do not fail for this change.
							var err error
							if startGODEBUGSet {
								err = os.Setenv("GODEBUG", startGODEBUG)
							} else {
								err = os.Unsetenv("GODEBUG")
							}
							if err != nil {
								t.Errorf("set GODEBUG back: %v", err)
							}
						}
					})
					return func() { godebug, godebugSet = os.LookupEnv("GODEBUG") }
				}
				for _, callback := range []string{"VerifyPeerCertificate", "VerifyConnection"} {
					opts := entryPoint.options(t, useHTTP)
					require.NotNil(t, opts.TLS)
					reject := &rejectedConnect{callback: callback, tls: opts.TLS, opts: opts}
					rejected = append(rejected, reject)
					errRejected := fmt.Errorf("the %s of the test rejects the connection", callback)
					if callback == "VerifyPeerCertificate" {
						opts.TLS.VerifyPeerCertificate = func([][]byte, [][]*x509.Certificate) error {
							reject.calls.Add(1)
							return errRejected
						}
					} else {
						opts.TLS.VerifyConnection = func(tls.ConnectionState) error {
							reject.calls.Add(1)
							return errRejected
						}
					}
					reject.settings = tlsSettings(opts.TLS)
					reject.options = optionSettings(opts)
					beforeClose := checkAfterClose("connect that the "+callback+" rejects", opts.TLS, reject.settings, opts, reject.options)
					ctx, cancel := context.WithTimeout(context.Background(), connectTimeLimit)
					if useHTTP {
						ctx = httptrace.WithClientTrace(ctx, reject.connections.clientTrace())
					}
					err := entryPoint.ping(ctx, t, opts)
					end := time.Now()
					t.Cleanup(beforeClose)
					deadline, _ := ctx.Deadline()
					cancel()
					switch {
					case err == nil:
						t.Errorf("the client connected, although the %s of the TLS configuration returned an error", callback)
					case !errors.Is(err, errRejected):
						t.Errorf("with a %s that returns an error, the connect failed with another error: %s", callback, describePingError(err, deadline, end, describe))
					}
				}

				opts := entryPoint.options(t, useHTTP)
				require.NotNil(t, opts.TLS)
				// The recorder reads the state of each handshake. It does not
				// change the key exchange settings of the connection.
				var recorder handshakeRecorder
				beforeRecorder := tlsSettings(opts.TLS)
				// The subtests check the default TLS settings of the client, so
				// the TLS configuration of the entry point must have no settings
				// of its own, as a new tls.Config: a group list or a TLS version of
				// the test harness, or of ParseDSN, that the service accepts would
				// pass the subtests. A change of the TLS configuration of ParseDSN
				// on purpose must change this check too.
				if changed := changedSettings(tlsSettings(&tls.Config{}), beforeRecorder); len(changed) > 0 {
					t.Fatalf("the TLS configuration of the %s entry point has the settings %s, want those of a new tls.Config", entryPoint.name, strings.Join(changed, ", "))
				}
				recorder.install(opts.TLS)
				if changed := changedSettings(beforeRecorder, tlsSettings(opts.TLS)); !slices.Equal(changed, []string{"VerifyConnection", "VerifyPeerCertificate"}) {
					t.Fatalf("the recorder changed the TLS settings %s, want only VerifyConnection and VerifyPeerCertificate", strings.Join(changed, ", "))
				}
				settings := tlsSettings(opts.TLS)
				options := optionSettings(opts)
				beforeClose := checkAfterClose("connect and ping", opts.TLS, settings, opts, options)
				// The ping has a deadline, because the transport of OpenDB over
				// HTTPS has no timeout for the TLS handshake. Each try of the
				// client to connect again over HTTPS, and each native ping, has the
				// same deadline (a native dial takes no context). Such a try fails
				// the test when it completes a TLS handshake, and over HTTPS also
				// when it connects but does not complete the TLS handshake.
				ctx, cancel := context.WithTimeout(context.Background(), connectTimeLimit)
				defer cancel()
				deadline, _ := ctx.Deadline()
				// VerifyConnection does not see a try that ends before the
				// certificate, such as a plain TCP connection, or a TLS handshake
				// that the server stops after the ClientHello. Over HTTPS, a trace
				// of the ping context also counts the TCP connections and the TLS
				// handshakes that the transport of the client makes for the
				// requests of the ping. The trace does not change the transport.
				// The TLS dial of the native protocol gets no context, so it has no
				// trace.
				var connections connectionTrace
				if useHTTP {
					ctx = httptrace.WithClientTrace(ctx, connections.clientTrace())
				}

				pingErr := entryPoint.ping(ctx, t, opts)
				// The end of the ping, before the wait for late connections.
				pingEnd := time.Now()
				t.Cleanup(beforeClose)
				time.Sleep(lateConnectionWindow)
				for _, reject := range rejected {
					if n := reject.calls.Load(); n != 1 {
						t.Errorf("the client called the %s of the TLS configuration %d times for one connect that it rejects, want 1", reject.callback, n)
					}
					if changed := changedSettings(reject.settings, tlsSettings(reject.tls)); len(changed) > 0 {
						t.Errorf("after the connect that the %s rejects, the client changed the TLS configuration of the test: %s", reject.callback, strings.Join(changed, ", "))
					}
					if changed := changedSettings(reject.options, optionSettings(reject.opts)); len(changed) > 0 {
						t.Errorf("after the connect that the %s rejects, the client changed the options of the test: %s", reject.callback, strings.Join(changed, ", "))
					}
					if tcp, started := reject.connections.tcp.Load(), reject.connections.tls.Load(); useHTTP && (tcp != 1 || started != 1) {
						t.Errorf("for the connect that the %s rejects, the HTTP transport of the client made %d TCP connections and started %d TLS handshakes, want 1 and 1", reject.callback, tcp, started)
					}
				}

				// Log the handshakes also when the ping fails after them.
				handshakes := recorder.handshakes()
				for _, state := range handshakes {
					t.Logf("PQ-TLS protocol=%s tls=%s group=%s hybrid_support=%s stack=Go %s crypto/tls cloud=%s strict=1 client=%s",
						logProtocol,
						tlsVersionName(state.Version),
						keyExchangeGroupName(state.CurveID),
						hybridSupport,
						strings.TrimPrefix(goVersion, "go"),
						cloudProviderRegion(env.Host),
						entryPoint.name,
					)
				}
				if pingErr != nil {
					t.Fatalf("ping: %s", describePingError(pingErr, deadline, pingEnd, describe))
				}
				// A second TLS connection could be a try with other groups.
				if n := len(handshakes); n != 1 {
					t.Fatalf("the client made %d TLS connections for one connect and ping, want 1", n)
				}
				if tcp, started := connections.tcp.Load(), connections.tls.Load(); useHTTP && (tcp != 1 || started != 1) {
					t.Fatalf("the HTTP transport of the client made %d TCP connections and started %d TLS handshakes for one connect and ping, want 1 and 1", tcp, started)
				}
				// These checks come before the check of the group, so that a
				// server that selects a classical group does not hide them.
				if n := recorder.peerVerifications.Load(); n != 1 {
					t.Errorf("the client called the VerifyPeerCertificate of the TLS configuration %d times for one TLS connection, want 1", n)
				}
				if recorder.emptyPeerArguments.Load() > 0 {
					t.Error("the client called the VerifyPeerCertificate of the TLS configuration with no certificates or no verified chains")
				}
				if len(handshakes[0].VerifiedChains) == 0 {
					t.Error("the client did not verify the certificate of the server")
				}
				if changed := changedSettings(settings, tlsSettings(opts.TLS)); len(changed) > 0 {
					t.Errorf("the client changed the TLS configuration of the test: %s", strings.Join(changed, ", "))
				}
				if changed := changedSettings(options, optionSettings(opts)); len(changed) > 0 {
					t.Errorf("the client changed the options of the test: %s", strings.Join(changed, ", "))
				}
				if value, set := os.LookupEnv("GODEBUG"); value != startGODEBUG || set != startGODEBUGSet {
					t.Error("the client changed the GODEBUG variable of the process")
				}
				if group, err := hybridHandshakeProbe(t); group != probeGroup || (err == nil) != (probeErr == nil) {
					t.Errorf("after the handshake, the hybrid probe negotiates %s (error: %t), at the test start %s (error: %t)",
						keyExchangeGroupName(group), err != nil, keyExchangeGroupName(probeGroup), probeErr != nil)
				}
				if err := checkKeyExchange(handshakes[0], hybridSupport); err != nil {
					t.Fatal(err)
				}
			})
		}
	})
}

// connectionTrace counts the TCP connections and the TLS handshakes that an
// HTTP transport makes for the requests of a context with its clientTrace.
type connectionTrace struct {
	tcp atomic.Int64 // TCP connections that the dial completed
	tls atomic.Int64 // TLS handshakes that the transport started
}

// clientTrace returns the trace for httptrace.WithClientTrace. A dial can try
// more than one address, and each try ends with a ConnectDone, so only a
// ConnectDone with no error counts as a TCP connection. When IPv4 and IPv6
// both connect in the same dial, both count.
func (c *connectionTrace) clientTrace() *httptrace.ClientTrace {
	return &httptrace.ClientTrace{
		ConnectDone: func(_, _ string, err error) {
			if err == nil {
				c.tcp.Add(1)
			}
		},
		TLSHandshakeStart: func() {
			c.tls.Add(1)
		},
	}
}

// handshakeRecorder records the TLS handshakes of a TLS configuration: the
// state of each handshake, from VerifyConnection, and the number of calls of
// VerifyPeerCertificate, also the calls with no certificates or no verified
// chains. A full handshake calls each of the two once. In TLS
// 1.3, the key exchange comes before the certificate, so the state has the
// group. In TLS 1.2, it comes after, so the state has no group, and the test
// logs it as unknown.
type handshakeRecorder struct {
	mu                 sync.Mutex
	states             []tls.ConnectionState
	peerVerifications  atomic.Int64
	emptyPeerArguments atomic.Int64
}

// install puts the two callbacks of the recorder into a TLS configuration.
// Each of them then returns the result of the callback that the configuration
// had, if any.
func (r *handshakeRecorder) install(c *tls.Config) {
	verify := c.VerifyConnection
	c.VerifyConnection = func(state tls.ConnectionState) error {
		r.mu.Lock()
		r.states = append(r.states, state)
		r.mu.Unlock()
		if verify != nil {
			return verify(state)
		}
		return nil
	}
	verifyPeer := c.VerifyPeerCertificate
	c.VerifyPeerCertificate = func(rawCerts [][]byte, chains [][]*x509.Certificate) error {
		r.peerVerifications.Add(1)
		if len(rawCerts) == 0 || len(chains) == 0 {
			r.emptyPeerArguments.Add(1)
		}
		if verifyPeer != nil {
			return verifyPeer(rawCerts, chains)
		}
		return nil
	}
}

// handshakes returns the states of the handshakes that the recorder saw.
func (r *handshakeRecorder) handshakes() []tls.ConnectionState {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.states)
}

// tlsSettings returns each exported field of a TLS configuration, by name, also
// the fields of a later Go release. A list, a map, an array and a struct are
// copies, element by element and also the lists and maps in them, so a change
// in place, such as a new order of a list or a new entry of a map, is a change.
// A certificate pool is a copy made with CertPool.Clone, so a certificate that
// is added to the pool is a change. Another pointer field, also of a struct
// that a pointer field points to, is given by its address and by the value that
// it points to (for a struct, its exported fields, in the same way), so a
// change in place through the pointer is a change too. A pointer in an element
// of a list, of a map or of a struct value is compared with reflect.DeepEqual:
// the same pointer is always the same there, but the TLS configurations and
// the options of TestTLSKeyExchange have no such pointer. A function is given
// by the address of its code: a field that is set or cleared, or that gets
// another pointer or function, is a change. Another closure of the
// same function literal is not. An interface is given by its dynamic value: a
// value that holds a function, such as a struct with a function field, always
// counts as changed, and so does a function in an element of a list or a map,
// but the TLS configurations of TestTLSKeyExchange set no interface field and
// no such list or map. Other values are given as they are.
func tlsSettings(c *tls.Config) map[string]any {
	return exportedSettings(reflect.ValueOf(c).Elem())
}

// optionSettings returns each exported field of client options, by name, as
// tlsSettings does for a TLS configuration. The fields include the connection
// factory of the options: DialContext and DialStrategy for the native
// protocol, TransportFunc and HTTPProxyURL for HTTP. A client that sets or
// replaces one of them in the options of the caller changes each later
// connection that the caller makes with the options. A change in place behind a
// pointer of the options, such as the compression method in Compression, is a
// change too.
func optionSettings(o *clickhouse.Options) map[string]any {
	return exportedSettings(reflect.ValueOf(o).Elem())
}

// exportedSettings returns each exported field of a struct, by name, with
// settingValue.
func exportedSettings(v reflect.Value) map[string]any {
	return exportedSettingsOf(v, map[uintptr]bool{})
}

// exportedSettingsOf is exportedSettings. seen holds the pointers that the
// fields of v are behind, so that a pointer back to one of them ends the
// copy.
func exportedSettingsOf(v reflect.Value, seen map[uintptr]bool) map[string]any {
	settings := map[string]any{}
	for i := 0; i < v.NumField(); i++ {
		if field := v.Type().Field(i); field.IsExported() {
			settings[field.Name] = settingValue(v.Field(i), seen)
		}
	}
	return settings
}

// certPoolSetting is the copy of a certificate pool in tlsSettings. A nil pool
// is the system pool of the client.
type certPoolSetting struct {
	pool *x509.CertPool
}

// certPoolType is the type of a certificate pool field.
var certPoolType = reflect.TypeFor[*x509.CertPool]()

// pointerSetting is the value of a pointer in tlsSettings and optionSettings:
// its address, and the value that it points to.
type pointerSetting struct {
	address uintptr
	value   any
}

// settingValue returns the value of a field for tlsSettings and optionSettings.
func settingValue(v reflect.Value, seen map[uintptr]bool) any {
	switch v.Kind() {
	case reflect.Pointer:
		if v.Type() == certPoolType {
			if v.IsNil() {
				return certPoolSetting{}
			}
			return certPoolSetting{pool: v.Interface().(*x509.CertPool).Clone()}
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
			return pointerSetting{address: address, value: exportedSettingsOf(v.Elem(), seen)}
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

// changedSettings returns the sorted names of the settings of tlsSettings or
// optionSettings that differ. It returns no values, because a value such as
// ServerName or Addr can name a host.
func changedSettings(before, after map[string]any) []string {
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
// certificate pools are the same when they have the same certificates.
func equalSetting(a, b any) bool {
	switch a := a.(type) {
	case certPoolSetting:
		b, ok := b.(certPoolSetting)
		return ok && a.pool.Equal(b.pool)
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

// checkKeyExchange checks the TLS handshake of a connection: TLS 1.3, and a
// hybrid key exchange when hybridSupport is "yes", or a classical one when it
// is "no:<reason>".
func checkKeyExchange(state tls.ConnectionState, hybridSupport string) error {
	if state.Version != tls.VersionTLS13 {
		return fmt.Errorf("TLS version is %s, want TLSv1.3", tlsVersionName(state.Version))
	}
	if state.CurveID == 0 {
		return errors.New("the TLS 1.3 handshake has no key exchange group")
	}
	hybrid := slices.Contains(hybridKeyExchanges, state.CurveID)
	switch {
	case hybridSupport == unknownGoRelease:
		return fmt.Errorf("key exchange group is %s, but goHybridSupport does not describe the Go release: update the table",
			keyExchangeGroupName(state.CurveID))
	case hybridSupport == "yes" && !hybrid:
		return fmt.Errorf("key exchange group is %s, want a hybrid post-quantum group such as X25519MLKEM768: the server selected a classical group (the Cloud rollout of the hybrid group has not reached this service, or not this connection), or the client did not offer a hybrid group",
			keyExchangeGroupName(state.CurveID))
	case hybridSupport != "yes" && hybrid:
		return fmt.Errorf("key exchange group is %s, but by goHybridSupport the runtime has no hybrid support (%s): update the table",
			keyExchangeGroupName(state.CurveID), hybridSupport)
	}
	return nil
}

// checkHybridSupport compares the support that goHybridSupport gives for a Go
// release with the result of hybridHandshakeProbe.
func checkHybridSupport(goVersion, hybridSupport string, probeGroup tls.CurveID, probeErr error) error {
	switch {
	case hybridSupport == unknownGoRelease:
		return fmt.Errorf("goHybridSupport does not describe the Go release %q: update the table", goVersion)
	case hybridSupport == "yes" && probeErr != nil:
		return fmt.Errorf("by goHybridSupport, %s has hybrid support, but a plain crypto/tls client with the default settings fails a TLS 1.3 handshake with a local server that accepts only the hybrid groups (%s): a GODEBUG setting (%q) or FIPS 140-3 mode turns them off, or the table is wrong",
			goVersion, redactConnectionError(probeErr.Error(), "", "", ""), godebugSettings())
	case hybridSupport != "yes" && probeErr == nil:
		return fmt.Errorf("by goHybridSupport, %s has no hybrid support (%s), but a plain crypto/tls client with the default settings negotiates %s with a local server that accepts only the hybrid groups: update the table",
			goVersion, hybridSupport, keyExchangeGroupName(probeGroup))
	case probeErr == nil && !slices.Contains(hybridKeyExchanges, probeGroup):
		return fmt.Errorf("the local server that accepts only the hybrid groups negotiated %s", keyExchangeGroupName(probeGroup))
	}
	return nil
}

// hybridHandshakeProbe makes a TLS 1.3 handshake of a plain crypto/tls client
// with the default settings with a local server that accepts only the hybrid
// groups of crypto/tls. It returns the negotiated group, or the error of the
// client: a runtime with no hybrid support cannot complete the handshake.
// GODEBUG settings change the client and the server of this process.
func hybridHandshakeProbe(t *testing.T) (tls.CurveID, error) {
	t.Helper()
	cert, roots := localCertificate(t)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS13,
		// With no session ticket, the client reads all that the server sends
		// in the handshake, so its close is clean.
		SessionTicketsDisabled: true,
		CurvePreferences:       hybridKeyExchanges,
	})
	if err != nil {
		t.Fatalf("listen: %s", redactConnectionError(err.Error(), "", "", ""))
	}
	// The server reads until the client closes the connection, so that the
	// client closes first. It stops at the latest at its deadline, or when ln
	// is closed before a client connects. When the handshake fails, the error
	// of the server is the other side of the error of the client, which the
	// probe returns.
	serverErr := make(chan error, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		err = conn.SetDeadline(time.Now().Add(10 * time.Second))
		if err == nil {
			_, err = io.Copy(io.Discard, conn)
		}
		serverErr <- errors.Join(err, conn.Close())
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var group tls.CurveID
	conn, dialErr := (&tls.Dialer{Config: &tls.Config{ServerName: "localhost", RootCAs: roots}}).DialContext(ctx, "tcp", ln.Addr().String())
	if dialErr == nil {
		group = conn.(*tls.Conn).ConnectionState().CurveID
		require.NoError(t, conn.Close())
	}
	require.NoError(t, ln.Close())
	if err := <-serverErr; dialErr == nil && err != nil {
		t.Fatalf("local server of the probe: %s", redactConnectionError(err.Error(), "", "", ""))
	}
	return group, dialErr
}

// localCertificate returns a self-signed certificate for localhost, and a
// pool with it. The key is ECDSA P-384, because a GODEBUG setting such as
// tlsauth=no256ecc makes crypto/tls refuse a P-256 certificate, and the probe
// would then fail for another reason than the key exchange.
func localCertificate(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "localhost"},
		DNSNames:              []string{"localhost"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, roots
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

// describePingError returns the text of the error of a connect and ping that
// ended at end, with the text of describe. When end is not before deadline,
// the end of the time limit of the test, the text says first that the connect
// and ping ended at or after the limit: the client can give an end by the
// limit the same error as one of its own timeouts, such as an i/o timeout.
// The text gives the time only, not the cause: a timeout of the client, or
// another error, can also end the connect and ping after the limit.
func describePingError(err error, deadline, end time.Time, describe func(error) string) string {
	if end.Before(deadline) {
		return describe(err)
	}
	return fmt.Sprintf("it ended at or after the time limit of the test (%s): %s", connectTimeLimit, describe(err))
}

// redactConnectionError removes the host, the user, the password, every text
// in double quotes, URLs, the names of ClickHouse Cloud hosts, IP addresses and
// every other word with a dot from the message of an error. It removes the host in any letter case
// and with no trailing dot. It removes the user only as a whole word, because
// the built-in user default is also a part of words such as default_format.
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
	msg = quotedText.ReplaceAllLiteralString(msg, `"<redacted>"`)
	msg = urlText.ReplaceAllString(msg, "<redacted>")
	msg = cloudHostName.ReplaceAllString(msg, "<redacted>")
	msg = ipAddress.ReplaceAllString(msg, "<redacted>")
	msg = ipv6Text.ReplaceAllStringFunc(msg, redactIPv6)
	return dottedName.ReplaceAllString(msg, "<redacted>")
}

// redactIPv6 replaces the IPv6 address at the start of a match of ipv6Text.
// The match can also take the colons and dots after the address, as in
// "lookup 2001:db8::7: no such host", so it tries the match with fewer of
// them, and keeps them after the replacement. A match with no address stays.
func redactIPv6(s string) string {
	for end := len(s); end > 0; end-- {
		address, _, _ := strings.Cut(s[:end], "%")
		if net.ParseIP(address) != nil {
			return "<redacted>" + s[end:]
		}
		if c := s[end-1]; c != ':' && c != '.' {
			break
		}
	}
	return s
}

// godebugSettings returns the GODEBUG settings of the test binary: the
// defaults of the build (from go.mod and //go:debug lines), then the GODEBUG
// environment variable, whose settings win.
func godebugSettings() string {
	var settings []string
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "DefaultGODEBUG" && s.Value != "" {
				settings = append(settings, s.Value)
			}
		}
	}
	if s := os.Getenv("GODEBUG"); s != "" {
		settings = append(settings, s)
	}
	return strings.Join(settings, ",")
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
			{"abc123.europe-west4.p.gcp.clickhouse.cloud", "unknown"},
			{"abc123.eastus2.privatelink.azure.clickhouse.cloud", "unknown"},
			{"abc123.clickhouse.cloud", "unknown"},
			{"abc123..aws.clickhouse.cloud", "unknown"},
			{"abc123.us-east-2.aws.clickhouse.cloud.example.com", "unknown"},
			// Each label of the suffix, and each part before it, must match.
			{"abc123.us-east-2.aws.clickhouse.com", "unknown"},
			{"abc123.us-east-2.aws.example.cloud", "unknown"},
			{".us-east-2.aws.clickhouse.cloud", "unknown"},
			{"abc123.us-east-2..clickhouse.cloud", "unknown"},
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
				// The URL of a redirect with quotes in it: Go writes a double
				// quote in the URL as \".
				msg:  `Post "https://other-host.example.net/a'b?u=admin'pw": Get "https://other-host.example.net/x?q=\"admin:pw2@corp\"&r=1": EOF`,
				user: "default",
				want: `Post "<redacted>": Get "<redacted>": EOF`,
			},
			{
				// A Location header of a redirect that does not parse: Go quotes
				// it in the error, and it can have no scheme.
				msg:  `Post "https://abc123.us-east-2.aws.clickhouse.cloud:8443/": failed to parse Location header "/x%zz?token=tok-secret": parse "/x%zz?token=tok-secret": invalid URL escape "%zz"`,
				user: "default",
				want: `Post "<redacted>": failed to parse Location header "<redacted>": parse "<redacted>": invalid URL escape "<redacted>"`,
			},
			{
				// Names with a dot that are not the host: a certificate name, an
				// IP address with no port, a version.
				msg:  "x509: certificate is valid for proxy.internal.example, not default; lookup: 198.51.100.4; server 26.11.7.10",
				user: "default",
				want: "x509: certificate is valid for <redacted>, not <redacted>; lookup: <redacted>; server <redacted>",
			},
			{
				// IPv6 addresses with no port: with no brackets, with a zone, in
				// brackets, and mapped from IPv4. A time is not an address.
				msg:  "lookup: 2001:db8::7, fe80::1%eth0, [2001:db8::8], ::1, ::ffff:198.51.100.4 at 09:44:00, aa:bb:cc",
				user: "default",
				want: "lookup: <redacted>, <redacted>, [<redacted>], <redacted>, <redacted> at 09:44:00, aa:bb:cc",
			},
			{
				// IPv6 addresses before a colon or a dot, as in the errors of a
				// lookup or a dial.
				msg:  "lookup 2001:db8::7: no such host; connect ::1: refused; lookup 2001:db8::: no such host; lookup ::ffff:198.51.100.4: no such host; failed for 2001:db8::7. 12:34:56: ok",
				user: "default",
				want: "lookup <redacted>: no such host; connect <redacted>: refused; lookup <redacted>: no such host; lookup <redacted>: no such host; failed for <redacted>. 12:34:56: ok",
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
	t.Run("describePingError", func(t *testing.T) {
		describe := func(err error) string {
			return describeConnectionError(err, "abc123.us-east-2.aws.clickhouse.cloud", "default", "pw-secret")
		}
		deadline := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
		for _, tt := range []struct {
			err  error
			end  time.Time
			want string
		}{
			// An error just before the limit keeps its own text, also a timeout
			// of the client.
			{errors.New("read tcp 10.1.2.3:51234->203.0.113.7:9440: read: connection reset by peer"), deadline.Add(-time.Nanosecond),
				"read tcp <redacted>-><redacted>: read: connection reset by peer"},
			{context.DeadlineExceeded, deadline.Add(-time.Nanosecond), "context deadline exceeded"},
			{fmt.Errorf("handshake: failed to read packet from 203.0.113.7:9440 (conn_id=1, auth_db=default): %w", &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}), deadline.Add(-time.Nanosecond),
				"handshake: failed to read packet from <redacted> (conn_id=1, auth_db=<redacted>): read tcp: i/o timeout"},
			// The note depends on the time only, not on the error.
			{io.EOF, deadline, "it ended at or after the time limit of the test (1m0s): EOF"},
			// The native protocol sets the deadline of the context on the socket
			// for the ping.
			{errors.New("ping: failed to read packet from 203.0.113.7:9440 (conn_id=1, age=1m0s): read tcp 10.1.2.3:51234->203.0.113.7:9440: i/o timeout"), deadline,
				"it ended at or after the time limit of the test (1m0s): ping: failed to read packet from <redacted> (conn_id=1, age=1m0s): read tcp <redacted>-><redacted>: i/o timeout"},
			{fmt.Errorf(`Post "https://abc123.us-east-2.aws.clickhouse.cloud:8443": %w`, context.DeadlineExceeded), deadline.Add(2 * time.Second),
				`it ended at or after the time limit of the test (1m0s): Post "<redacted>": context deadline exceeded`},
			{&clickhouse.Exception{Code: 159, Message: "default: Timeout exceeded (pw-secret)"}, deadline.Add(time.Millisecond),
				"it ended at or after the time limit of the test (1m0s): server error code 159"},
			// The text after the note has the redactions of describe.
			{errors.New("handshake of default with ABC123.us-east-2.aws.clickhouse.cloud (password pw-secret): i/o timeout"), deadline,
				"it ended at or after the time limit of the test (1m0s): handshake of <redacted> with <redacted> (password <redacted>): i/o timeout"},
		} {
			require.Equal(t, tt.want, describePingError(tt.err, deadline, tt.end, describe))
		}
	})
	t.Run("expectedHybridSupport", func(t *testing.T) {
		for _, tt := range []struct {
			goVersion, want string
		}{
			{"go1.21.0", "no:go_before_1.24"},
			{"go1.23.12", "no:go_before_1.24"},
			{"go1.24", "yes"},
			{"go1.24.0", "yes"},
			{"go1.26.11", "yes"},
			{"go1.26.12", "yes"},
			{"go1.27.5", "yes"},
			{"go1.28rc1", "yes"},
			{"devel go1.27-0123456789 Mon Dec 14 2026", "no:unknown_go_release"},
			{"", "no:unknown_go_release"},
		} {
			require.Equal(t, tt.want, expectedHybridSupport(tt.goVersion), tt.goVersion)
		}
	})
	t.Run("checkKeyExchange", func(t *testing.T) {
		tls13 := func(id tls.CurveID) tls.ConnectionState {
			return tls.ConnectionState{Version: tls.VersionTLS13, CurveID: id}
		}
		classical := []tls.CurveID{tls.X25519, tls.CurveP256, tls.CurveP384, tls.CurveP521}
		// The support of a Go release that the table does not describe
		// accepts no handshake.
		for _, id := range append(slices.Clone(hybridKeyExchanges), classical...) {
			require.ErrorContains(t, checkKeyExchange(tls13(id), expectedHybridSupport("devel go1.27-0123456789")), "does not describe", id)
		}
		for _, support := range []string{"yes", "no:go_before_1.24"} {
			require.ErrorContains(t, checkKeyExchange(tls.ConnectionState{Version: tls.VersionTLS12, CurveID: tls.X25519}, support), "TLS version is TLSv1.2")
			require.ErrorContains(t, checkKeyExchange(tls13(0), support), "no key exchange group")
			for _, id := range hybridKeyExchanges {
				err := checkKeyExchange(tls13(id), support)
				if support == "yes" {
					require.NoError(t, err, id)
				} else {
					require.ErrorContains(t, err, "update the table", id)
				}
			}
			for _, id := range classical {
				err := checkKeyExchange(tls13(id), support)
				if support == "yes" {
					require.ErrorContains(t, err, "want a hybrid post-quantum group", id)
				} else {
					require.NoError(t, err, id)
				}
			}
		}
	})
	t.Run("checkHybridSupport", func(t *testing.T) {
		probeErr := errors.New("remote error: tls: handshake failure")
		require.NoError(t, checkHybridSupport("go1.26.12", "yes", tls.X25519MLKEM768, nil))
		require.ErrorContains(t, checkHybridSupport("go1.26.12", "yes", 0, probeErr), "GODEBUG setting")
		require.ErrorContains(t, checkHybridSupport("go1.26.12", "yes", tls.X25519, nil), "negotiated X25519")
		require.NoError(t, checkHybridSupport("go1.23.12", "no:go_before_1.24", 0, probeErr))
		require.ErrorContains(t, checkHybridSupport("go1.23.12", "no:go_before_1.24", tls.X25519MLKEM768, nil), "update the table")
		// A Go release that the table does not describe fails with each probe
		// result.
		for _, goVersion := range []string{"devel go1.27-0123456789 Mon Dec 14 2026", ""} {
			support := expectedHybridSupport(goVersion)
			require.ErrorContains(t, checkHybridSupport(goVersion, support, 0, probeErr), "does not describe", goVersion)
			require.ErrorContains(t, checkHybridSupport(goVersion, support, tls.X25519MLKEM768, nil), "does not describe", goVersion)
		}
	})
	t.Run("connectionTrace", func(t *testing.T) {
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			if _, err := io.WriteString(w, "Ok.\n"); err != nil {
				t.Errorf("write: %v", err)
			}
		}))
		defer server.Close()
		// A server that stops each TLS handshake after the ClientHello. It
		// listens before the next listener closes, so the kernel cannot give it
		// the port of that listener.
		stopper, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		var stopped sync.WaitGroup
		stopped.Add(1)
		t.Cleanup(func() {
			if err := stopper.Close(); err != nil {
				t.Errorf("close the listener: %v", err)
			}
			stopped.Wait()
		})
		go func() {
			defer stopped.Done()
			for {
				conn, err := stopper.Accept()
				if err != nil {
					return // the listener is closed
				}
				if _, err := conn.Read(make([]byte, 512)); err != nil {
					t.Errorf("read the ClientHello: %v", err)
				}
				if err := conn.Close(); err != nil {
					t.Errorf("close: %v", err)
				}
			}
		}()
		// An address with no listener: the address of a listener that is closed.
		closed, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		closedAddr := closed.Addr().String()
		require.NoError(t, closed.Close())
		// The same kind of transport as the client: its own DialContext and TLS
		// configuration.
		transport := &http.Transport{
			DialContext:     (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
			TLSClientConfig: server.Client().Transport.(*http.Transport).TLSClientConfig.Clone(),
		}
		defer transport.CloseIdleConnections()
		get := func(ctx context.Context, url string) error {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			require.NoError(t, err)
			resp, err := transport.RoundTrip(req)
			if err != nil {
				return err
			}
			if _, err := io.Copy(io.Discard, resp.Body); err != nil {
				return err
			}
			return resp.Body.Close()
		}
		// A request step, or with no URL, a close of the idle connections.
		type step struct {
			url     string
			wantErr bool
		}
		ok := step{url: server.URL}
		closeIdle := step{}
		for _, tt := range []struct {
			name             string
			steps            []step
			wantTCP, wantTLS int64
		}{
			// The refused case is first, so that the closed port is free for the
			// shortest time before its dial.
			{"refused", []step{{"https://" + closedAddr, true}}, 0, 0},
			{"two requests on one connection", []step{ok, ok}, 1, 1},
			{"two connections", []step{ok, closeIdle, ok}, 2, 2},
			{"a TLS handshake that the server stops, then a request", []step{{"https://" + stopper.Addr().String(), true}, ok}, 2, 2},
			{"plain HTTP to the TLS port, then a request", []step{{"http://" + server.Listener.Addr().String(), false}, ok}, 2, 1},
		} {
			transport.CloseIdleConnections()
			var c connectionTrace
			ctx := httptrace.WithClientTrace(context.Background(), c.clientTrace())
			for _, s := range tt.steps {
				if s.url == "" {
					transport.CloseIdleConnections()
					continue
				}
				err := get(ctx, s.url)
				if s.wantErr {
					require.Error(t, err, tt.name)
				} else {
					require.NoError(t, err, tt.name)
				}
			}
			require.Equal(t, tt.wantTCP, c.tcp.Load(), tt.name)
			require.Equal(t, tt.wantTLS, c.tls.Load(), tt.name)
		}
	})
	t.Run("changedSettings", func(t *testing.T) {
		cert, _ := localCertificate(t)
		otherCert, _ := localCertificate(t)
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
		require.Empty(t, changedSettings(tlsSettings(unchanged), tlsSettings(unchanged)))
		require.Empty(t, changedSettings(tlsSettings(unchanged), tlsSettings(unchanged.Clone())))
		// changed makes a change on the configuration itself, after its
		// settings are read, as a client would make it after a handshake, and
		// returns the names of the changed settings.
		changed := func(change func(*tls.Config)) []string {
			c := newConfig()
			before := tlsSettings(c)
			change(c)
			return changedSettings(before, tlsSettings(c))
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
		// A change in place of a list in an element of a list.
		require.Equal(t, []string{"Certificates"}, changed(func(c *tls.Config) { c.Certificates[0].Certificate[0][0] ^= 0xff }))
		require.Equal(t, []string{"VerifyConnection"}, changed(func(c *tls.Config) {
			c.VerifyConnection = func(tls.ConnectionState) error { return errors.New("another check") }
		}))
		for name, change := range interfaceFields {
			require.Equal(t, []string{name}, changed(change), name)
		}
		// Each exported field of tls.Config, also a field of a later Go
		// release, is compared: a non-zero value of its type is a change. The
		// interface fields have their cases above.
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
				// An interface or a struct. tlsSettings compares it by its
				// value, so a new field of a later Go release does not fail
				// the test.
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
				// tlsSettings always gives a map with a function in it as
				// changed.
				t.Logf("tls.Config.%s has no case for a change in place", field.Name)
				continue
			}
			c := newConfig()
			entries := reflect.MakeMap(field.Type)
			entries.SetMapIndex(key, element)
			reflect.ValueOf(c).Elem().Field(i).Set(entries)
			before := tlsSettings(c)
			require.Empty(t, changedSettings(before, tlsSettings(c)), field.Name)
			entries.SetMapIndex(key, reflect.Value{})
			require.Equal(t, []string{field.Name}, changedSettings(before, tlsSettings(c)), field.Name)
		}
		require.Len(t, tlsSettings(newConfig()), compared)
	})
	t.Run("optionSettings", func(t *testing.T) {
		cert, _ := localCertificate(t)
		otherCert, _ := localCertificate(t)
		newOptions := func() *clickhouse.Options {
			roots := x509.NewCertPool()
			roots.AddCert(cert.Leaf)
			return &clickhouse.Options{
				Protocol:    clickhouse.HTTP,
				Addr:        []string{"localhost:8443"},
				TLS:         &tls.Config{RootCAs: roots, VerifyConnection: func(tls.ConnectionState) error { return nil }},
				Auth:        clickhouse.Auth{Username: "default"},
				Settings:    clickhouse.Settings{"max_execution_time": 60},
				Compression: &clickhouse.Compression{Method: clickhouse.CompressionLZ4},
				HttpHeaders: map[string]string{"X-Test": "1"},
				ClientInfo:  clickhouse.ClientInfo{Comment: []string{"test"}},
				DialTimeout: time.Second,
			}
		}
		unchanged := newOptions()
		require.Empty(t, changedSettings(optionSettings(unchanged), optionSettings(unchanged)))
		proxy := &url.URL{Scheme: "http", Host: "proxy.invalid:3128"}
		// The connection factory, a change in place of a list, a map and a
		// struct, and behind a pointer, and another TLS configuration.
		for name, change := range map[string]func(*clickhouse.Options){
			"DialContext": func(o *clickhouse.Options) {
				o.DialContext = func(ctx context.Context, addr string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
				}
			},
			"DialStrategy": func(o *clickhouse.Options) {
				o.DialStrategy = func(ctx context.Context, _ int, opts *clickhouse.Options, dial clickhouse.Dial) (clickhouse.DialResult, error) {
					return dial(ctx, opts.Addr[0], opts)
				}
			},
			"TransportFunc": func(o *clickhouse.Options) {
				o.TransportFunc = func(rt *http.Transport) (http.RoundTripper, error) { return rt, nil }
			},
			"HTTPProxyURL": func(o *clickhouse.Options) { o.HTTPProxyURL = proxy },
			"TLS":          func(o *clickhouse.Options) { o.TLS = o.TLS.Clone() },
			"Compression":  func(o *clickhouse.Options) { o.Compression.Level = 3 },
			"Addr":         func(o *clickhouse.Options) { o.Addr[0] = "localhost:9440" },
			"Settings":     func(o *clickhouse.Options) { o.Settings["max_execution_time"] = 1 },
			"HttpHeaders":  func(o *clickhouse.Options) { o.HttpHeaders["X-Test"] = "2" },
			"ClientInfo":   func(o *clickhouse.Options) { o.ClientInfo.Comment[0] = "other" },
			"Auth":         func(o *clickhouse.Options) { o.Auth.Username = "other" },
		} {
			o := newOptions()
			before := optionSettings(o)
			change(o)
			require.Equal(t, []string{name}, changedSettings(before, optionSettings(o)), name)
		}
		// A change in place of the TLS configuration of the options, also of
		// its certificate pool.
		for _, change := range []func(*tls.Config){
			func(c *tls.Config) { c.MinVersion = tls.VersionTLS13 },
			func(c *tls.Config) { c.RootCAs.AddCert(otherCert.Leaf) },
			func(c *tls.Config) { c.VerifyConnection = nil },
		} {
			o := newOptions()
			before := optionSettings(o)
			change(o.TLS)
			require.Equal(t, []string{"TLS"}, changedSettings(before, optionSettings(o)))
		}
		// A pointer back to a struct that the copy is in ends the copy.
		type node struct {
			Next  *node
			Value int
		}
		n := &node{Value: 1}
		n.Next = n
		before := exportedSettings(reflect.ValueOf(n).Elem())
		require.Empty(t, changedSettings(before, exportedSettings(reflect.ValueOf(n).Elem())))
		n.Value = 2
		// Next points to n, so its value changes too.
		require.Equal(t, []string{"Next", "Value"}, changedSettings(before, exportedSettings(reflect.ValueOf(n).Elem())))
		exported := 0
		for typ, i := reflect.TypeFor[clickhouse.Options](), 0; i < typ.NumField(); i++ {
			if typ.Field(i).IsExported() {
				exported++
			}
		}
		require.Len(t, optionSettings(newOptions()), exported)
	})
	t.Run("handshakeRecorder", func(t *testing.T) {
		cert, roots := localCertificate(t)
		// otherRoots do not have the certificate of the server.
		_, otherRoots := localCertificate(t)
		errEarlier := errors.New("the earlier callback rejects the server")
		// plain is the list of groups that a plain crypto/tls client offers,
		// read by a server that stops the handshake after the ClientHello. A
		// case whose group it does not have is skipped, and the client with the
		// recorder must offer the same list.
		plain := func() []tls.CurveID {
			errStop := errors.New("the server reads only the ClientHello")
			offer := make(chan []tls.CurveID, 1)
			ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
				Certificates: []tls.Certificate{cert},
				GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
					select {
					case offer <- slices.Clone(hello.SupportedCurves):
					default:
					}
					return nil, errStop
				},
			})
			require.NoError(t, err)
			done := make(chan struct{})
			go func() {
				defer close(done)
				conn, err := ln.Accept()
				if err != nil {
					return // the listener closed before a client connected
				}
				tlsConn := conn.(*tls.Conn)
				if err := tlsConn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
					t.Errorf("deadline: %v", err)
				}
				if err := tlsConn.Handshake(); !errors.Is(err, errStop) {
					t.Errorf("the handshake of the offer server ended with %v, want its stop", err)
				}
				if err := tlsConn.Close(); err != nil {
					t.Errorf("close: %v", err)
				}
			}()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			conn, dialErr := (&tls.Dialer{Config: &tls.Config{ServerName: "localhost", RootCAs: roots}}).DialContext(ctx, "tcp", ln.Addr().String())
			if dialErr == nil {
				require.NoError(t, conn.Close())
				t.Error("the handshake with the offer server did not fail")
			}
			require.NoError(t, ln.Close())
			<-done
			select {
			case groups := <-offer:
				require.NotEmpty(t, groups)
				return groups
			default:
				t.Fatalf("the offer server got no ClientHello, the client got: %v", dialErr)
				return nil
			}
		}()
		// record is a record of the recorder, or what the server saw.
		type record struct {
			version           uint16
			group             tls.CurveID
			helloRetryRequest bool
		}
		recordOf := func(state tls.ConnectionState) record {
			return record{state.Version, state.CurveID, state.HelloRetryRequest}
		}
		// callbackCall is a call of a verify callback: its arguments, with the
		// raw certificates of each chain. For VerifyConnection, state has each
		// exported field of the connection state, also of a later Go release,
		// except TLSUnique, which is different for each connection.
		type callbackCall struct {
			callback string
			rawCerts [][]byte
			chains   [][][]byte
			state    map[string]any
		}
		rawCertificates := func(certs []*x509.Certificate) [][]byte {
			var raw [][]byte
			for _, c := range certs {
				raw = append(raw, c.Raw)
			}
			return raw
		}
		rawChains := func(chains [][]*x509.Certificate) [][][]byte {
			var raw [][][]byte
			for _, chain := range chains {
				raw = append(raw, rawCertificates(chain))
			}
			return raw
		}
		stateFields := func(state tls.ConnectionState) map[string]any {
			fields := map[string]any{}
			v := reflect.ValueOf(state)
			for i := 0; i < v.NumField(); i++ {
				field := v.Type().Field(i)
				if !field.IsExported() || field.Name == "TLSUnique" {
					continue
				}
				switch value := v.Field(i).Interface().(type) {
				case []*x509.Certificate:
					fields[field.Name] = rawCertificates(value)
				case [][]*x509.Certificate:
					fields[field.Name] = rawChains(value)
				default:
					fields[field.Name] = value
				}
			}
			return fields
		}
		// callbacks are the verify callbacks that a configuration has before the
		// recorder: they record their calls, and return reject for the callback
		// that it names.
		type callbacks struct {
			mu    sync.Mutex
			calls []callbackCall
		}
		setCallbacks := func(c *tls.Config, cb *callbacks, reject string) {
			add := func(call callbackCall) error {
				cb.mu.Lock()
				cb.calls = append(cb.calls, call)
				cb.mu.Unlock()
				if call.callback == reject {
					return errEarlier
				}
				return nil
			}
			c.VerifyPeerCertificate = func(rawCerts [][]byte, chains [][]*x509.Certificate) error {
				return add(callbackCall{callback: "VerifyPeerCertificate", rawCerts: rawCerts, chains: rawChains(chains)})
			}
			c.VerifyConnection = func(state tls.ConnectionState) error {
				return add(callbackCall{callback: "VerifyConnection", state: stateFields(state)})
			}
		}
		// result is what one handshake with a local server gives.
		type result struct {
			dialErr, serverErr error
			saw                *record // what the server saw, after a handshake that it completed
			offered            []tls.CurveID
		}
		// handshake makes one TLS connection to a new local server. The server
		// completes the handshake, then reads until the client closes the
		// connection. It stops at its deadline, or when the listener closes
		// before a client connects.
		handshake := func(t *testing.T, server, client *tls.Config) result {
			server = server.Clone()
			// An OCSP staple, a signed certificate timestamp and an ALPN
			// protocol, so that the state of VerifyConnection has them.
			served := cert
			served.OCSPStaple = []byte("test OCSP response")
			served.SignedCertificateTimestamps = [][]byte{[]byte("test SCT")}
			server.Certificates = []tls.Certificate{served}
			server.NextProtos = []string{"http/1.1"}
			server.SessionTicketsDisabled = true
			offered := make(chan []tls.CurveID, 1)
			server.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
				select {
				case offered <- slices.Clone(hello.SupportedCurves):
				default:
				}
				return nil, nil
			}
			ln, err := tls.Listen("tcp", "127.0.0.1:0", server)
			require.NoError(t, err)
			seen := make(chan record, 1)
			done := make(chan error, 1)
			go func() {
				conn, err := ln.Accept()
				if err != nil {
					done <- err
					return
				}
				tlsConn := conn.(*tls.Conn)
				err = tlsConn.SetDeadline(time.Now().Add(10 * time.Second))
				if err == nil {
					err = tlsConn.Handshake()
				}
				if err == nil {
					state := tlsConn.ConnectionState()
					seen <- record{state.Version, state.CurveID, state.HelloRetryRequest}
					_, err = io.Copy(io.Discard, tlsConn)
				}
				done <- errors.Join(err, tlsConn.Close())
			}()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var r result
			conn, dialErr := (&tls.Dialer{Config: client}).DialContext(ctx, "tcp", ln.Addr().String())
			if dialErr == nil {
				require.NoError(t, conn.Close())
			}
			require.NoError(t, ln.Close())
			r.dialErr, r.serverErr = dialErr, <-done
			select {
			case saw := <-seen:
				r.saw = &saw
			default:
			}
			select {
			case r.offered = <-offered:
			default:
				t.Fatalf("the server got no ClientHello: %v", dialErr)
			}
			return r
		}
		// The handshakes that the recorder must read: TLS 1.3 with the group
		// of a key share, TLS 1.3 with a group with no key share (crypto/tls
		// sends no key share for P-521, so the server asks for one with a
		// HelloRetryRequest), and TLS 1.2.
		servers := []struct {
			name   string
			server *tls.Config // the versions and the group that the server allows
			group  tls.CurveID // the group of the server, which the client must offer
			want   record      // the record of the recorder
		}{
			{"TLS 1.3 with the group of a key share", &tls.Config{MinVersion: tls.VersionTLS13, CurvePreferences: []tls.CurveID{tls.X25519MLKEM768}},
				tls.X25519MLKEM768, record{tls.VersionTLS13, tls.X25519MLKEM768, false}},
			{"TLS 1.3 with a group with no key share", &tls.Config{MinVersion: tls.VersionTLS13, CurvePreferences: []tls.CurveID{tls.CurveP521}},
				tls.CurveP521, record{tls.VersionTLS13, tls.CurveP521, true}},
			{"TLS 1.2", &tls.Config{MaxVersion: tls.VersionTLS12, CurvePreferences: []tls.CurveID{tls.CurveP384}},
				tls.CurveP384, record{tls.VersionTLS12, 0, false}},
		}
		// The ways in which the client ends the handshake. wantCalls is the
		// number of calls of the recorder's VerifyPeerCertificate and
		// VerifyConnection.
		modes := []struct {
			name      string
			setup     func(*tls.Config)
			reject    string // the earlier callback that returns errEarlier
			wantCalls [2]int64
			// wantEmptyPeerArguments is the number of calls of
			// VerifyPeerCertificate with no certificates or no verified chains.
			wantEmptyPeerArguments int64
		}{
			{name: "a verified certificate", wantCalls: [2]int64{1, 1}},
			{name: "an earlier VerifyPeerCertificate that returns an error", reject: "VerifyPeerCertificate", wantCalls: [2]int64{1, 0}},
			{name: "an earlier VerifyConnection that returns an error", reject: "VerifyConnection", wantCalls: [2]int64{1, 1}},
			// crypto/tls calls no verify callback when the certificate does not
			// verify.
			{name: "a certificate that does not verify", setup: func(c *tls.Config) { c.RootCAs = otherRoots }},
			// crypto/tls gives VerifyPeerCertificate no verified chains.
			{name: "a client that does not verify the certificate", setup: func(c *tls.Config) { c.InsecureSkipVerify = true },
				wantCalls: [2]int64{1, 1}, wantEmptyPeerArguments: 1},
		}
		for _, s := range servers {
			for _, mode := range modes {
				t.Run(s.name+", "+mode.name, func(t *testing.T) {
					if !slices.Contains(plain, s.group) {
						// A GODEBUG setting or FIPS 140-3 mode can remove it.
						t.Skipf("a plain client does not offer %s", s.group)
					}
					newClient := func(cb *callbacks) *tls.Config {
						c := &tls.Config{ServerName: "localhost", RootCAs: roots, NextProtos: []string{"http/1.1"}}
						if mode.setup != nil {
							mode.setup(c)
						}
						setCallbacks(c, cb, mode.reject)
						return c
					}
					// The same client with no recorder: its callbacks must get
					// the same calls, with the same arguments.
					var plainCalls callbacks
					plainResult := handshake(t, s.server, newClient(&plainCalls))

					var earlier callbacks
					client := newClient(&earlier)
					var recorder handshakeRecorder
					before := tlsSettings(client)
					recorder.install(client)
					require.Equal(t, []string{"VerifyConnection", "VerifyPeerCertificate"}, changedSettings(before, tlsSettings(client)),
						"the recorder must change only its two callbacks")
					installed := tlsSettings(client)
					r := handshake(t, s.server, client)
					require.Empty(t, changedSettings(installed, tlsSettings(client)), "the recorder must not change the configuration in the handshake")
					require.Equal(t, plain, r.offered, "the client with the recorder must offer the groups of a plain client")
					require.Equal(t, plainCalls.calls, earlier.calls, "the earlier callbacks must get the calls and the arguments that they get with no recorder")
					for _, call := range earlier.calls {
						if call.callback == "VerifyConnection" {
							// The comparison above has these fields to compare.
							require.Equal(t, "http/1.1", call.state["NegotiatedProtocol"])
							require.NotEmpty(t, call.state["OCSPResponse"])
							require.NotEmpty(t, call.state["SignedCertificateTimestamps"])
						}
					}
					require.Equal(t, mode.wantCalls, [2]int64{recorder.peerVerifications.Load(), int64(len(recorder.handshakes()))})
					require.Equal(t, mode.wantEmptyPeerArguments, recorder.emptyPeerArguments.Load())

					switch {
					case mode.reject != "":
						// The recorder gives the handshake the error of the
						// earlier callback.
						// crypto/tls gives the error of the callback as it is,
						// so the recorder must too.
						require.Same(t, errEarlier, plainResult.dialErr)
						require.Same(t, errEarlier, r.dialErr)
						require.Error(t, r.serverErr, "the server must see the handshake fail")
						if mode.reject == "VerifyConnection" {
							require.Equal(t, s.want, recordOf(recorder.handshakes()[0]))
						}
						return
					case mode.wantCalls == [2]int64{}:
						var unknownAuthority x509.UnknownAuthorityError
						require.ErrorAs(t, plainResult.dialErr, &unknownAuthority)
						require.ErrorAs(t, r.dialErr, &unknownAuthority)
						require.Error(t, r.serverErr, "the server must see the handshake fail")
						return
					}
					require.NoError(t, plainResult.dialErr)
					require.NoError(t, r.dialErr)
					require.NoError(t, r.serverErr)
					require.NotNil(t, r.saw)
					got := recordOf(recorder.handshakes()[0])
					require.Equal(t, s.want, got)
					// The server agrees, except on the group of TLS 1.2, which the
					// recorder sees before the key exchange.
					saw := *r.saw
					if s.want.version == tls.VersionTLS12 {
						saw.group = 0
					}
					require.Equal(t, saw, got)
				})
			}
		}
	})
	t.Run("holdsFunc", func(t *testing.T) {
		require.True(t, holdsFunc(reflect.TypeFor[map[string]func()]()))
		require.True(t, holdsFunc(reflect.TypeFor[[]struct{ check func() error }]()))
		require.False(t, holdsFunc(reflect.TypeFor[map[string]*tls.Certificate]()))
		require.False(t, holdsFunc(reflect.TypeFor[[]any]()))
		require.False(t, holdsFunc(reflect.TypeFor[tls.Certificate]()))
		// Types that contain themselves through a list.
		type selfTree struct{ Children []selfTree }
		type selfCheck struct {
			Children []selfCheck
			Check    func() error
		}
		require.False(t, holdsFunc(reflect.TypeFor[map[string][]selfTree]()))
		require.True(t, holdsFunc(reflect.TypeFor[map[string][]selfCheck]()))
	})
	t.Run("execGODEBUG", func(t *testing.T) {
		// No code of the client or of the tests changes GODEBUG before the
		// tests start. The test does not log the value.
		value, set := execGODEBUG()
		now, nowSet := os.LookupEnv("GODEBUG")
		if value != now || set != nowSet {
			t.Error("the GODEBUG variable of the process is not the one that the process got at its start")
		}
		if _, err := os.ReadFile("/proc/self/environ"); err != nil {
			t.Log("/proc/self/environ cannot be read: execGODEBUG gives the variable as it is now")
			return
		}
		// A change of the variable does not change what execGODEBUG returns.
		// The change adds a key that Go does not know to the settings that the
		// process has, so it changes no setting.
		changedValue := "polyglotunknownsetting=1"
		if now != "" {
			changedValue = now + "," + changedValue
		}
		t.Setenv("GODEBUG", changedValue)
		if changed, changedSet := execGODEBUG(); changed != value || changedSet != set {
			t.Error("execGODEBUG returns the GODEBUG variable as it is now, not as the process got it at its start")
		}
	})
	t.Run("goHybridSupport", func(t *testing.T) {
		// The table must describe the runtime that runs the tests.
		group, err := hybridHandshakeProbe(t)
		require.NoError(t, checkHybridSupport(runtime.Version(), expectedHybridSupport(runtime.Version()), group, err))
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
