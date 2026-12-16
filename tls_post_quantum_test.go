package clickhouse

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/fips140"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	chproto "github.com/ClickHouse/ch-go/proto"

	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

// TestTLSKeyExchangeGroup checks that the client keeps the TLS key exchange
// groups of crypto/tls. The test server accepts the hybrid post-quantum group
// X25519MLKEM768 and the classical group X25519. Each connect must send one
// ClientHello, with the same groups as a bare crypto/tls client with the same
// CurvePreferences. With no CurvePreferences, the TLS 1.3 handshake must use
// X25519MLKEM768. With the CurvePreferences of the user, it must use the group
// of the user that the server accepts.
func TestTLSKeyExchangeGroup(t *testing.T) {
	cert, roots := newTLSTestCertificate(t)
	server := &tls.Config{
		Certificates:     []tls.Certificate{cert},
		CurvePreferences: []tls.CurveID{tls.X25519MLKEM768, tls.X25519},
	}
	protocols := []struct {
		name     string
		protocol Protocol
		serve    func(*testing.T, *tls.Config) (string, *tlsHandshakes)
	}{
		{"native", Native, serveNativeTLS},
		{"http", HTTP, serveHTTPTLS},
	}
	cases := []struct {
		name string
		// curves is the CurvePreferences of the user. Nil means the crypto/tls
		// defaults.
		curves []tls.CurveID
		want   tls.CurveID
	}{
		{"default groups", nil, tls.X25519MLKEM768},
		{"user X25519 and P-256", []tls.CurveID{tls.X25519, tls.CurveP256}, tls.X25519},
	}

	for _, p := range protocols {
		for _, c := range cases {
			t.Run(p.name+"/"+c.name, func(t *testing.T) {
				offered, group, err := bareTLSHandshake(t, server, roots, c.curves)
				if err != nil || group != c.want {
					// With its default settings, crypto/tls of Go 1.26 (the
					// minimum of go.mod) and later negotiates the group of each
					// case with the test server. Only a TLS policy of the Go
					// runtime can stop that: then the case cannot run, and it
					// skips. In every other case, the test fails.
					policy := tlsPolicy()
					if policy == "" {
						t.Fatalf("crypto/tls of %s does not negotiate %v with the test server, with no TLS policy set, so the test setup or the TLS defaults of Go changed (group %v, error %v)",
							runtime.Version(), c.want, group, err)
					}
					t.Skipf("crypto/tls of %s with %s does not negotiate %v with the test server (group %v, error %v)",
						runtime.Version(), policy, c.want, group, err)
				}

				addr, handshakes := p.serve(t, server)
				conn, err := Open(&Options{
					Addr:        []string{addr},
					Protocol:    p.protocol,
					TLS:         &tls.Config{RootCAs: roots, CurvePreferences: c.curves},
					DialTimeout: 5 * time.Second,
				})
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, conn.Close()) })
				_, err = conn.ServerVersion()
				require.NoError(t, err)

				gotOffered, gotHandshakes := handshakes.get()
				require.Equal(t, [][]tls.CurveID{offered}, gotOffered, "the groups of each ClientHello")
				require.Equal(t, []tlsHandshake{{tls.VersionTLS13, c.want}}, gotHandshakes, "the TLS version and group of each handshake")
			})
		}
	}
}

// tlsPolicy returns the TLS policies of the Go runtime that can stop a
// handshake with the test server: FIPS 140-3 mode, and the GODEBUG settings
// tlsmlkem=0, tlskex and tlsauth (other than "all"). A GODEBUG setting comes
// from the defaults of the build (the go line and the godebug lines of go.mod
// or go.work, a //go:debug directive) or from the environment. As in the Go
// runtime, the environment comes last, and the last value of a key counts. It
// returns "" when no policy is set.
func tlsPolicy() string {
	settings := strings.Split(os.Getenv("GODEBUG"), ",")
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "DefaultGODEBUG" {
				settings = append(strings.Split(s.Value, ","), settings...)
			}
		}
	}
	godebug := map[string]string{}
	for _, setting := range settings {
		key, value, _ := strings.Cut(setting, "=")
		godebug[key] = value
	}

	var policy []string
	if fips140.Enabled() {
		policy = append(policy, "FIPS 140-3 mode")
	}
	if godebug["tlsmlkem"] == "0" {
		policy = append(policy, "GODEBUG tlsmlkem=0")
	}
	for _, key := range []string{"tlskex", "tlsauth"} {
		if value := godebug[key]; value != "" && value != "all" {
			policy = append(policy, "GODEBUG "+key+"="+value)
		}
	}
	return strings.Join(policy, ", ")
}

// bareTLSHandshake connects a crypto/tls client with the given
// CurvePreferences to a test server with the server configuration. It returns
// the groups of the ClientHello and the group of the handshake.
func bareTLSHandshake(t *testing.T, server *tls.Config, roots *x509.CertPool, curves []tls.CurveID) ([]tls.CurveID, tls.CurveID, error) {
	t.Helper()
	addr, handshakes := serveNativeTLS(t, server)
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	conn, err := tls.DialWithDialer(dialer, "tcp", addr, &tls.Config{RootCAs: roots, CurvePreferences: curves})
	if err != nil {
		return nil, 0, err
	}
	group := conn.ConnectionState().CurveID
	require.NoError(t, conn.Close())
	offered, _ := handshakes.get()
	require.Len(t, offered, 1, "ClientHellos of the bare client")
	return offered[0], group, nil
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

// tlsHandshake is the TLS version and the key exchange group of a handshake.
type tlsHandshake struct {
	version uint16
	group   tls.CurveID
}

// tlsHandshakes records the TLS handshakes of a test server: the groups that
// the first ClientHello of each connection offers, and the version and group
// of each handshake.
type tlsHandshakes struct {
	mu         sync.Mutex
	offered    [][]tls.CurveID
	handshakes []tlsHandshake
}

// get returns the handshakes that the server recorded until now.
func (h *tlsHandshakes) get() ([][]tls.CurveID, []tlsHandshake) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.offered), slices.Clone(h.handshakes)
}

// recordTLSHandshakes returns a copy of cfg that records the handshakes of the
// server. The server calls GetConfigForClient when it reads the first
// ClientHello of a connection, and VerifyConnection before it reads the
// Finished message of the client. A test server sends data only after the
// handshake, so a client that received data was recorded.
func recordTLSHandshakes(cfg *tls.Config) (*tls.Config, *tlsHandshakes) {
	h := &tlsHandshakes{}
	cfg = cfg.Clone()
	cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.offered = append(h.offered, slices.Clone(hello.SupportedCurves))
		return nil, nil
	}
	cfg.VerifyConnection = func(state tls.ConnectionState) error {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.handshakes = append(h.handshakes, tlsHandshake{state.Version, state.CurveID})
		return nil
	}
	return cfg, h
}

// serveNativeTLS starts a TLS listener that answers the native protocol hello
// with server version 26.9.1.
func serveNativeTLS(t *testing.T, cfg *tls.Config) (string, *tlsHandshakes) {
	t.Helper()
	cfg, handshakes := recordTLSHandshakes(cfg)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, ln.Close()) })

	// The accept loop stops when the cleanup closes the listener.
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveNativeHello(conn)
		}
	}()
	return ln.Addr().String(), handshakes
}

// serveNativeHello returns when the client closes the connection, or when the
// deadline expires.
func serveNativeHello(conn net.Conn) {
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		return
	}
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
	// Read the client hello, and wait until the client closes the connection.
	_, _ = io.Copy(io.Discard, conn)
}

// serveHTTPTLS starts an HTTPS server that answers each request with the
// result of the server hello query.
func serveHTTPTLS(t *testing.T, cfg *tls.Config) (string, *tlsHandshakes) {
	t.Helper()
	cfg, handshakes := recordTLSHandshakes(cfg)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := encodeNativeHello("UTC")
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(body)
	}))
	srv.TLS = cfg
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().String(), handshakes
}
