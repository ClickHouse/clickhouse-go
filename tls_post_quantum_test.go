package clickhouse

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	chproto "github.com/ClickHouse/ch-go/proto"

	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

// TestTLSKeyExchangeGroup checks the key exchange of the TLS handshake. The
// client must offer the same groups as a crypto/tls client with the same
// CurvePreferences: the crypto/tls defaults when the user sets none, else the
// groups of the user. With the defaults, a server that accepts the hybrid
// post-quantum group X25519MLKEM768 must negotiate it, also when it accepts the
// classical X25519 too. A server that accepts only X25519 must still get a
// completed handshake, with X25519. Each connect makes exactly one TLS
// connection: the client does not try again with other groups when the server
// refuses its first ClientHello.
func TestTLSKeyExchangeGroup(t *testing.T) {
	const dialTimeout = 5 * time.Second
	cert, roots := newTLSTestCertificate(t)

	protocols := []struct {
		name      string
		protocol  Protocol
		dsnScheme string
		serve     func(*testing.T, *tls.Config) (string, *tlsHandshakes)
	}{
		{"native", Native, "clickhouse", serveNativeTLSHello},
		{"http", HTTP, "https", serveHTTPTLSHello},
	}
	// Each entry point dials one connection: the TLS handshake and the server
	// hello. The TLS configuration comes from Options.TLS or from a DSN with
	// secure=true.
	entryPoints := []struct {
		name string
		// userTLS is true when the user gives the tls.Config, and can thus set
		// its CurvePreferences.
		userTLS bool
		connect func(t *testing.T, protocol Protocol, dsnScheme, addr string, curves []tls.CurveID) error
	}{
		{
			name:    "Open/Options.TLS",
			userTLS: true,
			connect: func(t *testing.T, protocol Protocol, _, addr string, curves []tls.CurveID) error {
				return connectOpen(t, &Options{
					Addr:        []string{addr},
					Protocol:    protocol,
					TLS:         &tls.Config{RootCAs: roots, CurvePreferences: curves},
					DialTimeout: dialTimeout,
				})
			},
		},
		{
			name:    "Open/ParseDSN",
			userTLS: true,
			connect: func(t *testing.T, _ Protocol, dsnScheme, addr string, curves []tls.CurveID) error {
				opt, err := ParseDSN(fmt.Sprintf("%s://%s?secure=true", dsnScheme, addr))
				require.NoError(t, err)
				require.NotNil(t, opt.TLS)
				opt.TLS.RootCAs = roots
				if curves != nil {
					opt.TLS.CurvePreferences = curves
				}
				opt.DialTimeout = dialTimeout
				return connectOpen(t, opt)
			},
		},
		{
			name:    "OpenDB/Options.TLS",
			userTLS: true,
			connect: func(t *testing.T, protocol Protocol, _, addr string, curves []tls.CurveID) error {
				return connectSQL(t, OpenDB(&Options{
					Addr:        []string{addr},
					Protocol:    protocol,
					TLS:         &tls.Config{RootCAs: roots, CurvePreferences: curves},
					DialTimeout: dialTimeout,
				}), dialTimeout)
			},
		},
		{
			name:    "sql.OpenDB/Connector",
			userTLS: true,
			connect: func(t *testing.T, protocol Protocol, _, addr string, curves []tls.CurveID) error {
				return connectSQL(t, sql.OpenDB(Connector(&Options{
					Addr:        []string{addr},
					Protocol:    protocol,
					TLS:         &tls.Config{RootCAs: roots, CurvePreferences: curves},
					DialTimeout: dialTimeout,
				})), dialTimeout)
			},
		},
		{
			// sql.Open takes only a DSN, and a DSN cannot name a CA, so the
			// client does not verify the certificate here.
			name: "sql.Open/DSN",
			connect: func(t *testing.T, _ Protocol, dsnScheme, addr string, _ []tls.CurveID) error {
				db, err := sql.Open("clickhouse", fmt.Sprintf("%s://%s?secure=true&skip_verify=true&dial_timeout=%s", dsnScheme, addr, dialTimeout))
				require.NoError(t, err)
				return connectSQL(t, db, dialTimeout)
			},
		},
	}
	cases := []struct {
		name         string
		serverGroups []tls.CurveID
		// refuseHybrid makes the server refuse a ClientHello that offers
		// X25519MLKEM768.
		refuseHybrid bool
		// clientGroups is the CurvePreferences of the user. Nil means the
		// crypto/tls defaults.
		clientGroups []tls.CurveID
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
			// would lose the post-quantum key exchange with no error.
			name:         "default/server refuses a hybrid ClientHello",
			serverGroups: []tls.CurveID{tls.X25519},
			refuseHybrid: true,
		},
		{
			name:         "user X25519/server hybrid and X25519",
			serverGroups: []tls.CurveID{tls.X25519MLKEM768, tls.X25519},
			clientGroups: []tls.CurveID{tls.X25519},
			want:         tls.X25519,
		},
		{
			name:         "user hybrid and X25519/server classical X25519 only",
			serverGroups: []tls.CurveID{tls.X25519},
			clientGroups: []tls.CurveID{tls.X25519MLKEM768, tls.X25519},
			want:         tls.X25519,
		},
		{
			name:         "user hybrid only/server classical X25519 only",
			serverGroups: []tls.CurveID{tls.X25519},
			clientGroups: []tls.CurveID{tls.X25519MLKEM768},
		},
	}

	for _, c := range cases {
		for _, p := range protocols {
			for _, e := range entryPoints {
				if c.clientGroups != nil && !e.userTLS {
					continue
				}
				t.Run(p.name+"/"+e.name+"/"+c.name, func(t *testing.T) {
					wantOffered := offeredGroups(t, cert, roots, c.clientGroups, dialTimeout)
					serverTLS := &tls.Config{
						Certificates:     []tls.Certificate{cert},
						MinVersion:       tls.VersionTLS13,
						CurvePreferences: c.serverGroups,
					}
					if c.refuseHybrid {
						serverTLS.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
							if slices.Contains(hello.SupportedCurves, tls.X25519MLKEM768) {
								return nil, errors.New("the test server refuses a hybrid ClientHello")
							}
							return nil, nil
						}
					}
					addr, handshakes := p.serve(t, serverTLS)

					err := e.connect(t, p.protocol, p.dsnScheme, addr, c.clientGroups)
					if c.want == 0 {
						require.Error(t, err)
					} else {
						require.NoError(t, err)
					}

					// A test server records a connection before it sends data or
					// a handshake failure, and connect waits for one of the two.
					offered, negotiated := handshakes.get()
					require.Equal(t, [][]tls.CurveID{wantOffered}, offered,
						"groups of the first ClientHello of each TLS connection: got %v, want [%v]", offered, wantOffered)
					if c.want == 0 {
						require.Empty(t, negotiated, "completed handshakes: %v", negotiated)
						return
					}
					require.Equal(t, []tls.CurveID{c.want}, negotiated,
						"group of each completed handshake: got %v, want [%v]", negotiated, c.want)
				})
			}
		}
	}
}

// offeredGroups returns the key exchange groups that a crypto/tls client with
// the given CurvePreferences offers in its first ClientHello.
func offeredGroups(t *testing.T, cert tls.Certificate, roots *x509.CertPool, curves []tls.CurveID, timeout time.Duration) []tls.CurveID {
	t.Helper()
	addr, handshakes := serveNativeTLSHello(t, &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS13,
	})
	dialer := &tls.Dialer{
		NetDialer: &net.Dialer{Timeout: timeout},
		Config:    &tls.Config{RootCAs: roots, CurvePreferences: curves},
	}
	conn, err := dialer.Dial("tcp", addr)
	require.NoError(t, err)
	require.NoError(t, conn.Close())
	offered, _ := handshakes.get()
	require.Len(t, offered, 1)
	return offered[0]
}

func connectOpen(t *testing.T, opt *Options) error {
	t.Helper()
	conn, err := Open(opt)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	_, err = conn.ServerVersion()
	return err
}

func connectSQL(t *testing.T, db *sql.DB, timeout time.Duration) error {
	t.Helper()
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	return conn.Close()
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

// tlsHandshakes records the TLS connections of a test server: the key exchange
// groups of the first ClientHello of each connection, and the group of each
// connection whose handshake completed (on the HTTPS server, a connection that
// also sent a request). A second ClientHello after a HelloRetryRequest is part
// of the same connection, and is not recorded.
type tlsHandshakes struct {
	mu         sync.Mutex
	offered    [][]tls.CurveID
	negotiated []tls.CurveID
	// completed holds the client addresses of the connections in negotiated.
	completed map[string]bool
}

// get returns the connections that the server recorded until now.
func (h *tlsHandshakes) get() (offered [][]tls.CurveID, negotiated []tls.CurveID) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.offered), slices.Clone(h.negotiated)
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
// of each connection, and then calls the GetConfigForClient of cfg, if any.
func recordTLSHandshakes(cfg *tls.Config) (*tls.Config, *tlsHandshakes) {
	h := &tlsHandshakes{completed: make(map[string]bool)}
	cfg = cfg.Clone()
	next := cfg.GetConfigForClient
	cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		h.mu.Lock()
		h.offered = append(h.offered, slices.Clone(hello.SupportedCurves))
		h.mu.Unlock()
		if next == nil {
			return nil, nil
		}
		return next(hello)
	}
	return cfg, h
}

// serveNativeTLSHello starts a TLS listener that answers the native protocol
// hello with server version 26.9.1.
func serveNativeTLSHello(t *testing.T, cfg *tls.Config) (string, *tlsHandshakes) {
	t.Helper()
	cfg, handshakes := recordTLSHandshakes(cfg)
	ln, err := tls.Listen("tcp", "127.0.0.1:0", cfg)
	require.NoError(t, err)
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
	// Read the client hello and wait for the client to close the connection.
	_, _ = io.Copy(io.Discard, conn)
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
	// The failure cases cause TLS handshake errors on purpose.
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().String(), handshakes
}
