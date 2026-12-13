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
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	chproto "github.com/ClickHouse/ch-go/proto"

	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

// TestTLSKeyExchangeGroup checks the key exchange group of the TLS handshake
// with the crypto/tls defaults. A server that accepts only the hybrid
// post-quantum group X25519MLKEM768 must get a completed handshake with that
// group. A server that accepts only the classical X25519 must still get a
// completed handshake, with X25519.
func TestTLSKeyExchangeGroup(t *testing.T) {
	const dialTimeout = 5 * time.Second
	cert, roots := newTLSTestCertificate(t)

	protocols := []struct {
		name      string
		protocol  Protocol
		dsnScheme string
		serve     func(*testing.T, *tls.Config) (string, <-chan tls.CurveID)
	}{
		{"native", Native, "clickhouse", serveNativeTLSHello},
		{"http", HTTP, "https", serveHTTPTLSHello},
	}
	// Each entry point dials one connection: the TLS handshake and the server
	// hello. The TLS configuration comes from Options.TLS or from a DSN with
	// secure=true.
	entryPoints := []struct {
		name    string
		connect func(t *testing.T, protocol Protocol, dsnScheme, addr string) error
	}{
		{
			name: "Open/Options.TLS",
			connect: func(t *testing.T, protocol Protocol, _, addr string) error {
				return connectOpen(t, &Options{
					Addr:        []string{addr},
					Protocol:    protocol,
					TLS:         &tls.Config{RootCAs: roots},
					DialTimeout: dialTimeout,
				})
			},
		},
		{
			name: "Open/ParseDSN",
			connect: func(t *testing.T, _ Protocol, dsnScheme, addr string) error {
				opt, err := ParseDSN(fmt.Sprintf("%s://%s?secure=true", dsnScheme, addr))
				require.NoError(t, err)
				require.NotNil(t, opt.TLS)
				opt.TLS.RootCAs = roots
				opt.DialTimeout = dialTimeout
				return connectOpen(t, opt)
			},
		},
		{
			name: "OpenDB/Options.TLS",
			connect: func(t *testing.T, protocol Protocol, _, addr string) error {
				return connectSQL(t, OpenDB(&Options{
					Addr:        []string{addr},
					Protocol:    protocol,
					TLS:         &tls.Config{RootCAs: roots},
					DialTimeout: dialTimeout,
				}), dialTimeout)
			},
		},
		{
			// sql.Open takes only a DSN, and a DSN cannot name a CA, so the
			// client does not verify the certificate here.
			name: "sql.Open/DSN",
			connect: func(t *testing.T, _ Protocol, dsnScheme, addr string) error {
				db, err := sql.Open("clickhouse", fmt.Sprintf("%s://%s?secure=true&skip_verify=true&dial_timeout=%s", dsnScheme, addr, dialTimeout))
				require.NoError(t, err)
				return connectSQL(t, db, dialTimeout)
			},
		},
	}
	groups := []struct {
		name  string
		group tls.CurveID
	}{
		{"hybrid post-quantum only", tls.X25519MLKEM768},
		{"classical X25519 only", tls.X25519},
	}

	for _, p := range protocols {
		for _, e := range entryPoints {
			for _, g := range groups {
				t.Run(p.name+"/"+e.name+"/"+g.name, func(t *testing.T) {
					addr, negotiated := p.serve(t, &tls.Config{
						Certificates:     []tls.Certificate{cert},
						MinVersion:       tls.VersionTLS13,
						CurvePreferences: []tls.CurveID{g.group},
					})

					require.NoError(t, e.connect(t, p.protocol, p.dsnScheme, addr))

					select {
					case got := <-negotiated:
						require.Equal(t, g.group, got, "negotiated %s, want %s", got, g.group)
					case <-time.After(dialTimeout):
						t.Fatal("the server reported no completed TLS handshake")
					}
				})
			}
		}
	}
}

// connectOpen opens a connection with the native API.
func connectOpen(t *testing.T, opt *Options) error {
	t.Helper()
	conn, err := Open(opt)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	_, err = conn.ServerVersion()
	return err
}

// connectSQL opens a connection of db.
func connectSQL(t *testing.T, db *sql.DB, timeout time.Duration) error {
	t.Helper()
	t.Cleanup(func() { _ = db.Close() })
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

// serveNativeTLSHello starts a TLS listener that answers the native protocol
// hello with server version 26.9.1. It sends the key exchange group of each
// completed TLS handshake to the returned channel.
func serveNativeTLSHello(t *testing.T, cfg *tls.Config) (string, <-chan tls.CurveID) {
	t.Helper()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	negotiated := make(chan tls.CurveID, 4)
	// The accept loop stops when the cleanup closes the listener.
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go serveNativeTLSConn(c.(*tls.Conn), negotiated)
		}
	}()
	return ln.Addr().String(), negotiated
}

// serveNativeTLSConn returns when the client closes the connection, or when the
// deadline expires.
func serveNativeTLSConn(conn *tls.Conn, negotiated chan<- tls.CurveID) {
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		return
	}
	if err := conn.Handshake(); err != nil {
		return
	}
	select {
	case negotiated <- conn.ConnectionState().CurveID:
	default:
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
	// Read the client hello and wait for the client to close the connection.
	_, _ = io.Copy(io.Discard, conn)
}

// serveHTTPTLSHello starts an HTTPS server that answers each request with the
// result of the server hello query. It sends the key exchange group of the TLS
// connection of each request to the returned channel.
func serveHTTPTLSHello(t *testing.T, cfg *tls.Config) (string, <-chan tls.CurveID) {
	t.Helper()
	negotiated := make(chan tls.CurveID, 4)
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case negotiated <- r.TLS.CurveID:
		default:
		}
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
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().String(), negotiated
}
