package clickhouse

import (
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
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	chproto "github.com/ClickHouse/ch-go/proto"

	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

// TestTLSKeyExchangeGroup checks the key exchange of the TLS handshake. The
// client must offer the same groups and TLS versions, and send key shares for
// the same groups, as a crypto/tls client with the same CurvePreferences: the
// crypto/tls defaults when the user sets none, else the groups of the user. A
// copy of the default groups in CurvePreferences can change the key shares
// only. With the defaults, a server that accepts the hybrid post-quantum group
// X25519MLKEM768 must negotiate it, also when it accepts the classical X25519
// too. A server that accepts only X25519 must still get a completed handshake,
// with X25519. Each connect makes exactly one TLS connection: the client does
// not try again with other groups when the server refuses its first
// ClientHello. Each client connects two times, and its second ClientHello must
// be the same as its first, also after a failed handshake.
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
	// Each entry point opens a client. Each call of the connect function that
	// it returns makes one TLS connection of that client: the TLS handshake and
	// the server hello. The TLS configuration comes from Options.TLS or from a
	// DSN with secure=true.
	entryPoints := []struct {
		name string
		// userTLS is true when the user gives the tls.Config, and can thus set
		// its CurvePreferences.
		userTLS bool
		open    func(t *testing.T, protocol Protocol, dsnScheme, addr string, curves []tls.CurveID) (connect func() error)
	}{
		{
			name:    "Open/Options.TLS",
			userTLS: true,
			open: func(t *testing.T, protocol Protocol, _, addr string, curves []tls.CurveID) func() error {
				return openClient(t, &Options{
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
			open: func(t *testing.T, _ Protocol, dsnScheme, addr string, curves []tls.CurveID) func() error {
				opt, err := ParseDSN(fmt.Sprintf("%s://%s?secure=true", dsnScheme, addr))
				require.NoError(t, err)
				require.NotNil(t, opt.TLS)
				opt.TLS.RootCAs = roots
				if curves != nil {
					opt.TLS.CurvePreferences = curves
				}
				opt.DialTimeout = dialTimeout
				return openClient(t, opt)
			},
		},
		{
			// The first address refuses the TCP connection, so the client
			// dials the second address.
			name:    "Open/Options.TLS/second address",
			userTLS: true,
			open: func(t *testing.T, protocol Protocol, _, addr string, curves []tls.CurveID) func() error {
				return openClient(t, &Options{
					Addr:        []string{refusedAddr(t), addr},
					Protocol:    protocol,
					TLS:         &tls.Config{RootCAs: roots, CurvePreferences: curves},
					DialTimeout: dialTimeout,
				})
			},
		},
		{
			name:    "OpenDB/Options.TLS",
			userTLS: true,
			open: func(t *testing.T, protocol Protocol, _, addr string, curves []tls.CurveID) func() error {
				return openSQL(t, OpenDB(&Options{
					Addr:        []string{addr},
					Protocol:    protocol,
					TLS:         &tls.Config{RootCAs: roots, CurvePreferences: curves},
					DialTimeout: dialTimeout,
				}), dialTimeout)
			},
		},
		{
			name:    "OpenDB/Options.TLS/second address",
			userTLS: true,
			open: func(t *testing.T, protocol Protocol, _, addr string, curves []tls.CurveID) func() error {
				return openSQL(t, OpenDB(&Options{
					Addr:        []string{refusedAddr(t), addr},
					Protocol:    protocol,
					TLS:         &tls.Config{RootCAs: roots, CurvePreferences: curves},
					DialTimeout: dialTimeout,
				}), dialTimeout)
			},
		},
		{
			name:    "sql.OpenDB/Connector",
			userTLS: true,
			open: func(t *testing.T, protocol Protocol, _, addr string, curves []tls.CurveID) func() error {
				return openSQL(t, sql.OpenDB(Connector(&Options{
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
			open: func(t *testing.T, _ Protocol, dsnScheme, addr string, _ []tls.CurveID) func() error {
				db, err := sql.Open("clickhouse", fmt.Sprintf("%s://%s?secure=true&skip_verify=true&dial_timeout=%s", dsnScheme, addr, dialTimeout))
				require.NoError(t, err)
				return openSQL(t, db, dialTimeout)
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

					connect := e.open(t, p.protocol, p.dsnScheme, addr, c.clientGroups)
					for i := range 2 {
						err := connect()
						if c.want == 0 {
							require.Error(t, err, "connect %d", i+1)
						} else {
							require.NoError(t, err, "connect %d", i+1)
						}
					}

					// A test server records a connection before it sends data or
					// a handshake failure, and connect waits for one of the two.
					offered, negotiated := handshakes.get(t)
					require.Equal(t, []clientHello{wantOffered, wantOffered}, offered,
						"first ClientHello of each TLS connection: got %v, want two times %v", offered, wantOffered)
					if c.want == 0 {
						require.Empty(t, negotiated, "completed handshakes: %v", negotiated)
						return
					}
					require.Equal(t, []tls.CurveID{c.want, c.want}, negotiated,
						"group of each completed handshake: got %v, want two times %v", negotiated, c.want)
				})
			}
		}
	}
}

// offeredGroups returns the key exchange groups, the groups of the key shares
// and the TLS versions of the first ClientHello of a crypto/tls client with the
// given CurvePreferences.
func offeredGroups(t *testing.T, cert tls.Certificate, roots *x509.CertPool, curves []tls.CurveID, timeout time.Duration) clientHello {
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
	offered, _ := handshakes.get(t)
	require.Len(t, offered, 1)
	require.NotEmpty(t, offered[0].KeyShares)
	return offered[0]
}

// TestTLSClientHelloKeyShares checks that the test servers of
// TestTLSKeyExchangeGroup read the groups of the key shares of a ClientHello.
func TestTLSClientHelloKeyShares(t *testing.T) {
	const dialTimeout = 5 * time.Second
	cert, roots := newTLSTestCertificate(t)

	// The first list of the table that runs with fewer key shares than groups
	// is the list of the server check below.
	var serverCurves, serverShares []tls.CurveID

	// A crypto/tls client sends the same key shares for these lists in each Go
	// release.
	for _, c := range []struct {
		curves, shares []tls.CurveID
	}{
		{[]tls.CurveID{tls.CurveP256}, []tls.CurveID{tls.CurveP256}},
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
	} {
		t.Run(fmt.Sprint(c.curves), func(t *testing.T) {
			// FIPS 140-3 mode and GODEBUG settings (tlsmlkem, tlssecpmlkem,
			// tlskex) can remove groups. Then crypto/tls offers other groups
			// than the list, or sends no ClientHello.
			if offered := plainOfferedGroups(t, c.curves); !slices.Equal(offered, c.curves) {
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

			if serverCurves == nil && len(c.shares) < len(c.curves) {
				serverCurves, serverShares = c.curves, c.shares
			}
		})
	}

	// The servers record the key shares, not the offered groups: with a list
	// that has more groups than key shares, the expected values come from the
	// table.
	for _, s := range []struct {
		name  string
		serve func(*testing.T, *tls.Config) (string, *tlsHandshakes)
	}{
		{"native", serveNativeTLSHello},
		{"http", serveHTTPTLSHello},
	} {
		t.Run("server/"+s.name, func(t *testing.T) {
			if serverCurves == nil {
				t.Skip("no list of the table with more groups than key shares ran")
			}
			addr, handshakes := s.serve(t, &tls.Config{
				Certificates:     []tls.Certificate{cert},
				MinVersion:       tls.VersionTLS13,
				CurvePreferences: serverCurves,
			})
			dialer := &tls.Dialer{
				NetDialer: &net.Dialer{Timeout: dialTimeout},
				Config:    &tls.Config{RootCAs: roots, CurvePreferences: serverCurves},
			}
			conn, err := dialer.Dial("tcp", addr)
			require.NoError(t, err)
			require.NoError(t, conn.Close())
			offered, _ := handshakes.get(t)
			require.Len(t, offered, 1)
			require.Equal(t, serverCurves, offered[0].Groups)
			require.Equal(t, serverShares, offered[0].KeyShares)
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
			{"empty key_share list", clientHelloRecord(nil)},
			// The second key share says that its key has 5 bytes, but the
			// list has only 1 byte after its length.
			{"truncated second key share", clientHelloRecord(append(slices.Clone(x25519), 0x00, 0x17, 0x00, 0x05, 0x01))},
		} {
			_, err := parseKeyShareGroups(c.data)
			require.Error(t, err, c.name)
		}
	})
}

// plainOfferedGroups returns the groups that a crypto/tls client with the given
// CurvePreferences offers, as a crypto/tls server reads them, or nil when the
// client sends no ClientHello. It does not use the test servers or the
// key_share parser.
func plainOfferedGroups(t *testing.T, curves []tls.CurveID) []tls.CurveID {
	t.Helper()
	client, server := net.Pipe()
	deadline := time.Now().Add(10 * time.Second)
	require.NoError(t, client.SetDeadline(deadline))
	require.NoError(t, server.SetDeadline(deadline))
	var groups []tls.CurveID
	serverDone := make(chan error, 1)
	// The goroutine stops when the server handshake fails: after the
	// ClientHello, or when the client closes its end with no ClientHello.
	go func() {
		err := tls.Server(server, &tls.Config{
			GetConfigForClient: func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
				groups = slices.Clone(hello.SupportedCurves)
				return nil, errors.New("ClientHello read")
			},
		}).Handshake()
		serverDone <- errors.Join(err, server.Close())
	}()
	clientErr := tls.Client(client, &tls.Config{ServerName: "127.0.0.1", CurvePreferences: curves}).Handshake()
	require.Error(t, clientErr, "handshake with a server that refuses each ClientHello")
	require.NoError(t, client.Close())
	require.Error(t, <-serverDone)
	return groups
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

// refusedAddr returns the address of a TCP port that refuses connections.
func refusedAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())
	return addr
}

// openClient opens a client with Open, and returns a function that makes a
// new connection of the client. Each call waits until the lifetime of the
// connections in the pool has expired, so that the client dials again.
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
		_, err := conn.ServerVersion()
		return err
	}
}

// openSQL returns a function that makes a new connection of db. Each
// connection stays open until the test ends, so each call dials.
func openSQL(t *testing.T, db *sql.DB, timeout time.Duration) func() error {
	t.Helper()
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	return func() error {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		conn, err := db.Conn(ctx)
		if err != nil {
			return err
		}
		t.Cleanup(func() { require.NoError(t, conn.Close()) })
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
// extension, and the TLS versions of the supported_versions extension.
type clientHello struct {
	Groups    []tls.CurveID
	KeyShares []tls.CurveID
	Versions  []uint16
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
}

// get returns the connections that the server recorded until now.
func (h *tlsHandshakes) get(t *testing.T) (offered []clientHello, negotiated []tls.CurveID) {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	require.Empty(t, h.errs, "key shares of the ClientHellos")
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
// of each connection, and then calls the GetConfigForClient of cfg, if any. The
// server must read the connections through a helloRecordingListener.
func recordTLSHandshakes(cfg *tls.Config) (*tls.Config, *tlsHandshakes) {
	h := &tlsHandshakes{completed: make(map[string]bool)}
	cfg = cfg.Clone()
	next := cfg.GetConfigForClient
	cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		keyShares, err := keyShareGroups(hello.Conn)
		h.mu.Lock()
		h.offered = append(h.offered, clientHello{
			Groups:    slices.Clone(hello.SupportedCurves),
			KeyShares: keyShares,
			Versions:  slices.Clone(hello.SupportedVersions),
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
// helloRecordingConn.
type helloRecordingListener struct {
	net.Listener
}

func (l helloRecordingListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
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
		if shares.bad || len(groups) == 0 {
			return nil, errors.New("invalid key_share extension")
		}
		return groups, nil
	}
	return nil, errors.New("no key_share extension")
}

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
	ln := tls.NewListener(helloRecordingListener{tcp}, cfg)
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
	srv.Listener = helloRecordingListener{srv.Listener}
	// The failure cases cause TLS handshake errors on purpose.
	srv.Config.ErrorLog = log.New(io.Discard, "", 0)
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv.Listener.Addr().String(), handshakes
}
