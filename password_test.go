package clickhouse

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	chproto "github.com/ClickHouse/ch-go/proto"
)

func staticPassword(password string) GetPasswordFunc {
	return func(context.Context) (string, error) { return password, nil }
}

func TestGetPasswordValidation(t *testing.T) {
	jwt := func(context.Context) (string, error) { return "token", nil }

	tests := []struct {
		name string
		opts *Options
		want error
	}{
		{
			name: "with Auth.Password",
			opts: &Options{Auth: Auth{Password: "static"}, GetPassword: staticPassword("p")},
			want: ErrGetPasswordWithPassword,
		},
		{
			name: "with GetJWT",
			opts: &Options{GetJWT: jwt, GetPassword: staticPassword("p")},
			want: ErrGetPasswordWithJWT,
		},
		{
			name: "with Cluster.Secret",
			opts: &Options{
				Auth:        Auth{Username: "user"},
				Cluster:     ClusterCredentials{Name: "cluster", Secret: "secret"},
				GetPassword: staticPassword("p"),
			},
			want: ErrClusterSecretWithGetPassword,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn, err := Open(tt.opts)
			require.ErrorIs(t, err, tt.want)
			require.Nil(t, conn)

			db := OpenDB(tt.opts)
			t.Cleanup(func() { db.Close() })
			require.ErrorIs(t, db.PingContext(context.Background()), tt.want)
		})
	}

	t.Run("password from a DSN", func(t *testing.T) {
		opts, err := ParseDSN("clickhouse://user:static@localhost:9000/default")
		require.NoError(t, err)
		opts.GetPassword = staticPassword("p")
		_, err = Open(opts)
		require.ErrorIs(t, err, ErrGetPasswordWithPassword)
	})
}

func TestApplyOptionsToRequestGetPassword(t *testing.T) {
	newRequest := func(t *testing.T) *http.Request {
		req, err := http.NewRequest(http.MethodPost, "http://localhost:8123/", nil)
		require.NoError(t, err)
		return req
	}

	for _, tt := range []struct {
		name string
		tls  *tls.Config
		// sent returns the password that the request carries.
		sent func(req *http.Request) string
	}{
		{
			name: "plain",
			sent: func(req *http.Request) string {
				password, _ := req.URL.User.Password()
				return password
			},
		},
		{
			name: "tls",
			tls:  &tls.Config{},
			sent: func(req *http.Request) string { return req.Header.Get("X-ClickHouse-Key") },
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Run("is called for each request", func(t *testing.T) {
				password := "first"
				opts := &Options{
					TLS:         tt.tls,
					Auth:        Auth{Username: "service"},
					GetPassword: func(context.Context) (string, error) { return password, nil },
				}

				req := newRequest(t)
				require.NoError(t, applyOptionsToRequest(context.Background(), req, opts))
				assert.Equal(t, "first", tt.sent(req))

				password = "p@ss:/?#%"
				req = newRequest(t)
				require.NoError(t, applyOptionsToRequest(context.Background(), req, opts))
				assert.Equal(t, "p@ss:/?#%", tt.sent(req))
				assert.Empty(t, opts.Auth.Password, "the callback result must not change the options")
			})

			t.Run("returns the callback error", func(t *testing.T) {
				want := errors.New("vault is down")
				opts := &Options{
					TLS:         tt.tls,
					Auth:        Auth{Username: "service"},
					GetPassword: func(context.Context) (string, error) { return "", want },
				}
				err := applyOptionsToRequest(context.Background(), newRequest(t), opts)
				require.ErrorIs(t, err, want)
				require.ErrorContains(t, err, "failed to get password")
			})

			t.Run("rejects an empty password", func(t *testing.T) {
				opts := &Options{
					TLS:         tt.tls,
					Auth:        Auth{Username: "service"},
					GetPassword: staticPassword(""),
				}
				req := newRequest(t)
				require.ErrorIs(t, applyOptionsToRequest(context.Background(), req, opts), ErrGetPasswordEmpty)
				assert.Empty(t, req.Header.Get("X-ClickHouse-SSL-Certificate-Auth"))
			})
		})
	}

	t.Run("per-query JWT has priority", func(t *testing.T) {
		opts := &Options{
			TLS:  &tls.Config{},
			Auth: Auth{Username: "service"},
			GetPassword: func(context.Context) (string, error) {
				t.Error("GetPassword must not be called")
				return "", nil
			},
		}
		req := newRequest(t)
		ctx := Context(context.Background(), WithJWT("token"))
		require.NoError(t, applyOptionsToRequest(ctx, req, opts))
		assert.Equal(t, "Bearer token", req.Header.Get("Authorization"))
		assert.Empty(t, req.Header.Get("X-ClickHouse-Key"))
	})
}

func TestDialGetPassword(t *testing.T) {
	t.Run("sends the password in the handshake", func(t *testing.T) {
		client, server := net.Pipe()
		t.Cleanup(func() { client.Close() })

		type hello struct {
			username, password string
			err                error
		}
		received := make(chan hello, 1)
		// The goroutine exits after it reads one client hello, or when the
		// read fails because the client closed the pipe.
		go func() {
			defer server.Close()
			var h hello
			h.username, h.password, h.err = readClientHello(chproto.NewReader(server))
			received <- h
		}()

		opts := (Options{
			Auth:        Auth{Username: "service"},
			GetPassword: staticPassword("from-callback"),
			DialTimeout: 5 * time.Second,
			DialContext: func(context.Context, string) (net.Conn, error) { return client, nil },
		}).setDefaults()

		// The fake server does not answer, so the handshake fails.
		_, err := dial(context.Background(), "fake:9000", 1, opts)
		require.Error(t, err)
		require.NotContains(t, err.Error(), "from-callback")

		h := <-received
		require.NoError(t, h.err)
		assert.Equal(t, "service", h.username)
		assert.Equal(t, "from-callback", h.password)
	})

	wantErr := errors.New("provider is down")
	failing := func(context.Context) (string, error) { return "", wantErr }
	for _, tt := range []struct {
		name string
		opts Options
		want error
	}{
		{name: "GetPassword error", opts: Options{GetPassword: failing}, want: wantErr},
		{name: "GetPassword empty", opts: Options{GetPassword: staticPassword("")}, want: ErrGetPasswordEmpty},
		{name: "GetJWT error", opts: Options{GetJWT: failing}, want: wantErr},
	} {
		for _, protocol := range []Protocol{Native, HTTP} {
			if protocol == HTTP && tt.opts.GetJWT != nil {
				continue // HTTP uses GetJWT only with TLS
			}
			t.Run(tt.name+" does not dial over "+protocol.String(), func(t *testing.T) {
				opts := tt.opts
				opts.Protocol = protocol
				opts.DialContext = func(context.Context, string) (net.Conn, error) {
					t.Error("the driver must not dial")
					return nil, errors.New("unexpected dial")
				}

				conn, err := Open(&opts)
				require.NoError(t, err)
				t.Cleanup(func() { conn.Close() })
				require.ErrorIs(t, conn.Ping(context.Background()), tt.want)

				db := OpenDB(&opts)
				t.Cleanup(func() { db.Close() })
				require.ErrorIs(t, db.PingContext(context.Background()), tt.want)
			})
		}
	}
}

// readClientHello reads a client hello packet and returns its credentials.
func readClientHello(r *chproto.Reader) (username, password string, err error) {
	if _, err = r.ReadByte(); err != nil { // packet type
		return "", "", err
	}
	if _, err = r.Str(); err != nil { // client name
		return "", "", err
	}
	for range 3 { // major version, minor version, protocol version
		if _, err = r.UVarInt(); err != nil {
			return "", "", err
		}
	}
	if _, err = r.Str(); err != nil { // database
		return "", "", err
	}
	if username, err = r.Str(); err != nil {
		return "", "", err
	}
	password, err = r.Str()
	return username, password, err
}
