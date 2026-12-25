package clickhouse

import (
	"context"
	"crypto/tls"
	"database/sql"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// startSilentTLSProxy accepts TCP connections, forwards the first `forward`
// connections to backend, and accepts-but-ignores all subsequent connections
// (draining bytes without answering TLS ClientHello).
func startSilentTLSProxy(t *testing.T, backend string, forward int32) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	var accepted atomic.Int32
	done := make(chan struct{})
	t.Cleanup(func() {
		close(done)
		_ = ln.Close()
	})

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			if accepted.Add(1) > forward {
				go func(conn net.Conn) {
					defer conn.Close()
					go func() {
						<-done
						_ = conn.Close()
					}()
					_, _ = io.Copy(io.Discard, conn)
				}(c)
				continue
			}
			b, err := net.Dial("tcp", backend)
			if err != nil {
				_ = c.Close()
				continue
			}
			go func(clientConn, backendConn net.Conn) {
				defer clientConn.Close()
				defer backendConn.Close()
				go func() {
					_, _ = io.Copy(backendConn, clientConn)
					_ = backendConn.Close()
				}()
				_, _ = io.Copy(clientConn, backendConn)
			}(c, b)
		}
	}()

	return ln.Addr().String()
}

func assertReturnsWithin(t *testing.T, limit time.Duration, fn func() error) error {
	t.Helper()
	errCh := make(chan error, 1)
	go func() {
		errCh <- fn()
	}()
	select {
	case err := <-errCh:
		return err
	case <-time.After(limit):
		t.Fatalf("call did not return within %s (TLS handshake hung)", limit)
		return nil
	}
}

func TestHTTPTLSHandshakeTimeout(t *testing.T) {
	const (
		dialTimeout = 200 * time.Millisecond
		readTimeout = 400 * time.Millisecond
		maxWait     = 2 * time.Second
	)

	t.Run("sql.Open https PingContext", func(t *testing.T) {
		addr := startSilentTLSProxy(t, "", 0)
		dsn := "https://" + addr + "?secure=true&skip_verify=true&dial_timeout=200ms&read_timeout=400ms"
		db, err := sql.Open("clickhouse", dsn)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		err = assertReturnsWithin(t, maxWait, func() error {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			return db.PingContext(ctx)
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "TLS handshake timeout")
	})

	t.Run("OpenDB https Ping", func(t *testing.T) {
		addr := startSilentTLSProxy(t, "", 0)
		db := OpenDB(&Options{
			Addr:        []string{addr},
			Protocol:    HTTP,
			TLS:         &tls.Config{InsecureSkipVerify: true},
			DialTimeout: dialTimeout,
			ReadTimeout: readTimeout,
		})
		t.Cleanup(func() { _ = db.Close() })

		err := assertReturnsWithin(t, maxWait, func() error {
			return db.Ping()
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "TLS handshake timeout")
	})

	t.Run("Open https new connection during Exec", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			w.Header().Set("Connection", "close")
			if strings.Contains(string(body), "displayName()") {
				b, err := encodeNativeHello("UTC")
				if err != nil {
					http.Error(w, err.Error(), http.StatusInternalServerError)
					return
				}
				_, _ = w.Write(b)
				return
			}
			_, _ = io.WriteString(w, "1\n")
		}))
		t.Cleanup(srv.Close)

		addr := startSilentTLSProxy(t, srv.Listener.Addr().String(), 1)
		conn, err := Open(&Options{
			Addr:        []string{addr},
			Protocol:    HTTP,
			TLS:         &tls.Config{InsecureSkipVerify: true},
			DialTimeout: dialTimeout,
			ReadTimeout: readTimeout,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		_, err = conn.ServerVersion()
		require.NoError(t, err)

		err = assertReturnsWithin(t, maxWait, func() error {
			return conn.Exec(context.Background(), "SELECT 1")
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "TLS handshake timeout")
	})

	t.Run("TransportFunc can override TLSHandshakeTimeout", func(t *testing.T) {
		var observed time.Duration
		rt, err := createHTTPRoundTripper(&Options{
			DialTimeout: 5 * time.Second,
			TransportFunc: func(tr *http.Transport) (http.RoundTripper, error) {
				observed = tr.TLSHandshakeTimeout
				tr.TLSHandshakeTimeout = 150 * time.Millisecond
				return tr, nil
			},
		})
		require.NoError(t, err)
		require.Equal(t, 5*time.Second, observed)
		tr, ok := rt.(*http.Transport)
		require.True(t, ok)
		require.Equal(t, 150*time.Millisecond, tr.TLSHandshakeTimeout)
	})
}
