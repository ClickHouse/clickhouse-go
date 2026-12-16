package issues

import (
	"context"
	"crypto/tls"
	"database/sql"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
)

const issue2342DialTimeout = 100 * time.Millisecond

// issue2342SilentListener accepts TCP connections and never responds to the
// TLS ClientHello, so the client stays in the TLS handshake until it times out.
type issue2342SilentListener struct {
	addr  string
	ln    net.Listener
	done  chan struct{}
	mu    sync.Mutex
	conns []net.Conn
}

func newIssue2342SilentListener(t *testing.T) *issue2342SilentListener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	l := &issue2342SilentListener{
		addr: ln.Addr().String(),
		ln:   ln,
		done: make(chan struct{}),
	}
	go func() {
		defer close(l.done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			l.mu.Lock()
			l.conns = append(l.conns, conn)
			l.mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		require.NoError(t, ln.Close())
		<-l.done
		l.mu.Lock()
		defer l.mu.Unlock()
		for _, conn := range l.conns {
			_ = conn.Close()
		}
	})
	return l
}

// requireIssue2342ReturnsWithin runs call in a goroutine and requires it to
// return before limit. On timeout the test cleanup closes the listener and its
// connections, which unblocks the call's goroutine.
func requireIssue2342ReturnsWithin(t *testing.T, limit time.Duration, call func() error) error {
	t.Helper()
	errCh := make(chan error, 1)
	go func() {
		errCh <- call()
	}()
	select {
	case err := <-errCh:
		return err
	case <-time.After(limit):
		t.Fatalf("call did not return within %s while DialTimeout is %s", limit, issue2342DialTimeout)
		return nil
	}
}

// https://github.com/ClickHouse/clickhouse-go/issues/2342
// Over HTTPS a server can accept TCP and never answer the TLS ClientHello.
// DialTimeout must bound the TLS handshake for every connection path instead of
// leaving the call blocked forever.
func Test2342(t *testing.T) {
	tlsConfig := func() *tls.Config {
		return &tls.Config{InsecureSkipVerify: true}
	}

	t.Run("native Exec opens connection", func(t *testing.T) {
		listener := newIssue2342SilentListener(t)
		conn, err := clickhouse.Open(&clickhouse.Options{
			Addr:        []string{listener.addr},
			Protocol:    clickhouse.HTTP,
			TLS:         tlsConfig(),
			DialTimeout: issue2342DialTimeout,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		err = requireIssue2342ReturnsWithin(t, 2*time.Second, func() error {
			return conn.Exec(context.Background(), "SELECT 1")
		})
		// The acquire context deadline can win the race with the transport
		// handshake timeout; either way the call must return at DialTimeout.
		require.ErrorContains(t, err, "timeout")
	})

	t.Run("OpenDB Ping", func(t *testing.T) {
		listener := newIssue2342SilentListener(t)
		db := clickhouse.OpenDB(&clickhouse.Options{
			Addr:        []string{listener.addr},
			Protocol:    clickhouse.HTTP,
			TLS:         tlsConfig(),
			DialTimeout: issue2342DialTimeout,
		})
		t.Cleanup(func() { _ = db.Close() })

		err := requireIssue2342ReturnsWithin(t, 2*time.Second, db.Ping)
		require.ErrorContains(t, err, "TLS handshake timeout")
	})

	t.Run("sql.Open PingContext", func(t *testing.T) {
		listener := newIssue2342SilentListener(t)
		dsn := "https://" + listener.addr +
			"?secure=true&skip_verify=true&dial_timeout=" + issue2342DialTimeout.String()
		db, err := sql.Open("clickhouse", dsn)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		err = requireIssue2342ReturnsWithin(t, 2*time.Second, func() error {
			return db.PingContext(context.Background())
		})
		require.ErrorContains(t, err, "TLS handshake timeout")
	})
}
