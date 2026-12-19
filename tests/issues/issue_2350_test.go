package issues

import (
	"context"
	"errors"
	"io"
	"net"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// stallingProxy forwards TCP to ClickHouse. Once paused, it stops reading what the client sends,
// so the client's writes block until their deadline.
type stallingProxy struct {
	ln      net.Listener
	paused  atomic.Bool
	mu      sync.Mutex
	clients []net.Conn
}

func newStallingProxy(t *testing.T, target string) *stallingProxy {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &stallingProxy{ln: ln}
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial("tcp", target)
			if err != nil {
				client.Close()
				continue
			}
			p.mu.Lock()
			p.clients = append(p.clients, client)
			p.mu.Unlock()
			go p.pipe(server, client)
			go func() {
				_, _ = io.Copy(client, server)
			}()
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		p.mu.Lock()
		defer p.mu.Unlock()
		for _, c := range p.clients {
			c.Close()
		}
	})
	return p
}

func (p *stallingProxy) pipe(dst, src net.Conn) {
	buf := make([]byte, 32*1024)
	for {
		for p.paused.Load() {
			time.Sleep(10 * time.Millisecond)
		}
		n, err := src.Read(buf)
		if n > 0 {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// https://github.com/ClickHouse/clickhouse-go/issues/2350
func Test2350(t *testing.T) {
	env, err := GetIssuesTestEnvironment()
	require.NoError(t, err)
	if clickhouse_tests.GetEnv("CLICKHOUSE_USE_SSL", "false") == "true" {
		t.Skip("the proxy forwards plain TCP only")
	}
	proxy := newStallingProxy(t, net.JoinHostPort(env.Host, strconv.Itoa(env.Port)))

	conn, err := clickhouse_tests.GetConnectionTCPWithOptions(testSet, nil, nil, &clickhouse.Compression{Method: clickhouse.CompressionNone}, func(opt *clickhouse.Options) {
		opt.Addr = []string{proxy.ln.Addr().String()}
		opt.MaxOpenConns = 1
		opt.MaxIdleConns = 1
		// Keep the whole block for the final flush, which is the one that leaked.
		opt.MaxCompressionBuffer = 256 * 1024 * 1024
		// A write deadline set by the connection itself, as in the report. A context deadline
		// would instead be handled by the context watchdog, which closes the socket anyway.
		opt.DialContext = func(ctx context.Context, addr string) (net.Conn, error) {
			var d net.Dialer
			c, err := d.DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, err
			}
			return &writeDeadlineConn{Conn: c, timeout: time.Second}, nil
		}
	})
	require.NoError(t, err)
	clickhouse_tests.CleanupNativeConn(t, conn)

	ctx := context.Background()
	require.NoError(t, conn.Exec(ctx, "DROP TABLE IF EXISTS test_2350"))
	require.NoError(t, conn.Exec(ctx, "CREATE TABLE test_2350 (s String) ENGINE = MergeTree ORDER BY tuple()"))
	t.Cleanup(func() { _ = conn.Exec(context.Background(), "DROP TABLE IF EXISTS test_2350") })

	// Without GC, the leaked socket is only closed by a finalizer, so it stays open.
	defer debug.SetGCPercent(debug.SetGCPercent(-1))

	batch, err := conn.PrepareBatch(ctx, "INSERT INTO test_2350")
	require.NoError(t, err)
	row := strings.Repeat("x", 1024)
	for range 64 * 1024 {
		require.NoError(t, batch.Append(row))
	}

	proxy.mu.Lock()
	require.Len(t, proxy.clients, 1)
	client := proxy.clients[0]
	proxy.mu.Unlock()

	proxy.paused.Store(true)
	sendErr := batch.Send()
	require.Error(t, sendErr, "the stalled send should fail at the deadline")

	// The driver must have closed its end: draining the proxy side then reaches EOF.
	require.NoError(t, client.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, err = io.Copy(io.Discard, client)
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatal("the client socket was left open after the failed final flush")
	}
}

// writeDeadlineConn sets a write deadline before every write.
type writeDeadlineConn struct {
	net.Conn
	timeout time.Duration
}

func (c *writeDeadlineConn) Write(b []byte) (int, error) {
	if err := c.Conn.SetWriteDeadline(time.Now().Add(c.timeout)); err != nil {
		return 0, err
	}
	return c.Conn.Write(b)
}
