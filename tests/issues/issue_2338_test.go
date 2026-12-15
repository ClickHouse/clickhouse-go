package issues

import (
	"context"
	"io"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

// https://github.com/ClickHouse/clickhouse-go/issues/2338
func Test2338(t *testing.T) {
	useSSL, err := strconv.ParseBool(clickhouse_tests.GetEnv("CLICKHOUSE_USE_SSL", "false"))
	require.NoError(t, err)
	if useSSL {
		t.Skip("the TLS certificate of the server is not valid for the address of the proxy")
	}
	env, err := clickhouse_tests.GetTestEnvironment(testSet)
	require.NoError(t, err)
	conn, err := clickhouse_tests.GetConnectionTCP(testSet, nil, nil, nil)
	require.NoError(t, err)
	clickhouse_tests.CleanupNativeConn(t, conn)
	var version string
	require.NoError(t, conn.QueryRow(context.Background(), "SELECT version()").Scan(&version))
	want := proto.ParseVersion(version)

	t.Setenv("CLICKHOUSE_USE_DOCKER", "false")
	t.Setenv("CLICKHOUSE_HOST", env.Host)
	t.Setenv("CLICKHOUSE_PORT", strconv.Itoa(env.Port))
	t.Setenv("CLICKHOUSE_USERNAME", env.Username)
	t.Setenv("CLICKHOUSE_PASSWORD", env.Password)
	t.Setenv("CLICKHOUSE_DATABASE", "")
	require.NoError(t, os.Unsetenv("CLICKHOUSE_DATABASE"))
	got, err := clickhouse_tests.GetTestEnvironment(testSet)
	require.NoError(t, err)
	require.Equal(t, want, got.Version)

	proxy := startCountingProxy(t, net.JoinHostPort(env.Host, strconv.Itoa(env.Port)))
	host, port, err := net.SplitHostPort(proxy.addr())
	require.NoError(t, err)
	t.Setenv("CLICKHOUSE_HOST", host)
	t.Setenv("CLICKHOUSE_PORT", port)

	// Another address has its own version request, and a failed request fails only its call.
	proxy.refuse.Store(true)
	_, err = clickhouse_tests.GetTestEnvironment(testSet)
	require.Error(t, err)
	require.EqualValues(t, 1, proxy.accepted.Load())
	proxy.refuse.Store(false)

	const calls = 8
	envs := make([]clickhouse_tests.ClickHouseTestEnvironment, calls)
	errs := make([]error, calls)
	var wg sync.WaitGroup
	for i := range calls {
		// The goroutine ends when its call returns.
		wg.Go(func() {
			envs[i], errs[i] = clickhouse_tests.GetTestEnvironment(testSet)
		})
	}
	wg.Wait()
	for i := range calls {
		require.NoError(t, errs[i])
		require.Equal(t, want, envs[i].Version)
	}
	for range 3 {
		conn, err := clickhouse_tests.GetConnectionTCP(testSet, nil, nil, nil)
		require.NoError(t, err)
		clickhouse_tests.CleanupNativeConn(t, conn)
	}
	other, err := clickhouse_tests.GetTestEnvironment(testSet + "-other")
	require.NoError(t, err)
	require.Equal(t, want, other.Version)
	require.NotEqual(t, envs[0].Database, other.Database)
	require.EqualValues(t, 2, proxy.accepted.Load(), "connections to read the server version")

	// Another password or user has its own version request. The proxy refuses it, so that
	// the result does not depend on the users of the server.
	proxy.refuse.Store(true)
	t.Run("password", func(t *testing.T) {
		t.Setenv("CLICKHOUSE_PASSWORD", env.Password+"-other")
		_, err := clickhouse_tests.GetTestEnvironment(testSet)
		require.Error(t, err)
		require.EqualValues(t, 3, proxy.accepted.Load())
	})
	t.Run("username", func(t *testing.T) {
		t.Setenv("CLICKHOUSE_USERNAME", env.Username+"-other")
		_, err := clickhouse_tests.GetTestEnvironment(testSet)
		require.Error(t, err)
		require.EqualValues(t, 4, proxy.accepted.Load())
	})
	proxy.refuse.Store(false)

	t.Run("invalid dial timeout", func(t *testing.T) {
		t.Setenv("CLICKHOUSE_DIAL_TIMEOUT", "invalid")
		_, err := clickhouse_tests.GetTestEnvironment(testSet)
		require.Error(t, err)
	})

	t.Run("slow server", func(t *testing.T) {
		slow, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { slow.Close() })
		slowHost, slowPort, err := net.SplitHostPort(slow.Addr().String())
		require.NoError(t, err)
		t.Setenv("CLICKHOUSE_HOST", slowHost)
		t.Setenv("CLICKHOUSE_PORT", slowPort)
		// The request to the slow server must last longer than the 5 s wait for the call for
		// the known server below.
		t.Setenv("CLICKHOUSE_DIAL_TIMEOUT", "30")
		slowErr := make(chan error, 1)
		// The goroutine ends when its call returns, after held is closed below.
		go func() {
			_, err := clickhouse_tests.GetTestEnvironment(testSet)
			slowErr <- err
		}()
		require.NoError(t, slow.(*net.TCPListener).SetDeadline(time.Now().Add(10*time.Second)))
		held, err := slow.Accept()
		require.NoError(t, err)
		t.Cleanup(func() { held.Close() })

		// The call for the known server does not wait for the request to the slow server.
		t.Setenv("CLICKHOUSE_HOST", host)
		t.Setenv("CLICKHOUSE_PORT", port)
		known := make(chan error, 1)
		// The goroutine ends when its call returns.
		go func() {
			_, err := clickhouse_tests.GetTestEnvironment(testSet)
			known <- err
		}()
		select {
		case err := <-known:
			require.NoError(t, err)
		case <-time.After(5 * time.Second):
			t.Error("the call for a known server waits for the request to another server")
		}
		require.NoError(t, held.Close())
		require.Error(t, <-slowErr)
	})

	require.EqualValues(t, 4, proxy.accepted.Load(), "connections to read the server version")
	require.Eventually(t, func() bool { return proxy.open.Load() == 0 }, 5*time.Second, 10*time.Millisecond,
		"a connection that read the server version is not closed")
}

// countingProxy forwards TCP connections to a target address. It counts the connections
// that it accepted and the ones that it still forwards. While refuse is true, it closes each
// new connection at once.
type countingProxy struct {
	ln       net.Listener
	target   string
	accepted atomic.Int64
	open     atomic.Int64
	refuse   atomic.Bool

	mu     sync.Mutex
	closed bool
	conns  []net.Conn
	wg     sync.WaitGroup
}

// startCountingProxy starts a proxy to target. Its listener stays open until the test
// process ends, so that no later listener of the process gets its address: the version
// cache of the test helpers keeps a version for that address. At cleanup, the proxy closes
// its connections, and from then on it closes each new connection at once.
func startCountingProxy(t *testing.T, target string) *countingProxy {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &countingProxy{ln: ln, target: target}
	t.Cleanup(func() {
		p.mu.Lock()
		p.closed = true
		for _, c := range p.conns {
			c.Close()
		}
		p.mu.Unlock()
		p.wg.Wait()
	})
	// The accept loop ends when the test process ends.
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			p.mu.Lock()
			if p.closed {
				p.mu.Unlock()
				client.Close()
				continue
			}
			p.accepted.Add(1)
			if p.refuse.Load() {
				p.mu.Unlock()
				client.Close()
				continue
			}
			p.open.Add(1)
			p.wg.Add(1)
			p.mu.Unlock()
			// The forwarding ends when one side closes its connection, or at cleanup.
			go func() {
				defer p.wg.Done()
				defer p.open.Add(-1)
				p.forward(client)
			}()
		}
	}()
	return p
}

func (p *countingProxy) addr() string {
	return p.ln.Addr().String()
}

// forward copies the data of client to the target and back. A copy error only ends the
// forwarding: the test checks the result of the helper call, not the proxy.
func (p *countingProxy) forward(client net.Conn) {
	defer client.Close()
	server, err := net.DialTimeout("tcp", p.target, 5*time.Second)
	if err != nil {
		return
	}
	defer server.Close()
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.conns = append(p.conns, client, server)
	p.mu.Unlock()
	// This copy ends when the client closes its connection, or when the deferred Close of
	// client stops it. It then closes server, which ends the copy back to the client.
	go func() {
		io.Copy(server, client)
		server.Close()
	}()
	io.Copy(client, server)
}
