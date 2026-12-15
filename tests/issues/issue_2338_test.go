package issues

import (
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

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
	t.Setenv("CLICKHOUSE_USE_DOCKER", "false")
	t.Setenv("CLICKHOUSE_HOST", env.Host)
	t.Setenv("CLICKHOUSE_PORT", strconv.Itoa(env.Port))
	t.Setenv("CLICKHOUSE_USERNAME", env.Username)
	t.Setenv("CLICKHOUSE_PASSWORD", env.Password)
	_, err = clickhouse_tests.GetTestEnvironment(testSet)
	require.NoError(t, err)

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
		require.Equal(t, env.Version, envs[i].Version)
	}
	for range 3 {
		conn, err := clickhouse_tests.GetConnectionTCP(testSet, nil, nil, nil)
		require.NoError(t, err)
		require.NoError(t, conn.Close())
	}
	require.EqualValues(t, 2, proxy.accepted.Load(), "connections to read the server version")

	// Another password or user has its own version request.
	t.Setenv("CLICKHOUSE_PASSWORD", env.Password+"-wrong")
	_, err = clickhouse_tests.GetTestEnvironment(testSet)
	require.Error(t, err)
	require.EqualValues(t, 3, proxy.accepted.Load())
	t.Setenv("CLICKHOUSE_PASSWORD", env.Password)
	t.Setenv("CLICKHOUSE_USERNAME", env.Username+"-other")
	_, err = clickhouse_tests.GetTestEnvironment(testSet)
	require.Error(t, err)
	require.EqualValues(t, 4, proxy.accepted.Load())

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

	mu    sync.Mutex
	conns []net.Conn
}

func startCountingProxy(t *testing.T, target string) *countingProxy {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	p := &countingProxy{ln: ln, target: target}
	var wg sync.WaitGroup
	t.Cleanup(func() {
		require.NoError(t, ln.Close())
		p.mu.Lock()
		for _, c := range p.conns {
			c.Close()
		}
		p.mu.Unlock()
		wg.Wait()
	})
	wg.Add(1)
	// The accept loop ends when the cleanup closes the listener.
	go func() {
		defer wg.Done()
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			p.accepted.Add(1)
			if p.refuse.Load() {
				client.Close()
				continue
			}
			p.open.Add(1)
			wg.Add(1)
			// The forwarding ends when one side closes its connection, or at cleanup.
			go func() {
				defer wg.Done()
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
	server, err := net.Dial("tcp", p.target)
	if err != nil {
		return
	}
	defer server.Close()
	p.mu.Lock()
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
