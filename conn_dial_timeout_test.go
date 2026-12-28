package clickhouse

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A custom DialContext gets no deadline of its own from net.Dialer, so the
// driver must bound each address by DialTimeout. Otherwise a call made with
// context.Background(), such as ServerVersion, hangs on an address that never
// accepts the connection.
func TestNativeCustomDialContextIsBoundedByDialTimeout(t *testing.T) {
	conn, err := Open(&Options{
		Addr:        []string{"192.0.2.1:9000"},
		Protocol:    Native,
		DialTimeout: 200 * time.Millisecond,
		DialContext: func(ctx context.Context, addr string) (net.Conn, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		},
	})
	require.NoError(t, err)
	defer conn.Close()

	done := make(chan error, 1)
	go func() {
		_, err := conn.ServerVersion()
		done <- err
	}()
	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("ServerVersion did not return: the dial was not bounded by DialTimeout")
	}
}
