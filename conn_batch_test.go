package clickhouse

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

// https://github.com/ClickHouse/clickhouse-go/issues/2016
func TestBatchAppendRowsSourceStreamError(t *testing.T) {
	block := &proto.Block{ServerContext: &column.ServerContext{}}
	require.NoError(t, block.AddColumn("x", "Int64"))
	require.NoError(t, block.Append(int64(1)))

	streamErr := errors.New("mid-stream failure")
	stream := make(chan *proto.Block)
	errs := make(chan error, 1)
	// Same ordering as connect.query's processing goroutine on failure.
	errs <- streamErr
	close(stream)
	close(errs)

	src := &rows{block: block, stream: stream, errors: errs}

	var releasedWith error
	releaseCalls := 0
	b := &batch{
		ctx:   context.Background(),
		conn:  &connect{logger: newNoopLogger()},
		block: block,
		connRelease: func(_ *connect, err error) {
			releaseCalls++
			releasedWith = err
		},
	}

	err := b.Append(src)
	require.ErrorIs(t, err, streamErr)

	assert.Equal(t, 1, releaseCalls)
	assert.ErrorIs(t, releasedWith, streamErr, "connection must be released with the error so it is not reused")

	// Send marks the batch as sent, so it must run last.
	for _, tc := range []struct {
		name string
		call func() error
	}{
		{"Append", func() error { return b.Append(int64(2)) }},
		{"Flush", b.Flush},
		{"Send", b.Send},
	} {
		err := tc.call()
		assert.ErrorIs(t, err, ErrBatchInvalid, tc.name)
		assert.ErrorIs(t, err, streamErr, tc.name)
	}
	assert.Equal(t, 1, releaseCalls)
}

// https://github.com/ClickHouse/clickhouse-go/issues/2416
func TestBatchResetConnectionFailureReleasesConnAndKeepsReleased(t *testing.T) {
	writeErr := errors.New("write failed")
	newFailingConn := func() *connect {
		return newStdTestConnect(&scriptedNetConn{
			Conn: &mockNetConn{},
			writeFn: func([]byte) (int, error) {
				return 0, writeErr
			},
		})
	}

	block := proto.NewBlock()
	require.NoError(t, block.AddColumn("n", "UInt64"))
	require.NoError(t, block.Append(uint64(1)))

	var acquiredConns []*connect
	var releasedConns []*connect
	var releasedErr error

	b := &batch{
		ctx:      context.Background(),
		query:    "INSERT INTO t (n)",
		released: true,
		block:    block,
		connAcquire: func(context.Context) (*connect, error) {
			c := newFailingConn()
			acquiredConns = append(acquiredConns, c)
			return c, nil
		},
		connRelease: func(c *connect, err error) {
			releasedConns = append(releasedConns, c)
			releasedErr = err
		},
	}

	err := b.Flush()
	require.ErrorIs(t, err, writeErr)
	require.Len(t, acquiredConns, 1)
	require.Len(t, releasedConns, 1, "acquired connection must be released when resetConnection fails")
	assert.Same(t, acquiredConns[0], releasedConns[0])
	assert.ErrorIs(t, releasedErr, writeErr)
	assert.True(t, b.released, "batch must remain marked released so the next Flush retries resetConnection")
	assert.Equal(t, 1, b.Rows(), "buffered rows must be preserved on failed Flush")

	// A second Flush must re-enter resetConnection instead of writing to the failed connection.
	err = b.Flush()
	require.ErrorIs(t, err, writeErr)
	require.Len(t, acquiredConns, 2)
	require.Len(t, releasedConns, 2)
	assert.Same(t, acquiredConns[1], releasedConns[1])
	assert.True(t, b.released)
	assert.Equal(t, 1, b.Rows())
}
