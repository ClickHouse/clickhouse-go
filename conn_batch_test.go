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

// https://github.com/ClickHouse/clickhouse-go/issues/2418
func TestBatchAppendStructAfterFailedAcquire(t *testing.T) {
	type row struct {
		N uint64 `ch:"n"`
	}

	block := &proto.Block{ServerContext: &column.ServerContext{}}
	require.NoError(t, block.AddColumn("n", "UInt64"))

	acquireErr := errors.New("acquire conn timeout")
	initialConn := &connect{structMap: &structMap{}, logger: newNoopLogger()}
	b := &batch{
		ctx:       context.Background(),
		conn:      initialConn,
		structMap: initialConn.structMap,
		logger:    initialConn.logger,
		released:  true,
		block:     block,
		connAcquire: func(context.Context) (*connect, error) {
			return nil, acquireErr
		},
		connRelease: func(*connect, error) {},
	}

	require.NoError(t, b.AppendStruct(&row{N: 1}))
	require.ErrorIs(t, b.Flush(), acquireErr)
	assert.Equal(t, 1, b.Rows())
	assert.NotNil(t, b.conn)

	// AppendStruct must not panic after a failed connAcquire.
	require.NoError(t, b.AppendStruct(&row{N: 2}))
	assert.Equal(t, 2, b.Rows())

	// Also verify AppendStruct works even when b.conn is nil.
	b.conn = nil
	require.NoError(t, b.AppendStruct(&row{N: 3}))
	assert.Equal(t, 3, b.Rows())
}

func TestBatchAppendRowsAfterFailedAcquire(t *testing.T) {
	block := &proto.Block{ServerContext: &column.ServerContext{}}
	require.NoError(t, block.AddColumn("n", "UInt64"))
	require.NoError(t, block.Append(uint64(1)))

	stream := make(chan *proto.Block)
	close(stream)
	errs := make(chan error)
	close(errs)

	src := &rows{block: block, stream: stream, errors: errs}

	b := &batch{
		ctx:         context.Background(),
		conn:        nil,
		logger:      newNoopLogger(),
		released:    true,
		block:       &proto.Block{ServerContext: &column.ServerContext{}},
		connRelease: func(*connect, error) {},
	}

	require.NoError(t, b.Append(src))
	assert.Equal(t, 1, b.Rows())
}
