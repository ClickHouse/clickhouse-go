package clickhouse

import (
	"database/sql"
	"errors"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

func TestReadWithEmptyBlock(t *testing.T) {
	blockInitFunc := func() *proto.Block {
		retVal := &proto.Block{
			Packet:        0,
			Columns:       nil,
			ServerContext: &column.ServerContext{},
		}
		retVal.AddColumn("col1", ("Int64"))
		retVal.AddColumn("col2", ("String"))
		return retVal
	}

	testCases := map[string]struct {
		actual   func() rows
		expected int
	}{
		"none empty": {
			func() rows {
				firstBlock := blockInitFunc()
				firstBlock.Append(int64(0), strconv.Itoa(0))
				blockChan := make(chan *proto.Block)
				go func() {
					for i := 1; i < 10; i++ {
						block := blockInitFunc()
						block.Append(int64(i), strconv.Itoa(i))
						blockChan <- block
					}
					close(blockChan)
				}()
				return rows{
					err:       nil,
					row:       0,
					block:     firstBlock,
					totals:    nil,
					errors:    nil,
					stream:    blockChan,
					columns:   nil,
					structMap: nil,
				}
			},
			10,
		},
		"all empty": {
			func() rows {
				firstBlock := blockInitFunc()
				blockChan := make(chan *proto.Block)
				go func() {
					for i := 1; i < 10; i++ {
						block := blockInitFunc()
						blockChan <- block
					}
					close(blockChan)
				}()
				return rows{
					err:       nil,
					row:       0,
					block:     firstBlock,
					totals:    nil,
					errors:    nil,
					stream:    blockChan,
					columns:   nil,
					structMap: nil,
				}
			},
			0,
		},
		"some empty": {
			func() rows {
				firstBlock := blockInitFunc()
				blockChan := make(chan *proto.Block)
				go func() {
					for i := 1; i < 10; i++ {
						block := blockInitFunc()
						if i%2 == 0 {
							block.Append(int64(i), strconv.Itoa(i))
						}
						blockChan <- block
					}
					close(blockChan)
				}()
				return rows{
					err:       nil,
					row:       0,
					block:     firstBlock,
					totals:    nil,
					errors:    nil,
					stream:    blockChan,
					columns:   nil,
					structMap: nil,
				}
			},
			4,
		},
	}

	for name, testCase := range testCases {
		t.Run(name, func(t *testing.T) {
			actual := testCase.actual()

			rowCnt := 0
			for actual.Next() {
				rowCnt++
			}
			assert.Equal(t, testCase.expected, rowCnt)
		})
	}
}

func newTestRow(t *testing.T, hasRow bool, streamErr error) *row {
	t.Helper()
	block := &proto.Block{ServerContext: &column.ServerContext{}}
	require.NoError(t, block.AddColumn("col1", "Int64"))
	if hasRow {
		require.NoError(t, block.Append(int64(42)))
	}
	stream := make(chan *proto.Block, 1)
	if hasRow {
		stream <- proto.NewBlock()
	}
	close(stream)
	errCh := make(chan error, 1)
	if streamErr != nil {
		errCh <- streamErr
	}
	close(errCh)
	return &row{rows: &rows{block: block, stream: stream, errors: errCh, columns: block.ColumnsNames(), structMap: &structMap{}}}
}

type panickingScanner struct{}

func (panickingScanner) Scan(any) error { panic("scanner boom") }

func TestRowScan(t *testing.T) {
	type rowDest struct {
		Col1 int64 `ch:"col1"`
	}
	streamErr := errors.New("stream broken")
	queryErr := errors.New("query failed")

	assertClosed := func(t *testing.T, r *row) {
		t.Helper()
		assert.True(t, r.rows.closed)
		assert.Empty(t, r.rows.stream)
		assert.Empty(t, r.rows.errors)
	}

	t.Run("query error", func(t *testing.T) {
		var id int64
		require.ErrorIs(t, (&row{err: queryErr}).Scan(&id), queryErr)
	})
	t.Run("empty result returns ErrNoRows", func(t *testing.T) {
		r := newTestRow(t, false, nil)
		var id int64
		require.ErrorIs(t, r.Scan(&id), sql.ErrNoRows)
		assertClosed(t, r)
	})
	t.Run("stream error during Next", func(t *testing.T) {
		r := newTestRow(t, false, streamErr)
		var id int64
		assert.Equal(t, streamErr, r.Scan(&id))
		assertClosed(t, r)
	})
	t.Run("Scan error closes rows", func(t *testing.T) {
		r := newTestRow(t, true, nil)
		require.IsType(t, &OpError{}, r.Scan())
		assertClosed(t, r)
	})
	t.Run("Scan joins close error", func(t *testing.T) {
		r := newTestRow(t, true, streamErr)
		err := r.Scan()
		var opErr *OpError
		require.ErrorAs(t, err, &opErr)
		require.ErrorIs(t, err, streamErr)
		assertClosed(t, r)
	})
	t.Run("Scan success", func(t *testing.T) {
		r := newTestRow(t, true, nil)
		var id int64
		require.NoError(t, r.Scan(&id))
		assert.Equal(t, int64(42), id)
		assertClosed(t, r)
	})
	t.Run("Scan surfaces trailing close error", func(t *testing.T) {
		r := newTestRow(t, true, streamErr)
		var id int64
		require.Equal(t, streamErr, r.Scan(&id))
		assertClosed(t, r)
	})
	t.Run("ScanStruct error closes rows", func(t *testing.T) {
		r := newTestRow(t, true, nil)
		var bad int
		require.IsType(t, &OpError{}, r.ScanStruct(&bad))
		assertClosed(t, r)
	})
	t.Run("ScanStruct success", func(t *testing.T) {
		r := newTestRow(t, true, nil)
		var dest rowDest
		require.NoError(t, r.ScanStruct(&dest))
		assert.Equal(t, rowDest{Col1: 42}, dest)
		assertClosed(t, r)
	})
	t.Run("Scan panic closes rows", func(t *testing.T) {
		r := newTestRow(t, true, nil)
		assert.Panics(t, func() {
			if err := r.Scan(panickingScanner{}); err != nil {
				t.Errorf("unexpected error before panic: %v", err)
			}
		})
		assertClosed(t, r)
	})
}
