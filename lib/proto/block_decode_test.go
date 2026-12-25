package proto

import (
	"bytes"
	"encoding/binary"
	"math"
	"runtime"
	"testing"

	chproto "github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/require"
)

// blockHeader returns a Native block header with the given column and row
// counts, at a revision with block info and custom serialization flags.
func blockHeader(numCols, numRows uint64) []byte {
	b := []byte{1, 0, 2, 0xff, 0xff, 0xff, 0xff, 0} // block info
	b = binary.AppendUvarint(b, numCols)
	return binary.AppendUvarint(b, numRows)
}

// TestBlockDecodeUntrustedColumnCount checks that a column count from the
// stream does not size an allocation: a block that declares many columns and
// then ends fails, without reserving memory for the count (#2216). The counts
// up to maxBlockColumns pass the column limit and reach the capped
// allocations, where reserving the count would take more than 8 MiB; the
// larger counts check the limit itself.
func TestBlockDecodeUntrustedColumnCount(t *testing.T) {
	for _, numCols := range []uint64{1 << 19, maxBlockColumns, 1 << 22, 1 << 40, 1 << 62, math.MaxInt64 + 1, math.MaxUint64} {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		var block Block
		err := block.Decode(chproto.NewReader(bytes.NewReader(blockHeader(numCols, 1))), DBMS_MIN_REVISION_WITH_CUSTOM_SERIALIZATION)
		runtime.ReadMemStats(&after)
		require.Error(t, err, numCols)
		if numCols <= maxBlockColumns {
			// The block ends where the first column should start.
			require.NotContains(t, err.Error(), "suspiciously many", numCols)
		}
		require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(1<<20), "count %d", numCols)
	}
}

// TestBlockDecodeColumnCountLimit checks the column limit of the server's own
// Native reader, and that a block with more columns than the capacity reserved
// up front is still read in full.
func TestBlockDecodeColumnCountLimit(t *testing.T) {
	var block Block
	err := block.Decode(chproto.NewReader(bytes.NewReader(blockHeader(maxBlockColumns+1, 1))), DBMS_MIN_REVISION_WITH_CUSTOM_SERIALIZATION)
	require.ErrorContains(t, err, "suspiciously many")

	const n = maxBlockColumnsAllocHint + 3
	payload := blockHeader(n, 0)
	for i := 0; i < n; i++ {
		name := []byte{'c', byte('a' + i%26), byte('a' + i/26%26), byte('a' + i/676%26)}
		payload = binary.AppendUvarint(payload, uint64(len(name)))
		payload = append(payload, name...)
		payload = binary.AppendUvarint(payload, uint64(len("UInt8")))
		payload = append(payload, "UInt8"...)
		payload = append(payload, 0) // no custom serialization
	}
	block = Block{}
	require.NoError(t, block.Decode(chproto.NewReader(bytes.NewReader(payload)), DBMS_MIN_REVISION_WITH_CUSTOM_SERIALIZATION))
	require.Len(t, block.Columns, n)
	require.Len(t, block.ColumnsNames(), n)
	require.Equal(t, "cbaa", block.ColumnsNames()[1])
}
