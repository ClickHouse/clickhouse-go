package column

import (
	"bytes"
	"testing"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
)

func encodeUInt8Column(t *testing.T, values ...uint8) []byte {
	t.Helper()
	col := &UInt8{}
	for _, v := range values {
		require.NoError(t, col.AppendRow(v))
	}
	var buf proto.Buffer
	col.Encode(&buf)
	return buf.Buf
}

func TestDynamicDecode_ListedUnsupportedAggregateFunctionZeroRun(t *testing.T) {
	const aggType = "AggregateFunction(sum, UInt64)"
	sc := &ServerContext{VersionMajor: 25, VersionMinor: 6}

	var buf proto.Buffer
	buf.PutUInt64(DynamicSerializationVersion)
	buf.PutUVarInt(2)
	buf.PutString(aggType)
	buf.PutString("UInt8")
	buf.PutUInt8(1) // discriminator: UInt8 at index 1
	buf.PutRaw(encodeUInt8Column(t, 42))

	dynCol, err := Type("Dynamic").Column("d", sc)
	require.NoError(t, err)
	col := dynCol.(*Dynamic)

	reader := proto.NewReader(bytes.NewReader(buf.Buf))
	require.NoError(t, col.ReadStatePrefix(reader))
	require.NoError(t, col.Decode(reader, 1))

	require.Equal(t, 1, col.Rows())
	var dyn chcol.Dynamic
	require.NoError(t, col.ScanRow(&dyn, 0))
	require.Equal(t, "UInt8", dyn.Type())
	require.Equal(t, uint8(42), dyn.Any())
}

func TestDynamicDeprecatedDecode_ListedUnsupportedAggregateFunctionZeroRun(t *testing.T) {
	const aggType = "AggregateFunction(sum, UInt64)"
	sc := &ServerContext{VersionMajor: 24, VersionMinor: 8}

	// Deprecated layout: listed types omit SharedVariant; reader re-adds and sorts.
	var buf proto.Buffer
	buf.PutUInt64(DynamicDeprecatedSerializationVersion)
	buf.PutUVarInt(32) // max_types
	buf.PutUVarInt(2)  // total types on wire
	buf.PutString(aggType)
	buf.PutString("UInt8")
	buf.PutUInt64(SupportedVariantSerializationVersion)
	buf.PutUInt8(2) // discriminator: UInt8 is index 2 after sort [AggregateFunction, SharedVariant, UInt8]
	buf.PutRaw(encodeUInt8Column(t, 42))

	dynCol, err := Type("Dynamic").Column("d", sc)
	require.NoError(t, err)
	col := dynCol.(*Dynamic)

	reader := proto.NewReader(bytes.NewReader(buf.Buf))
	require.NoError(t, col.ReadStatePrefix(reader))
	require.NoError(t, col.Decode(reader, 1))

	require.Equal(t, 1, col.Rows())
	var dyn chcol.Dynamic
	require.NoError(t, col.ScanRow(&dyn, 0))
	require.Equal(t, "UInt8", dyn.Type())
	require.Equal(t, uint8(42), dyn.Any())
}
