package column

import (
	"bytes"
	"math/big"
	"strings"
	"testing"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

func TestDecimalStorageWidth(t *testing.T) {
	for typ, width := range map[Type]int{
		"Decimal(76, 0)":  32,
		"Decimal(77, 0)":  64,
		"Decimal(153, 0)": 64,
	} {
		t.Run(string(typ), func(t *testing.T) {
			col, err := typ.Column("d", nil)
			require.NoError(t, err)
			require.NoError(t, col.AppendRow(decimal.NewFromInt(1)))
			require.NoError(t, col.AppendRow(decimal.NewFromInt(-1)))
			var buf proto.Buffer
			col.Encode(&buf)
			want := make([]byte, width)
			want[0] = 1
			require.Equal(t, append(want, bytes.Repeat([]byte{0xff}, width)...), buf.Buf)
		})
	}
	_, err := Type("Decimal(154, 0)").Column("d", nil)
	require.Error(t, err)
}

func TestDecimal512RoundTrip(t *testing.T) {
	col, err := Type("Decimal(153, 2)").Column("d", nil)
	require.NoError(t, err)
	large := decimal.RequireFromString(strings.Repeat("9", 151) + ".99")
	values := []decimal.Decimal{large, large.Neg(), decimal.Zero, decimal.New(123, -2)}
	for _, v := range values {
		require.NoError(t, col.AppendRow(v))
	}
	var buf proto.Buffer
	col.Encode(&buf)
	col.Reset()
	require.Zero(t, col.Rows())
	require.NoError(t, col.Decode(proto.NewReader(bytes.NewReader(buf.Buf)), len(values)))
	for i, v := range values {
		var got decimal.Decimal
		require.NoError(t, col.ScanRow(&got, i))
		require.True(t, v.Equal(got))
		require.Equal(t, got, col.Row(i, false))
	}

	overflow := new(big.Int).Lsh(big.NewInt(1), 511)
	require.ErrorContains(t, col.AppendRow(decimal.NewFromBigInt(overflow, -2)), "overflows Decimal512")
	require.Equal(t, len(values), col.Rows())
}
