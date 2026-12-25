package column

import (
	"testing"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecimalPrecision76IsDecimal256(t *testing.T) {
	col, err := Type("Decimal(76, 2)").Column("d", nil)
	require.NoError(t, err)
	dec, ok := col.(*Decimal)
	require.True(t, ok)
	assert.IsType(t, &proto.ColDecimal256{}, dec.col)
}

func TestDecimalPrecisionAbove76IsUnsupported(t *testing.T) {
	for _, typ := range []Type{
		"Decimal(77, 2)",
		"Decimal(80, 2)",
		"Decimal(153, 2)",
		"Nullable(Decimal(80, 2))",
		"Array(Decimal(80, 2))",
		"Array(Nullable(Decimal(153, 0)))",
		"Map(String, Decimal(80, 2))",
		"Tuple(a Decimal(80, 2))",
	} {
		t.Run(string(typ), func(t *testing.T) {
			_, err := typ.Column("d", nil)
			var unsupported *UnsupportedColumnTypeError
			require.ErrorAs(t, err, &unsupported)
			assert.Contains(t, err.Error(), "Decimal(")
		})
	}
}
