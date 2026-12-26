package column

import (
	"math/big"
	"testing"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecimal32OverflowReturnsError(t *testing.T) {
	col := &Decimal{}
	_, err := col.parse("Decimal(9, 2)")
	require.NoError(t, err)

	// max int32 is 2147483647; scaled by 10^2 the max representable value is ~21474836.47
	overflow, err := decimal.NewFromString("21474836.48")
	require.NoError(t, err)
	err = col.AppendRow(overflow)
	assert.ErrorContains(t, err, "overflow")
}

func TestDecimal64OverflowReturnsError(t *testing.T) {
	col := &Decimal{}
	_, err := col.parse("Decimal(18, 2)")
	require.NoError(t, err)

	// max int64 is 9223372036854775807; scaled by 10^2 the max representable value is ~92233720368547758.07
	overflow, err := decimal.NewFromString("92233720368547758.08")
	require.NoError(t, err)
	err = col.AppendRow(overflow)
	assert.ErrorContains(t, err, "overflow")
}

func TestDecimal128OverflowReturnsError(t *testing.T) {
	col := &Decimal{}
	_, err := col.parse("Decimal(38, 0)")
	require.NoError(t, err)

	// 2^127 exceeds Decimal128 signed range
	big2_127 := new(big.Int).Lsh(big.NewInt(1), 127)
	overflow := decimal.NewFromBigInt(big2_127, 0)
	err = col.AppendRow(overflow)
	assert.ErrorContains(t, err, "overflow")
}

func TestDecimal256OverflowReturnsError(t *testing.T) {
	col := &Decimal{}
	_, err := col.parse("Decimal(76, 0)")
	require.NoError(t, err)

	// 2^255 exceeds Decimal256 signed range
	big2_255 := new(big.Int).Lsh(big.NewInt(1), 255)
	overflow := decimal.NewFromBigInt(big2_255, 0)
	err = col.AppendRow(overflow)
	assert.ErrorContains(t, err, "overflow")
}

func TestBigIntOverflowReturnsError(t *testing.T) {
	col, err := Type("Int128").Column("value", nil)
	require.NoError(t, err)

	value := new(big.Int).Lsh(big.NewInt(1), 127)
	err = col.AppendRow(*value)
	assert.ErrorContains(t, err, "overflow")
}

func TestBigIntValidValuesNoError(t *testing.T) {
	col, err := Type("Int128").Column("value", nil)
	require.NoError(t, err)

	// 2^127 - 1 is the max valid Int128 value
	maxInt128 := new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 127), big.NewInt(1))
	err = col.AppendRow(*maxInt128)
	assert.NoError(t, err)

	// min valid Int128 value is -2^127
	minInt128 := new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 127))
	err = col.AppendRow(*minInt128)
	assert.NoError(t, err)
}

func TestBigIntNegativeOverflowReturnsError(t *testing.T) {
	col, err := Type("Int128").Column("value", nil)
	require.NoError(t, err)

	// -2^127 - 1 is below the minimum Int128 value (-2^127)
	minInt128 := new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 127))
	overflow := new(big.Int).Sub(minInt128, big.NewInt(1))
	err = col.AppendRow(*overflow)
	assert.ErrorContains(t, err, "overflow")
}

// A value with more digits than the precision must be refused even when it fits the
// storage integer: the server rejects it in INSERT ... VALUES.
func TestDecimalPrecisionOverflowReturnsError(t *testing.T) {
	tests := []struct {
		chType   Type
		maxValid string
		overflow string
	}{
		{"Decimal(9, 0)", "999999999", "1000000000"},
		{"Decimal(9, 2)", "9999999.99", "10000000"},
		{"Decimal(18, 4)", "99999999999999.9999", "100000000000000"},
		{"Decimal(38, 0)", "99999999999999999999999999999999999999", "100000000000000000000000000000000000000"},
		{"Decimal(76, 10)", "999999999999999999999999999999999999999999999999999999999999999999.9999999999", "1000000000000000000000000000000000000000000000000000000000000000000"},
	}

	for _, tt := range tests {
		t.Run(string(tt.chType), func(t *testing.T) {
			col := &Decimal{}
			_, err := col.parse(tt.chType)
			require.NoError(t, err)

			for _, s := range []string{tt.maxValid, "-" + tt.maxValid} {
				require.NoError(t, col.AppendRow(decimal.RequireFromString(s)), s)
			}

			for _, s := range []string{tt.overflow, "-" + tt.overflow} {
				assert.ErrorContains(t, col.AppendRow(decimal.RequireFromString(s)), "("+string(tt.chType)+"): more than", s)
			}

			assert.Equal(t, 2, col.Rows())
		})
	}
}
