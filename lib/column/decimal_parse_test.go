package column

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Issue #2227: the short forms of Decimal that the server accepts must parse to the same precision and scale.
func TestDecimalParseShortForms(t *testing.T) {
	cases := []struct {
		typ       Type
		precision int
		scale     int
	}{
		{typ: "Decimal(9, 2)", precision: 9, scale: 2},
		{typ: "Decimal(9)", precision: 9, scale: 0},
		{typ: "Decimal(18)", precision: 18, scale: 0},
		{typ: "Decimal(76)", precision: 76, scale: 0},
		{typ: "Decimal", precision: 10, scale: 0},
		{typ: "Decimal32(2)", precision: 9, scale: 2},
		{typ: "Decimal64(4)", precision: 18, scale: 4},
		{typ: "Decimal128(10)", precision: 38, scale: 10},
		{typ: "Decimal256(0)", precision: 76, scale: 0},
	}

	for _, c := range cases {
		t.Run(string(c.typ), func(t *testing.T) {
			col, err := Type(c.typ).Column("d", nil)
			require.NoError(t, err)

			decimalCol, ok := col.(*Decimal)
			require.True(t, ok, "expected *Decimal, got %T", col)
			assert.Equal(t, c.typ, decimalCol.Type())
			assert.Equal(t, c.precision, decimalCol.precision)
			assert.Equal(t, c.scale, decimalCol.scale)
		})
	}
}

func TestDecimalParseShortFormsInNestedTypes(t *testing.T) {
	for _, typ := range []Type{
		"Nullable(Decimal(9))",
		"Array(Decimal32(2))",
		"Map(String, Decimal)",
		"Tuple(a Decimal(18), b Decimal64(3))",
		"LowCardinality(Nullable(Decimal128(5)))",
	} {
		t.Run(string(typ), func(t *testing.T) {
			_, err := typ.Column("d", nil)
			require.NoError(t, err)
		})
	}
}

func TestDecimalParseInvalid(t *testing.T) {
	for _, typ := range []Type{
		"Decimal()",
		"Decimal(9, 2, 1)",
		"Decimal32",
		"Decimal32(9, 2)",
		"Decimal(x)",
		"Decimal32(10)",
		"Decimal16(2)",
	} {
		t.Run(string(typ), func(t *testing.T) {
			_, err := typ.Column("d", nil)
			require.Error(t, err)
		})
	}
}
