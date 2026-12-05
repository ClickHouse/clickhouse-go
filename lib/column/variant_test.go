package column

import (
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestColVariant_parse(t *testing.T) {
	const escapedTuple = "Tuple(\"c\\\"d\" String, `a\\\\` Int64, `b\\\\\\`` Int8, `a\"b` UInt8, \"c`d\" String)"
	const formattedTuple = "Tuple(\n    `a b`\tInt8,\n    \"c d\"String)"
	const controlTuple = "Tuple(`a\\tb` Int64, `c\\nd` String, `e\\rf\\0g\\bh\\fi` UInt8)"
	cases := []struct {
		typ           Type
		expectedTypes []Type
	}{
		{typ: "Variant(Int64)", expectedTypes: []Type{"Int64"}},
		{typ: "Variant(Int64, String)", expectedTypes: []Type{"Int64", "String"}},
		{typ: "Variant(Array(String), Int64, String)", expectedTypes: []Type{"Array(String)", "Int64", "String"}},
		{typ: "Variant(Array(Map(String, String)), Map(String, Int64))", expectedTypes: []Type{"Array(Map(String, String))", "Map(String, Int64)"}},
		{typ: "Variant(Array(Map(String, Tuple(a String, b Int64))), Map(String, Int64))", expectedTypes: []Type{"Array(Map(String, Tuple(a String, b Int64)))", "Map(String, Int64)"}},
		// Issue #2073: quoted delimiters must not hide or split Variant members.
		{typ: "Variant(Tuple(`z)` Int8), String)", expectedTypes: []Type{"Tuple(`z)` Int8)", "String"}},
		{typ: "Variant(Tuple(\"x(y\" Int8), String)", expectedTypes: []Type{"Tuple(\"x(y\" Int8)", "String"}},
		{typ: "Variant(Tuple(`a, b` Int8, `c\\` d` String), String)", expectedTypes: []Type{"Tuple(`a, b` Int8, `c\\` d` String)", "String"}},
		{typ: "Variant(Enum8('x)y' = 1, 'z' = 2), String)", expectedTypes: []Type{"Enum8('x)y' = 1, 'z' = 2)", "String"}},
		{typ: Type("Variant(" + escapedTuple + ", UInt64)"), expectedTypes: []Type{escapedTuple, "UInt64"}},
		{typ: Type("Variant(\n\t" + formattedTuple + ",\n\tUInt64)"), expectedTypes: []Type{formattedTuple, "UInt64"}},
		{typ: Type("Variant(" + controlTuple + ", UInt64)"), expectedTypes: []Type{controlTuple, "UInt64"}},
		{typ: "Variant(Array(Tuple(`a, b` Int8, `z)` String)), UInt64)", expectedTypes: []Type{"Array(Tuple(`a, b` Int8, `z)` String))", "UInt64"}},
		{typ: "Variant(Map(String, Tuple(`x(y` Int8, `c\\` d` String)), UInt64)", expectedTypes: []Type{"Map(String, Tuple(`x(y` Int8, `c\\` d` String))", "UInt64"}},
	}

	for i, c := range cases {
		t.Run(string(c.typ), func(t *testing.T) {
			col, err := (&Variant{name: "vt"}).parse(c.typ, nil)
			require.NoError(t, err, "case index %d failed to parse Variant column", i)

			require.Equal(t, "vt", col.Name())
			require.Equal(t, c.typ, col.chType)
			require.Equal(t, len(c.expectedTypes), len(col.columns))
			require.Equal(t, len(c.expectedTypes), len(col.columnTypeIndex))

			for j, subCol := range col.columns {
				expectedType := c.expectedTypes[j]
				actualType := subCol.Type()
				assert.Equal(t, expectedType, actualType, "case index %d Variant type index %d column type does not match", i, j)

				expectedColumnTypeIndex := uint8(j)
				actualColumnTypeIndex := col.columnTypeIndex[string(actualType)]
				assert.Equal(t, expectedColumnTypeIndex, actualColumnTypeIndex, "case index %d Variant type index %d columnTypeIndex does not match", i, j)
			}
		})
	}
}

func TestColVariant_parse_invalid(t *testing.T) {
	cases := []Type{
		"",
		"Variant",
		"Variant(Array(Map(String)), Map(String, Int64))",
		"Variant(Array(Tuple(String, b Int64)), Map(String, Int64), FakeType)",
	}

	for i, typeName := range cases {
		_, err := (&Variant{name: "vt"}).parse(typeName, nil)
		require.Error(t, err, "expected error for case index %d (\"%s\"), but received nil", i, typeName)
	}
}

func TestColVariant_addColumn(t *testing.T) {
	col := Variant{columnTypeIndex: make(map[string]uint8, 1)}

	col.addColumn(&Int64{})

	require.Equal(t, 1, len(col.columns))
	require.Equal(t, 1, len(col.columnTypeIndex))
	require.Equal(t, Type("Int64"), col.columns[0].Type())
	require.Equal(t, uint8(0), col.columnTypeIndex["Int64"])
}

func TestColVariant_appendDiscriminatorRow(t *testing.T) {
	col := Variant{}
	var discriminator uint8 = 8

	col.appendDiscriminatorRow(discriminator)

	require.Equal(t, 1, len(col.discriminators))
	require.Equal(t, discriminator, col.discriminators[0])
}

func TestColVariant_appendNullRow(t *testing.T) {
	col := Variant{}

	col.appendNullRow()

	require.Equal(t, 1, len(col.discriminators))
	require.Equal(t, VariantNullDiscriminator, col.discriminators[0])
}

func TestColVariant_AppendRow_typeHintSpelling(t *testing.T) {
	const columnType = "Variant(Decimal(9, 2), Map(String, UInt64), Tuple(a String, b UInt8), String)"

	cases := []struct {
		hint          string
		expectedIndex uint8
	}{
		{"Decimal(9, 2)", 0},
		{"Decimal(9,2)", 0},
		{"Map(String,UInt64)", 1},
		{"Tuple(a String,b UInt8)", 2},
		{"Tuple(\n    a String,\n    b UInt8\n)", 2},
		{"String", 3},
	}

	for _, c := range cases {
		t.Run(c.hint, func(t *testing.T) {
			col, err := (&Variant{name: "v"}).parse(columnType, nil)
			require.NoError(t, err)

			value := any("x")
			switch c.expectedIndex {
			case 0:
				value = decimal.New(125, -2)
			case 1:
				value = map[string]uint64{"a": 1}
			case 2:
				value = []any{"x", uint8(1)}
			}
			require.NoError(t, col.AppendRow(chcol.NewVariantWithType(value, c.hint)))
			require.Equal(t, []uint8{c.expectedIndex}, col.discriminators)
			require.Equal(t, 1, col.columns[c.expectedIndex].Rows())
			require.Len(t, col.columns, 4)
		})
	}

	col, err := (&Variant{name: "v"}).parse(columnType, nil)
	require.NoError(t, err)
	err = col.AppendRow(chcol.NewVariantWithType(decimal.New(1, 0), "Decimal(9, 3)"))
	require.ErrorContains(t, err, "type not present in variant")
}

func TestColDynamic_AppendRow_typeHintSpelling(t *testing.T) {
	col, err := (&Dynamic{name: "d"}).parse("Dynamic", &ServerContext{VersionMajor: 25, VersionMinor: 6})
	require.NoError(t, err)

	require.NoError(t, col.AppendRow(chcol.NewDynamicWithType(decimal.New(125, -2), "Decimal(9, 2)")))
	require.NoError(t, col.AppendRow(chcol.NewDynamicWithType(decimal.New(250, -2), "Decimal(9,2)")))

	// one type, however it is written, so the block header names it once
	require.Equal(t, 1, col.totalTypes)
	require.Len(t, col.columns, 1)
	require.Equal(t, []int{0, 0}, col.discriminators)
}

func TestSameTypeName_whitespace(t *testing.T) {
	equal := [][2]string{
		{"Tuple(`a`String)", "Tuple(`a` String)"},
		{`Tuple("a b"String, c Int8)`, `Tuple("a b" String,c Int8)`},
		{"Enum8('x' = 1, 'y' = 2)", "Enum8('x'=1,'y'=2)"},
		{"Enum8('x'= 1)", "Enum8('x' =1)"},
		{"Enum8(\n 'x'\t=\n1\n)", "Enum8('x'=1)"},
		{"Tuple(a  String)", "Tuple(a\nString)"},
	}
	for _, c := range equal {
		assert.True(t, sameTypeName(c[0], c[1]), "%q == %q", c[0], c[1])
	}
	different := [][2]string{
		{"Tuple(a String)", "Tuple(aString)"},
		{"Tuple(a String)", "Tuple(a Int8)"},
		{"Enum8('x' = 1)", "Enum8('x' = 2)"},
		{"Enum8('x' = 1)", "Enum8('y' = 1)"},
		{"Tuple(`a b` String)", "Tuple(`ab` String)"},
		{"Enum8('x y' = 1)", "Enum8('x  y' = 1)"},
	}
	for _, c := range different {
		assert.False(t, sameTypeName(c[0], c[1]), "%q != %q", c[0], c[1])
	}
}
