package column

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
)

// A type name that the application writes may carry whitespace after "(" or before
// ")". The server reads such a name as the type without that whitespace, so the
// client has to accept it too (ClickHouse/clickhouse-go#2260).
func TestColumnTypeNameWithWhitespaceAroundParentheses(t *testing.T) {
	for _, tc := range []struct {
		name      string
		canonical string
	}{
		{name: "Nullable( Int8 )", canonical: "Nullable(Int8)"},
		{name: "Nullable(\tInt8\t)", canonical: "Nullable(Int8)"},
		{name: "Nullable(\nInt8\n)", canonical: "Nullable(Int8)"},
		{name: "Array(Int8 )", canonical: "Array(Int8)"},
		{name: "Array( Array( Int8 ) )", canonical: "Array(Array(Int8))"},
		{name: "LowCardinality( String )", canonical: "LowCardinality(String)"},
		{name: "FixedString( 4 )", canonical: "FixedString(4)"},
		{name: "DateTime( 'UTC' )", canonical: "DateTime('UTC')"},
		{name: "DateTime64( 3 )", canonical: "DateTime64(3)"},
		{name: "Time64(3 )", canonical: "Time64(3)"},
		{name: "Map(String, Nullable(Int8 ))", canonical: "Map(String, Nullable(Int8))"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc := &ServerContext{}
			expected, err := Type(tc.canonical).Column("col", sc)
			require.NoError(t, err, "canonical name %q must parse", tc.canonical)

			got, err := Type(tc.name).Column("col", sc)
			require.NoError(t, err, "name %q must parse like the server does", tc.name)
			require.Equal(t, expected.Type(), got.Type(), "name %q must give the canonical type", tc.name)
		})
	}
}

// A Dynamic column keys its inner columns by type name. A spaced type name must
// resolve to the same key as the type it parses to, or each append adds a column
// again and the dynamic type list grows duplicates.
func TestDynamicColumnReusesAColumnForARepeatedSpacedTypeName(t *testing.T) {
	sc := &ServerContext{}
	col, err := Type("Dynamic").Column("d", sc)
	require.NoError(t, err)

	dynamic, ok := col.(*Dynamic)
	require.True(t, ok)

	for i := 0; i < 2; i++ {
		value := chcol.NewDynamicWithType([]int8{1, 2}, "Array(Int8 )")
		require.NoError(t, dynamic.AppendRow(&value), "append %d", i)
	}

	// The column holds the shared variant type first, then one column per type name.
	require.Len(t, dynamic.columns, 2, "the repeated type name must reuse its column")
	require.Equal(t, []int{1, 1}, dynamic.discriminators, "both rows must point at that column")
}
