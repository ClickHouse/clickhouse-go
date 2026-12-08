package column

import (
	"testing"

	"github.com/stretchr/testify/require"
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
