package column

import "testing"

// The server accepts a comma that ends a type's argument list and drops it
// (ClickHouse/ClickHouse#59119), so a type name copied from DDL has to parse.
func TestColumnTrailingComma(t *testing.T) {
	for _, tc := range []struct{ name, want string }{
		{"Enum8('a' = 1,)", "Enum8('a' = 1)"},
		{"Enum8('a', 'b',)", "Enum8('a', 'b')"},
		{"Enum16('a' = 1000,)", "Enum16('a' = 1000)"},
		{"Array(Int8,)", "Array(Int8)"},
		{"Nullable(Int8,)", "Nullable(Int8)"},
		{"Map(String, Int8,)", "Map(String, Int8)"},
		{"LowCardinality(String,)", "LowCardinality(String)"},
		{"Decimal(9, 2,)", "Decimal(9, 2)"},
		{"FixedString(3,)", "FixedString(3)"},
		{"Time64(3,)", "Time64(3)"},
		{"DateTime('UTC',)", "DateTime('UTC')"},
		{"DateTime64(3,)", "DateTime64(3)"},
		{"DateTime64(3, 'UTC',)", "DateTime64(3, 'UTC')"},
		// Nested and quoted arguments: the comma inside the quotes is part of
		// the value and must survive.
		{"Array(Array(Int8,),)", "Array(Array(Int8))"},
		{"Map(String, Array(Int8,),)", "Map(String, Array(Int8))"},
		{"Enum8('a,', 'b',)", "Enum8('a,', 'b')"},
	} {
		col, err := Type(tc.name).Column("c", &ServerContext{})
		if err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		if got := string(col.Type()); got != tc.want {
			t.Errorf("%s: type = %s, want %s", tc.name, got, tc.want)
		}
	}
}
