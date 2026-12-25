package column

import (
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The expected names are what the server returns for toTypeName(CAST(x, '<name>')).
func TestColumnTypeAliases(t *testing.T) {
	sc := &ServerContext{Timezone: time.UTC}
	tests := []struct {
		name     string
		expected string
	}{
		{"BIGINT", "Int64"},
		{"bigint", "Int64"},
		{"BIGINT SIGNED", "Int64"},
		{"bigint  signed", "Int64"},
		{"BIGINT UNSIGNED", "UInt64"},
		{"BIGINT(20) UNSIGNED", "UInt64"},
		{"INT(11)", "Int32"},
		{"tinyint(1)", "Int8"},
		{"SMALLINT UNSIGNED", "UInt16"},
		{"YEAR", "UInt16"},
		{"BIT(8)", "UInt64"},
		{"TEXT", "String"},
		{"VARCHAR(255)", "String"},
		{"nvarchar(10)", "String"},
		{"NATIONAL CHARACTER VARYING", "String"},
		{"DOUBLE PRECISION", "Float64"},
		{"double precision", "Float64"},
		{"DOUBLE(10, 2)", "Float64"},
		{"FLOAT(24)", "Float32"},
		{"REAL", "Float32"},
		{"INET4", "IPv4"},
		{"inet6", "IPv6"},
		{"bool", "Bool"},
		{"BOOLEAN", "Bool"},
		{"BINARY(4)", "FixedString(4)"},
		{"date", "Date"},
		{"DATE32", "Date32"},
		{"DATETIME", "DateTime"},
		{"DateTime32", "DateTime"},
		{"DateTime32('UTC')", "DateTime('UTC')"},
		{"datetime('Europe/Berlin')", "DateTime('Europe/Berlin')"},
		{"TIMESTAMP", "DateTime"},
		{"TIMESTAMP(3)", "DateTime64(3)"},
		{"datetime64(3)", "DateTime64(3)"},
		{"decimal(9, 2)", "Decimal(9, 2)"},
		{"DEC(9, 2)", "Decimal(9, 2)"},
		{"NUMERIC(18,4)", "Decimal(18,4)"},
		{"FIXED(9, 2)", "Decimal(9, 2)"},
		{"time", "Time"},
		{"TIME64(3)", "Time64(3)"},
		{"json", "JSON"},
		{"Nullable(BIGINT)", "Nullable(Int64)"},
		{"Array(TEXT)", "Array(String)"},
		{"Array(Nullable(VARCHAR(255)))", "Array(Nullable(String))"},
		{"Map(String, BIGINT)", "Map(String, Int64)"},
		{"LowCardinality(TEXT)", "LowCardinality(String)"},
		{"Tuple(a BIGINT, b TEXT)", "Tuple(a Int64, b String)"},
		{"Map(TEXT, Array(BIGINT))", "Map(String, Array(Int64))"},
		// Canonical names are unchanged.
		{"Int64", "Int64"},
		{"Boolean", "Bool"},
		{"DateTime('UTC')", "DateTime('UTC')"},
		{"Decimal(9, 2)", "Decimal(9, 2)"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			col, err := Type(tt.name).Column("x", sc)
			require.NoError(t, err)
			expected, err := Type(tt.expected).Column("x", sc)
			require.NoError(t, err)
			assert.Equal(t, expected.ScanType(), col.ScanType())
		})
	}
}

// A scalar alias takes the canonical name; wrappers keep the text they were given.
func TestColumnTypeAliasName(t *testing.T) {
	sc := &ServerContext{Timezone: time.UTC}
	for name, expected := range map[string]string{
		"BIGINT":              "Int64",
		"VARCHAR(255)":        "String",
		"BINARY(4)":           "FixedString(4)",
		"DateTime32('UTC')":   "DateTime('UTC')",
		"TIMESTAMP(3)":        "DateTime64(3)",
		"TIMESTAMP(3, 'UTC')": "DateTime64(3, 'UTC')",
		"DateTime(3)":         "DateTime64(3)",
		"DateTime(6, 'UTC')":  "DateTime64(6, 'UTC')",
		"DateTime(0)":         "DateTime",
		"TIMESTAMP(0)":        "DateTime",
		"DateTime(0, 'UTC')":  "DateTime('UTC')",
		"Time(3)":             "Time64(3)",
		"time(0)":             "Time",
		"TIME(6)":             "Time64(6)",
		"decimal(9, 2)":       "Decimal(9, 2)",
		"Nullable(BIGINT)":    "Nullable(Int64)",
	} {
		col, err := Type(name).Column("x", sc)
		require.NoError(t, err, name)
		assert.Equal(t, expected, string(col.Type()), name)
	}
}

func TestColumnTypeAliasesInJSONTypedPath(t *testing.T) {
	col, err := Type("JSON(a BIGINT, b TEXT)").Column("x", &ServerContext{Timezone: time.UTC})
	require.NoError(t, err)
	j := col.(*JSON)
	require.Len(t, j.typedColumns, 2)
	assert.Equal(t, Type("Int64"), j.typedColumns[0].Type())
	assert.Equal(t, Type("String"), j.typedColumns[1].Type())
}

// The server rejects these names, so the client does too.
func TestColumnTypeCaseSensitiveNames(t *testing.T) {
	for _, name := range []string{"int64", "string", "INT64", "uuid", "nullable(Int64)"} {
		t.Run(name, func(t *testing.T) {
			_, err := Type(name).Column("x", &ServerContext{})
			assert.Error(t, err)
		})
	}
}

func TestDynamicAppendWithWrappedTypeAlias(t *testing.T) {
	col, err := Type("Dynamic").Column("x", &ServerContext{Timezone: time.UTC})
	require.NoError(t, err)
	d := col.(*Dynamic)
	for _, typ := range []string{"Tuple(a BIGINT)", "Tuple(a Int64)", "Tuple(a BIGINT)"} {
		require.NoError(t, d.AppendRow(chcol.NewDynamicWithType([]any{int64(7)}, typ)))
	}
	require.Len(t, d.columns, 2) // SharedVariant and one Tuple
	assert.Equal(t, 3, d.Rows())
}

func TestDynamicAppendWithTypeAlias(t *testing.T) {
	col, err := Type("Dynamic").Column("x", &ServerContext{Timezone: time.UTC})
	require.NoError(t, err)
	d := col.(*Dynamic)
	for _, typ := range []string{"BIGINT", "bigint", "Int64"} {
		require.NoError(t, d.AppendRow(chcol.NewDynamicWithType(int64(7), typ)))
	}
	// All three rows go to one Int64 variant: a second Int64 variant would make
	// the server reject the block.
	n := 0
	for _, c := range d.columns {
		if c.Type() == "Int64" {
			n++
		}
	}
	assert.Equal(t, 1, n)
	assert.Equal(t, 3, d.Rows())
}

func TestCanonicalTypeString(t *testing.T) {
	for name, expected := range map[string]string{
		"Array(TEXT)":                                  "Array(String)",
		"Array(String)":                                "Array(String)",
		"Map(String,BIGINT)":                           "Map(String, Int64)",
		"Map(TEXT, Array(Nullable(BIGINT)))":           "Map(String, Array(Nullable(Int64)))",
		"LowCardinality(VARCHAR(10))":                  "LowCardinality(String)",
		"Tuple(a BIGINT, b TEXT)":                      "Tuple(a Int64, b String)",
		"Tuple(BIGINT, a DOUBLE PRECISION)":            "Tuple(Int64, a Float64)",
		"Tuple(`a b` INT UNSIGNED)":                    "Tuple(`a b` UInt32)",
		"Variant(TEXT, BIGINT)":                        "Variant(String, Int64)",
		"SimpleAggregateFunction(sum, BIGINT)":         "SimpleAggregateFunction(sum, Int64)",
		"JSON(max_dynamic_paths=10, a BIGINT, SKIP b)": "JSON(max_dynamic_paths=10, a Int64, SKIP b)",
		"Nested(a BIGINT, b TEXT)":                     "Array(Tuple(a Int64, b String))",
		"Array(Tuple(a Int64, b String))":              "Array(Tuple(a Int64, b String))",
		"Enum8('a,b' = 1, 'c' = 2)":                    "Enum8('a,b' = 1, 'c' = 2)",
		"DateTime64(3, 'UTC')":                         "DateTime64(3, 'UTC')",
	} {
		assert.Equal(t, expected, canonicalTypeString(name), name)
	}
}

func TestDynamicAppendWithWrappedTypeAliasSpellings(t *testing.T) {
	col, err := Type("Dynamic").Column("x", &ServerContext{Timezone: time.UTC})
	require.NoError(t, err)
	d := col.(*Dynamic)
	for _, typ := range []string{"Array(TEXT)", "Array(String)", "Array(VARCHAR(5))"} {
		require.NoError(t, d.AppendRow(chcol.NewDynamicWithType([]string{"a"}, typ)))
	}
	for _, typ := range []string{"Map(String, BIGINT)", "Map(TEXT,Int64)"} {
		require.NoError(t, d.AppendRow(chcol.NewDynamicWithType(map[string]int64{"a": 1}, typ)))
	}
	for _, typ := range []string{"Nested(a BIGINT)", "Nested(a Int64)"} {
		require.NoError(t, d.AppendRow(chcol.NewDynamicWithType([]map[string]any{{"a": int64(1)}}, typ)))
	}
	require.Len(t, d.columns, 4) // SharedVariant, one Array, one Map and one Nested
	assert.Equal(t, 7, d.Rows())
}
