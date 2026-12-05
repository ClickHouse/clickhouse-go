package column

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The server reads Time(P) and DateTime(P[, 'tz']) as Time64(P) and
// DateTime64(P[, 'tz']) when P > 0, and as the plain types when P = 0.
// See ClickHouse/clickhouse-go#2220.
func TestTimeDateTimePrecisionAlias(t *testing.T) {
	tests := []struct {
		typeName string
		expected Type
	}{
		{"Time(0)", "Time"},
		{"Time(1)", "Time64(1)"},
		{"Time(6)", "Time64(6)"},
		{"Nullable(Time(3))", "Nullable(Time64(3))"},
		{"Array(Time(6))", "Array(Time64(6))"},
		{"DateTime(0)", "DateTime"},
		{"DateTime(3)", "DateTime64(3)"},
		{"DateTime(3, 'UTC')", "DateTime64(3, 'UTC')"},
		{"Nullable(DateTime(3))", "Nullable(DateTime64(3))"},
		{"Array(DateTime(3, 'UTC'))", "Array(DateTime64(3, 'UTC'))"},
	}
	for _, tt := range tests {
		t.Run(tt.typeName, func(t *testing.T) {
			col, err := Type(tt.typeName).Column("test", &ServerContext{})
			require.NoError(t, err)
			assert.Equal(t, tt.expected, col.Type())
		})
	}
}

func TestTimeDateTimePrecisionAliasTimezone(t *testing.T) {
	col, err := Type("DateTime(3, 'UTC')").Column("test", &ServerContext{})
	require.NoError(t, err)
	dt64, ok := col.(*DateTime64)
	require.True(t, ok)
	assert.Equal(t, "UTC", dt64.timezone.String())

	col, err = Type("DateTime(0, 'UTC')").Column("test", &ServerContext{})
	require.NoError(t, err)
	dt, ok := col.(*DateTime)
	require.True(t, ok)
	assert.Equal(t, "UTC", dt.col.Location.String())
}

// The rewrite only applies to a complete Time(...)/DateTime(...) type name;
// strings with trailing text or unbalanced parens are left alone so sibling
// arguments are never dropped (see #2224 review).
func TestAliasRewriteCompleteTypeNameOnly(t *testing.T) {
	for _, s := range []string{
		"Time(1) String",
		"Time(1), UInt8",
		"DateTime(3, 'UTC') tail",
		"Time(1",
	} {
		t.Run(s, func(t *testing.T) {
			alias, _ := aliasWithPrecision(Type(s))
			assert.Equal(t, Type(s), alias)
		})
	}
}

func TestSplitTypeArgs(t *testing.T) {
	name, params, ok := splitTypeArgs("SimpleAggregateFunction(anyLast, Time(1))")
	assert.True(t, ok)
	assert.Equal(t, "SimpleAggregateFunction", name)
	assert.Equal(t, "anyLast, Time(1)", params)
	_, _, ok = splitTypeArgs("Nullable(Time(1)), UInt8")
	assert.False(t, ok)
	_, _, ok = splitTypeArgs("Time(1")
	assert.False(t, ok)
}

// Only the alias-rewritten names are substituted inside Array; geometry and
// Nested arrays keep the name the caller supplied (see #2224 review).
func TestArrayTypeKeepsStoredName(t *testing.T) {
	tests := []struct {
		typeName string
		expected Type
	}{
		{"Array(Time(6))", "Array(Time64(6))"},
		{"Array(Time(0))", "Array(Time)"},
		{"Array(DateTime(3, 'UTC'))", "Array(DateTime64(3, 'UTC'))"},
		{"Array(Nullable(Time(1)))", "Array(Nullable(Time64(1)))"},
		{"Array(LowCardinality(Nullable(DateTime(3, 'UTC'))))", "Array(LowCardinality(Nullable(DateTime64(3, 'UTC'))))"},
		{"Array(SimpleAggregateFunction(sum, Time(1)))", "Array(SimpleAggregateFunction(sum, Time64(1)))"},
		{"Array(Map(Time(1), UInt8))", "Array(Map(Time64(1), UInt8))"},
		{"Array(SimpleAggregateFunction(anyLast, Map(Time(1), UInt8)))", "Array(SimpleAggregateFunction(anyLast, Map(Time64(1), UInt8)))"},
		{"Array(SimpleAggregateFunction(anyLast, String))", "Array(SimpleAggregateFunction(anyLast, String))"},
		{"Array(Nullable(String))", "Array(Nullable(String))"},
		{"Array(Ring)", "Array(Ring)"},
		{"Array(Polygon)", "Array(Polygon)"},
		{"Array(LineString)", "Array(LineString)"},
		{"Array(MultiPolygon)", "Array(MultiPolygon)"},
		{"Array(Nested(a UInt8))", "Array(Nested(a UInt8))"},
	}
	for _, tt := range tests {
		t.Run(tt.typeName, func(t *testing.T) {
			col, err := Type(tt.typeName).Column("test", &ServerContext{})
			require.NoError(t, err)
			assert.Equal(t, tt.expected, col.Type())
		})
	}
}
