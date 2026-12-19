package column

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTypeColumnSpaceBeforeParen checks that whitespace before "(" is ignored,
// matching ClickHouse, including inside nested type names.
func TestTypeColumnSpaceBeforeParen(t *testing.T) {
	sc := &ServerContext{}
	cases := []struct {
		name      string
		withSpace string
		compact   string
	}{
		{name: "time64", withSpace: "Time64 (6)", compact: "Time64(6)"},
		{name: "nullable time64", withSpace: "Nullable(Time64 (6))", compact: "Nullable(Time64(6))"},
		{name: "array", withSpace: "Array (Int8)", compact: "Array(Int8)"},
		{name: "decimal tab", withSpace: "Decimal\t(9, 2)", compact: "Decimal(9, 2)"},
		{name: "datetime newline", withSpace: "DateTime\n('UTC')", compact: "DateTime('UTC')"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want, err := Type(tc.compact).Column("v", sc)
			require.NoError(t, err)
			got, err := Type(tc.withSpace).Column("v", sc)
			require.NoError(t, err)

			assert.Equal(t, want.Type(), got.Type())
			assert.Equal(t, Type(tc.compact), got.Type())
			assert.Equal(t, "v", got.Name())
			assertSameParsedType(t, want, got)
		})
	}
}

func TestTypeColumnSpaceBeforeParenKeepsQuotedText(t *testing.T) {
	sc := &ServerContext{}
	// A "(" inside quotes is part of the value. Whitespace before it must stay.
	quoted := "Enum8('a (' = 1)"
	col, err := Type(quoted).Column("v", sc)
	require.NoError(t, err)
	assert.Equal(t, Type(quoted), col.Type())

	spaced, err := Type("Enum8 ('a' = 1)").Column("v", sc)
	require.NoError(t, err)
	plain, err := Type("Enum8('a' = 1)").Column("v", sc)
	require.NoError(t, err)
	assert.Equal(t, plain.Type(), spaced.Type())
	assert.Equal(t, Type("Enum8('a' = 1)"), spaced.Type())
}

// assertSameParsedType checks precision and nested column identity, not only the type string.
func assertSameParsedType(t *testing.T, want, got Interface) {
	t.Helper()
	switch w := want.(type) {
	case *Time64:
		g, ok := got.(*Time64)
		require.True(t, ok)
		wp, wok := w.Precision()
		gp, gok := g.Precision()
		assert.True(t, wok)
		assert.Equal(t, wok, gok)
		assert.Equal(t, wp, gp)
		assert.Equal(t, int64(6), gp)
	case *Decimal:
		g, ok := got.(*Decimal)
		require.True(t, ok)
		assert.Equal(t, w.Precision(), g.Precision())
		assert.Equal(t, w.Scale(), g.Scale())
		assert.Equal(t, int64(9), g.Precision())
		assert.Equal(t, int64(2), g.Scale())
	case *Nullable:
		g, ok := got.(*Nullable)
		require.True(t, ok)
		assertSameParsedType(t, w.Base(), g.Base())
	case *Array:
		g, ok := got.(*Array)
		require.True(t, ok)
		assert.Equal(t, w.Base().Type(), g.Base().Type())
	case *DateTime:
		_, ok := got.(*DateTime)
		require.True(t, ok)
	default:
		t.Fatalf("unexpected column type %T", want)
	}
}
