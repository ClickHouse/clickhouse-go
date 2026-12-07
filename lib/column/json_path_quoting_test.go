package column

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	btick     = "`"
	backslash = "\\"
)

// TestJSONQuotedTypedPaths covers a path written with quoted parts. ClickHouse
// reads the spellings below as one path each, so the column has to index them
// under that name; keeping the quoting or the escape in the path makes the entry
// miss the value and the insert fails with code 117.
func TestJSONQuotedTypedPaths(t *testing.T) {
	sc := &ServerContext{}

	for _, tt := range []struct {
		typeName string
		want     string
	}{
		{"JSON(" + btick + "a" + btick + "." + btick + "b" + btick + " Int64)", "a.b"},
		{"JSON(" + btick + "a" + btick + ".b Int64)", "a.b"},
		{"JSON(a." + btick + "b" + btick + " Int64)", "a.b"},
		// A doubled backtick stands for the backtick itself.
		{"JSON(" + btick + "a" + btick + btick + "b" + btick + ".c Int64)", "a" + btick + "b.c"},
		// A backslash escapes the character after it.
		{"JSON(" + btick + "a" + backslash + btick + "b" + btick + " Int64)", "a" + btick + "b"},
		{"JSON(" + btick + "a" + backslash + backslash + "c" + btick + " Int64)", "a" + backslash + "c"},
		// The server writes a control character as an escape, here as in a Tuple name.
		{"JSON(" + btick + "a" + backslash + "nb" + btick + " Int64)", "a\nb"},
		{"JSON(" + btick + "a" + backslash + "tb" + btick + " Int64)", "a\tb"},
		{"JSON(" + btick + "a" + backslash + "0b" + btick + " Int64)", "a\x00b"},
	} {
		col, err := (&JSON{name: "test"}).parse(Type(tt.typeName), sc)
		require.NoError(t, err, tt.typeName)
		assert.Equal(t, []string{tt.want}, col.typedPaths, tt.typeName)
	}
}

// TestJSONQuotedSkipPath checks the same spelling in a SKIP clause.
func TestJSONQuotedSkipPath(t *testing.T) {
	sc := &ServerContext{}

	col, err := (&JSON{name: "test"}).parse(Type("JSON(SKIP "+btick+"a"+btick+"."+btick+"b"+btick+", c Int64)"), sc)
	require.NoError(t, err)
	assert.Equal(t, []string{"a.b"}, col.skipPaths)
	assert.Equal(t, []string{"c"}, col.typedPaths)
}
