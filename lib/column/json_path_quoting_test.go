package column

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	btick     = "\x60"
	backslash = "\\"
)

// TestJSONQuotedTypedPaths covers a path written with quoted parts. ClickHouse
// reads the spellings below as one path each, so the column has to index them
// under that name; keeping the inner quoting characters makes the path miss the
// entry of the value and the insert fails with code 117.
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
		// A backslash escapes the next character, which keeps it out of the path.
		{"JSON(" + btick + "a" + backslash + btick + "b" + btick + " Int64)", "a" + btick + "b"},
		{"JSON(" + btick + "a" + backslash + backslash + "c" + btick + " Int64)", "a" + backslash + "c"},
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
