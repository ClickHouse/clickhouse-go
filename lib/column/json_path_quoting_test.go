package column

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestJSONQuotedTypedPaths covers a path written with quoted parts. ClickHouse
// reads `a`.`b`, `a`.b and a.`b` as the single path a.b, so the
// column has to index it under that name; keeping the inner backticks makes the
// path miss the a.b entry of the value and the insert fails with code 117.
func TestJSONQuotedTypedPaths(t *testing.T) {
	sc := &ServerContext{}

	for _, typeName := range []string{
		"JSON(`a`.`b` Int64)",
		"JSON(`a`.b Int64)",
		"JSON(a.`b` Int64)",
	} {
		col, err := (&JSON{name: "test"}).parse(Type(typeName), sc)
		require.NoError(t, err, typeName)
		assert.Equal(t, []string{"a.b"}, col.typedPaths, typeName)
	}

	col, err := (&JSON{name: "test"}).parse(Type("JSON(SKIP `a`.`b`, c Int64)"), sc)
	require.NoError(t, err)
	assert.Equal(t, []string{"a.b"}, col.skipPaths)
}

// TestJSONQuotedPathEscapedBacktick keeps a doubled backtick inside a quoted
// part, which is how an identifier whose name contains a backtick is written.
func TestJSONQuotedPathEscapedBacktick(t *testing.T) {
	sc := &ServerContext{}
	col, err := (&JSON{name: "test"}).parse(Type("JSON(`a``b`.c Int64)"), sc)
	require.NoError(t, err)
	assert.Equal(t, []string{"a`b.c"}, col.typedPaths)
}
