package column

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestFixedStringAppendBytesOverflow verifies that a columnar Append of a
// [][]byte value longer than the FixedString size fails, like AppendRow and
// Append([]string) do, and does not cut the value.
func TestFixedStringAppendBytesOverflow(t *testing.T) {
	long := []byte("this is NOT the correct length.") // 31 bytes
	for _, tc := range []struct {
		name   string
		chType Type
		append func(col Interface) error
	}{
		{"AppendRow([]byte)", "FixedString(16)", func(col Interface) error { return col.AppendRow(long) }},
		{"Append([]string)", "FixedString(16)", func(col Interface) error { _, err := col.Append([]string{string(long)}); return err }},
		{"Append([][]byte)", "FixedString(16)", func(col Interface) error { _, err := col.Append([][]byte{long}); return err }},
		{"Nullable/Append([][]byte)", "Nullable(FixedString(16))", func(col Interface) error { _, err := col.Append([][]byte{long}); return err }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col, err := tc.chType.Column("x", &ServerContext{})
			require.NoError(t, err)
			err = tc.append(col)
			require.ErrorContains(t, err, "exceeds FixedString(16) capacity")
			require.Equal(t, 0, col.Rows())
		})
	}
}
