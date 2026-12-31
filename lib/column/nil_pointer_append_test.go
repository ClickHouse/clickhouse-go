package column

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Regression test for https://github.com/ClickHouse/clickhouse-go/issues/2161:
// appending a nil pointer of these types must not panic. It gives the zero
// value in T and NULL in Nullable(T), like a nil *string does.
func TestAppendRowNilPointer(t *testing.T) {
	tests := []struct {
		chType string
		value  any
	}{
		{"String", (*[]byte)(nil)},
		{"String", (*json.RawMessage)(nil)},
		{"String", (*sql.NullString)(nil)},
		{"Int16", (*sql.NullInt16)(nil)},
		{"Int32", (*sql.NullInt32)(nil)},
		{"Int64", (*sql.NullInt64)(nil)},
		{"Int64", (*time.Duration)(nil)},
		{"Float64", (*sql.NullFloat64)(nil)},
		{"Date", (*sql.NullTime)(nil)},
		{"Date32", (*sql.NullTime)(nil)},
		{"DateTime", (*sql.NullTime)(nil)},
		{"DateTime64(3)", (*sql.NullTime)(nil)},
	}
	for _, tt := range tests {
		t.Run(tt.chType+"/"+typeName(tt.value), func(t *testing.T) {
			col, err := Type(tt.chType).Column("v", &ServerContext{})
			require.NoError(t, err)
			require.NotPanics(t, func() { require.NoError(t, col.AppendRow(tt.value)) })
			require.Equal(t, 1, col.Rows())

			nullable, err := Type("Nullable("+tt.chType+")").Column("v", &ServerContext{})
			require.NoError(t, err)
			require.NotPanics(t, func() { require.NoError(t, nullable.AppendRow(tt.value)) })
			require.Equal(t, 1, nullable.Rows())
			assert.Nil(t, nullable.Row(0, true))
		})
	}
}

func TestAppendNilPointerElements(t *testing.T) {
	tests := []struct {
		chType string
		values any
	}{
		{"String", []*json.RawMessage{nil}},
		{"String", []*sql.NullString{nil}},
		{"Int64", []*sql.NullInt64{nil}},
	}
	for _, tt := range tests {
		t.Run(tt.chType+"/"+typeName(tt.values), func(t *testing.T) {
			nullable, err := Type("Nullable("+tt.chType+")").Column("v", &ServerContext{})
			require.NoError(t, err)
			require.NotPanics(t, func() {
				_, err := nullable.Append(tt.values)
				require.NoError(t, err)
			})
			require.Equal(t, 1, nullable.Rows())
			assert.Nil(t, nullable.Row(0, true))
		})
	}
}

func typeName(v any) string {
	return fmt.Sprintf("%T", v)
}
