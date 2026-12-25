package issues

import (
	"bytes"
	"reflect"
	"testing"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
)

func TestIssue2209_MapJSON(t *testing.T) {
	obj := chcol.NewJSON()
	obj.SetValueAtPath("a", chcol.NewDynamicWithType(int64(7), "Int64"))

	for _, tc := range []struct {
		name  string
		value any
		want  any
	}{
		{"object", obj, map[string]chcol.JSON{"x": *obj}},
		{"string", `{"a":7}`, map[string]string{"x": `{"a":7}`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values, err := column.Type("JSON").Column("v", &column.ServerContext{})
			require.NoError(t, err)
			require.NoError(t, values.AppendRow(tc.value))

			var buf proto.Buffer
			require.NoError(t, values.(column.CustomSerialization).WriteStatePrefix(&buf))
			buf.PutUInt64(1) // one map entry
			buf.PutString("x")
			values.Encode(&buf)

			col, err := column.Type("Map(String, JSON)").Column("m", &column.ServerContext{})
			require.NoError(t, err)
			initialType := col.ScanType()
			reader := proto.NewReader(bytes.NewReader(buf.Buf))
			require.NoError(t, col.(column.CustomSerialization).ReadStatePrefix(reader))
			require.NoError(t, col.Decode(reader, 1))

			got := reflect.New(col.ScanType())
			require.NoError(t, col.ScanRow(got.Interface(), 0))
			require.Equal(t, tc.want, got.Elem().Interface())
			require.Equal(t, tc.want, col.Row(0, false))

			col.Reset()
			require.Equal(t, initialType, col.ScanType())
		})
	}
}
