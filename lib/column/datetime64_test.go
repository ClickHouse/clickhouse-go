package column

import (
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/lib/chcol"
)

func TestDateTime64DefaultPrecision(t *testing.T) {
	server := &ServerContext{Timezone: time.UTC}
	input := time.Date(2026, 1, 2, 3, 4, 5, 79_123_456, time.UTC)

	for _, tt := range []struct {
		name  Type
		value any
	}{
		{"DateTime64", input},
		{"Nullable(DateTime64)", &input},
		{"Array(DateTime64)", []time.Time{input}},
	} {
		t.Run(string(tt.name), func(t *testing.T) {
			got, err := tt.name.Column("v", server)
			require.NoError(t, err)
			explicit := Type("DateTime64(3)")
			switch tt.name {
			case "Nullable(DateTime64)":
				explicit = "Nullable(DateTime64(3))"
			case "Array(DateTime64)":
				explicit = "Array(DateTime64(3))"
			}
			want, err := explicit.Column("v", server)
			require.NoError(t, err)
			require.NoError(t, got.AppendRow(tt.value))
			require.NoError(t, want.AppendRow(tt.value))

			var gotBuf, wantBuf proto.Buffer
			got.Encode(&gotBuf)
			want.Encode(&wantBuf)
			require.NotEmpty(t, wantBuf.Buf)
			require.Equal(t, wantBuf.Buf, gotBuf.Buf)
		})
	}

	_, err := Type("DateTime64()").Column("v", server)
	require.Error(t, err)

	explicit, err := Type("DateTime64(6)").Column("v", server)
	require.NoError(t, err)
	scale, set := explicit.(*DateTime64).Precision()
	require.True(t, set)
	require.EqualValues(t, 6, scale)
}

func TestDateTime64BareTypeHints(t *testing.T) {
	server := &ServerContext{Timezone: time.UTC, VersionMajor: 26}
	input := time.Date(2026, 1, 2, 3, 4, 5, 79_000_000, time.UTC)

	t.Run("variant", func(t *testing.T) {
		col, err := Type("Variant(DateTime64, String)").Column("v", server)
		require.NoError(t, err)
		require.NoError(t, col.AppendRow(chcol.NewVariantWithType(input, "DateTime64")))
		variant := col.(*Variant)
		require.Len(t, variant.discriminators, 1)
		got := variant.columns[variant.discriminators[0]].Row(0, false)
		require.Equal(t, input, got)
	})

	t.Run("dynamic", func(t *testing.T) {
		col, err := Type("Dynamic").Column("v", server)
		require.NoError(t, err)
		dynamic := col.(*Dynamic)
		for _, value := range []time.Time{input, input.Add(time.Millisecond)} {
			require.NoError(t, dynamic.AppendRow(chcol.NewDynamicWithType(value, "DateTime64")))
		}
		require.Len(t, dynamic.columns, 1)
		require.Equal(t, "DateTime64", string(dynamic.columns[0].Type()))
		require.Equal(t, []int{0, 0}, dynamic.discriminators)
	})
}
