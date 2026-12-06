package column

import (
	"testing"
	"time"

	"github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/require"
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
