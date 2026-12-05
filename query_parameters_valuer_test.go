package clickhouse

import (
	"database/sql"
	std_driver "database/sql/driver"
	"errors"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errValuerValue = errors.New("valuer error")

// failingValuer implements driver.Valuer and always fails.
type failingValuer struct{}

func (failingValuer) Value() (std_driver.Value, error) { return nil, errValuerValue }

// Issue #2221: a driver.Valuer sent as a {name:Type} query parameter must
// bind by the result of Value(), not the fmt.Sprint of the struct.
func TestValuerQueryParameter(t *testing.T) {
	cases := []struct {
		name  string
		value any
		want  string
	}{
		{"valid sql.NullString", sql.NullString{String: "alice", Valid: true}, "alice"},
		{"invalid sql.NullString", sql.NullString{}, `\N`},
		{"valid sql.NullInt64", sql.NullInt64{Int64: 42, Valid: true}, "42"},
		{"invalid sql.NullInt64", sql.NullInt64{}, `\N`},
		{"pointer to valid sql.NullString", func() any {
			v := sql.NullString{String: "alice", Valid: true}
			return &v
		}(), "alice"},
		{"typed nil pointer Valuer", (*sql.NullString)(nil), `\N`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := &QueryOptions{}
			_, err := bindQueryOrAppendParameters(true, opts, "SELECT {p:String}", time.UTC,
				driver.NamedValue{Name: "p", Value: tc.value})
			require.NoError(t, err)
			assert.Equal(t, tc.want, opts.parameters["p"])
		})
	}

	t.Run("Value error surfaces", func(t *testing.T) {
		opts := &QueryOptions{}
		_, err := bindQueryOrAppendParameters(true, opts, "SELECT {p:String}", time.UTC,
			driver.NamedValue{Name: "p", Value: failingValuer{}})
		require.Error(t, err)
		assert.Equal(t, errValuerValue, err)
	})

	// Issue #2221 also covers Valuer elements inside array parameters: without
	// element unwrapping each element falls through to fmt.Sprint of the struct
	// ("{alice true}").
	func() {
		cases := []struct {
			name  string
			query string
			value any
			want  string
		}{
			{"[]sql.NullString", "SELECT {p:Array(Nullable(String))}",
				[]sql.NullString{{String: "alice", Valid: true}, {}}, `['alice', NULL]`},
			{"[]any with sql.NullInt64", "SELECT {p:Array(Nullable(Int64))}",
				[]any{sql.NullInt64{Int64: 42, Valid: true}, nil}, `[42, NULL]`},
			{"[]any with typed nil pointer Valuer", "SELECT {p:Array(Nullable(String))}",
				[]any{(*sql.NullString)(nil)}, `[NULL]`},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				opts := &QueryOptions{}
				_, err := bindQueryOrAppendParameters(true, opts, tc.query, time.UTC,
					driver.NamedValue{Name: "p", Value: tc.value})
				require.NoError(t, err)
				assert.Equal(t, tc.want, opts.parameters["p"])
			})
		}

		t.Run("element Value error surfaces", func(t *testing.T) {
			opts := &QueryOptions{}
			_, err := bindQueryOrAppendParameters(true, opts, "SELECT {p:Array(Nullable(String))}", time.UTC,
				driver.NamedValue{Name: "p", Value: []any{failingValuer{}}})
			require.Error(t, err)
			assert.Equal(t, errValuerValue, err)
		})
	}()
}
