package clickhouse

import (
	"database/sql"
	std_driver "database/sql/driver"
	"errors"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column/orderedmap"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errValuerValue = errors.New("valuer error")

// failingValuer implements driver.Valuer and always fails.
type failingValuer struct{}

func (failingValuer) Value() (std_driver.Value, error) { return nil, errValuerValue }

// bytesValuer implements driver.Valuer and returns a []byte result.
type bytesValuer []byte

func (b bytesValuer) Value() (std_driver.Value, error) { return []byte(b), nil }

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
		// A []byte Value() result is the driver.Value convention for a
		// string (issue #1942); top-level String parameters are sent raw,
		// so it binds as the raw bytes, not as a typed nil/struct string.
		{"top-level Valuer returning []byte", bytesValuer("hello"), `hello`},
		{"top-level Valuer returning binary []byte", bytesValuer{1, 2}, "\x01\x02"},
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
			// A []byte Value() result must render as a string, per the
			// top-level rule, not as an Array(UInt8) literal (issue #2223
			// review finding).
			{"[]sql.NullString", "SELECT {p:Array(String)}",
				[]sql.NullString{{String: "hello", Valid: true}}, `['hello']`},
			{"Valuer element returning []byte", "SELECT {p:Array(String)}",
				[]any{bytesValuer("hello")}, `['hello']`},
			{"Valuer element returning binary []byte", "SELECT {p:Array(String)}",
				[]any{bytesValuer{1, 2}}, "['\x01\x02']"},
			// Negative check: a plain (non-Valuer) []byte element is still
			// Array(UInt8) data and keeps its literal rendering.
			{"plain []byte element stays Array(UInt8)", "SELECT {p:Array(Array(UInt8))}",
				[][]byte{{1, 2}}, `[[1, 2]]`},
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

	// Issue #2223 gap: map keys and values are also unwrapped. Without this a
	// Valuer map value falls through to fmt.Sprint of the struct
	// ("{alice true}").
	func() {
		opts := &QueryOptions{}
		_, err := bindQueryOrAppendParameters(true, opts, "SELECT {p:Map(String, Nullable(String))}", time.UTC,
			driver.NamedValue{Name: "p", Value: map[string]sql.NullString{
				"a": {String: "alice", Valid: true},
				"b": {},
			}})
		require.NoError(t, err)
		// Go map iteration order is random; formatMap keeps that order.
		assert.Contains(t, []string{"{'a':'alice','b':NULL}", "{'b':NULL,'a':'alice'}"}, opts.parameters["p"])

		cases := []struct {
			name  string
			query string
			value any
			want  string
		}{
			{"Valuer map value returning []byte", "SELECT {p:Map(String, String)}",
				map[string]bytesValuer{"k": bytesValuer("x")}, "{'k':'x'}"},
			// Non-Valuer map behaviour is unchanged.
			{"plain map unchanged", "SELECT {p:Map(String, String)}",
				map[string]string{"k": "v"}, "{'k':'v'}"},
			{"plain []byte map value unchanged", "SELECT {p:Map(String, Array(UInt8))}",
				map[string][]byte{"k": {1, 2}}, "{'k':[1, 2]}"},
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

		t.Run("map value Value error surfaces", func(t *testing.T) {
			opts := &QueryOptions{}
			_, err := bindQueryOrAppendParameters(true, opts, "SELECT {p:Map(String, Nullable(String))}", time.UTC,
				driver.NamedValue{Name: "p", Value: map[string]any{"k": failingValuer{}}})
			require.Error(t, err)
			assert.Equal(t, errValuerValue, err)
		})
	}()

	// Issue #2223 review finding: ordered-map keys and values are also
	// unwrapped. Without this a Valuer value inside a column.OrderedMap or
	// column.IterableOrderedMap falls through to fmt.Sprint of the struct
	// ("{alice true}").
	func() {
		om := NewOrderedMap()
		om.Put("a", sql.NullString{String: "alice", Valid: true})
		om.Put("b", sql.NullString{})
		cases := []struct {
			name  string
			value any
			want  string
		}{
			// NewOrderedMap iterates in insertion order.
			{"column.OrderedMap with Valuer values", om, "{'a':'alice','b':NULL}"},
			// orderedmap.Map iterates in key order.
			{"column.IterableOrderedMap with Valuer values",
				orderedmap.Collect(func(yield func(string, sql.NullString) bool) {
					if !yield("a", sql.NullString{String: "alice", Valid: true}) {
						return
					}
					yield("b", sql.NullString{})
				}), "{'a':'alice','b':NULL}"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				opts := &QueryOptions{}
				_, err := bindQueryOrAppendParameters(true, opts, "SELECT {p:Map(String, Nullable(String))}", time.UTC,
					driver.NamedValue{Name: "p", Value: tc.value})
				require.NoError(t, err)
				assert.Equal(t, tc.want, opts.parameters["p"])
			})
		}

		t.Run("ordered-map value Value error surfaces", func(t *testing.T) {
			om := NewOrderedMap()
			om.Put("k", failingValuer{})
			opts := &QueryOptions{}
			_, err := bindQueryOrAppendParameters(true, opts, "SELECT {p:Map(String, Nullable(String))}", time.UTC,
				driver.NamedValue{Name: "p", Value: om})
			require.Error(t, err)
			assert.Equal(t, errValuerValue, err)
		})
	}()
}
