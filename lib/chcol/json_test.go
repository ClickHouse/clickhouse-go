package chcol

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNestedMap(t *testing.T) {
	cases := []struct {
		name     string
		input    *JSON
		expected map[string]any
	}{
		{
			name: "nested object with values present",
			input: &JSON{
				valuesByPath: map[string]any{
					"x":       NewVariant(nil),
					"x.a":     NewVariant(42),
					"x.b":     NewVariant(64),
					"x.b.c.d": NewVariant(96),
					"a.b.c":   NewVariant(128),
				},
			},
			expected: map[string]any{
				"x": map[string]any{
					"a": NewVariant(42),
					"b": NewVariant(64),
					"c": map[string]any{
						"d": NewVariant(96),
					},
				},
				"a": map[string]any{
					"b": map[string]any{
						"c": NewVariant(128),
					},
				},
			},
		},
		{
			name: "nested object with only top level path present",
			input: &JSON{
				valuesByPath: map[string]any{
					"x":       NewVariant(42),
					"x.a":     NewVariant(nil),
					"x.b":     NewVariant(nil),
					"x.b.c.d": NewVariant(nil),
					"a.b.c":   NewVariant(nil),
				},
			},
			expected: map[string]any{
				"x": NewVariant(42),
			},
		},
		{
			name: "nested object with typed paths",
			input: &JSON{
				valuesByPath: map[string]any{
					"x":   42,
					"a.b": "test value",
				},
			},
			expected: map[string]any{
				"x": 42,
				"a": map[string]any{
					"b": "test value",
				},
			},
		},
		{
			name:     "empty object",
			input:    NewJSON(),
			expected: map[string]any{},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			actual := c.input.NestedMap()
			require.Equal(t, c.expected, actual)
		})
	}
}

func TestJSONMarshal(t *testing.T) {
	obj := &JSON{
		valuesByPath: map[string]any{
			"x.a":     NewVariant(42),
			"x.b":     NewVariant(64),
			"x.b.c.d": NewVariant(96),
			"a.b.c":   NewVariant(128),
		},
	}

	objStr := []byte("{\"a\":{\"b\":{\"c\":128}},\"x\":{\"a\":42,\"b\":64,\"c\":{\"d\":96}}}")

	jsonStr, err := json.Marshal(obj)
	require.NoError(t, err)
	require.Equal(t, objStr, jsonStr)
}

func TestJSONMarshalNonFiniteFloats(t *testing.T) {
	obj := &JSON{
		valuesByPath: map[string]any{
			"x": math.NaN(),
			"v": NewVariant(math.Inf(1)),
			"a": []float64{math.Inf(-1), 1.5},
		},
	}

	jsonStr, err := json.Marshal(obj)
	require.NoError(t, err)
	require.JSONEq(t, `{"a":[null,1.5],"v":null,"x":null}`, string(jsonStr))
}

func TestVariantMarshalNonFiniteFloats(t *testing.T) {
	for _, tc := range []struct {
		name string
		v    Variant
		want string
	}{
		{"NaN", NewVariant(math.NaN()), "null"},
		{"+Inf", NewVariant(math.Inf(1)), "null"},
		{"-Inf", NewVariant(math.Inf(-1)), "null"},
		{"finite", NewVariant(1.5), "1.5"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := json.Marshal(tc.v)
			require.NoError(t, err)
			require.JSONEq(t, tc.want, string(got))
		})
	}
}
