package clickhouse

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBindQueryOrAppendParameters(t *testing.T) {
	cases := []struct {
		name            string
		protocolSupport bool
		options         *QueryOptions
		query           string
		args            []any
		wantQuery       string
		wantParameters  Parameters
	}{
		// args are ignored entirely once parameters are already populated.
		{"prefers explicit parameters over args", true, &QueryOptions{parameters: Parameters{"already": "set"}},
			"SELECT {name:String}", []any{Named("name", "ignored")}, "SELECT {name:String}", Parameters{"already": "set"}},
		{"falls back to bind when protocol unsupported", false, &QueryOptions{},
			"SELECT $1", []any{42}, "SELECT 42", nil},
		{"falls back to bind when query has no param syntax", true, &QueryOptions{},
			"SELECT $1", []any{42}, "SELECT 42", nil},
		{"falls back to bind when no args given", true, &QueryOptions{},
			"SELECT {name:String}", nil, "SELECT {name:String}", nil},
		{"byte array for an array parameter", true, &QueryOptions{},
			"SELECT {p:Array(UInt8)}", []any{Named("p", [2]uint8{1, 2})}, "SELECT {p:Array(UInt8)}", Parameters{"p": "[1, 2]"}},
		// Issue #1951: a {name:type} inside a heredoc literal is data, not a
		// server-side parameter, so the query goes through bind.
		{"falls back to bind when param syntax is only in a heredoc", true, &QueryOptions{},
			"SELECT $${a:b}$$, ?", []any{42}, "SELECT $${a:b}$$, 42", nil},
		{"falls back to bind when param syntax is only in a tagged heredoc", true, &QueryOptions{},
			"SELECT $t${a:b}$t$, ?", []any{42}, "SELECT $t${a:b}$t$, 42", nil},
		{"falls back to bind when param syntax is only in a string", true, &QueryOptions{},
			"SELECT '{a:b}', ?", []any{42}, "SELECT '{a:b}', 42", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			query, err := bindQueryOrAppendParameters(tc.protocolSupport, tc.options, tc.query, time.UTC, tc.args...)
			require.NoError(t, err)
			assert.Equal(t, tc.wantQuery, query)
			assert.Equal(t, tc.wantParameters, tc.options.parameters)
		})
	}
}

func TestHasQueryParams(t *testing.T) {
	for _, tc := range []struct {
		name  string
		query string
		want  bool
	}{
		{"placeholder", "SELECT {a:String}", true},
		{"placeholder_after_heredoc", "SELECT $$x$$, {a:String}", true},
		{"placeholder_after_string", "SELECT '{', {a:String}", true},
		{"placeholder_after_comment", "SELECT 1 -- {a:b}\n, {a:String}", true},
		{"no_placeholder", "SELECT 1, ?", false},
		{"heredoc", "SELECT $${a:b}$$, ?", false},
		{"tagged_heredoc", "SELECT $tag${a:b}$tag$, ?", false},
		{"numeric_tag_heredoc", "SELECT $1${a:b}$1$, ?", false},
		{"single_quoted", "SELECT '{a:b}', ?", false},
		{"double_quoted", "SELECT \"{a:b}\", ?", false},
		{"backtick_quoted", "SELECT `{a:b}`, ?", false},
		{"unicode_single_quoted", "SELECT ‘{a:String}’, ?", false},
		{"unicode_double_quoted", "SELECT “{a:String}”, ?", false},
		{"placeholder_after_unicode_single_quote", "SELECT ‘it's’, {a:String}", true},
		{"placeholder_after_unicode_double_quote", "SELECT “it's”, {a:String}", true},
		{"line_comment", "SELECT ? -- {a:b}", false},
		{"hash_comment", "SELECT ? # {a:b}", false},
		{"block_comment", "SELECT ? /* {a:b} */", false},
		{"nested_block_comment", "SELECT ? /* /* */ {a:b} */", false},
		{"split_across_regions", "SELECT '{a', ':b}'", false},
		{"unclosed_heredoc", "SELECT $t$ {a:String}", true},
		{"quoted_type_argument", "SELECT {d:DateTime64(3, 'UTC')}, {e:Enum8('a' = 1)}", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, hasQueryParams(tc.query))
		})
	}
}

func TestBindQueryOrAppendParametersNamedValue(t *testing.T) {
	type flag bool
	str := "hello"
	tm := time.Unix(1700000000, 500_000_000)
	addr := netip.MustParseAddr("10.0.0.1")

	cases := []struct {
		name  string
		value any
		want  string
	}{
		{"nil value becomes escape marker", nil, `\N`},
		{"string is TSV-escaped and unquoted", "hello", "hello"},
		{"*string is dereferenced and TSV-escaped", &str, "hello"},
		{"time.Time uses formatTimeParam", tm, "1700000000.500"},
		{"*time.Time uses formatTimeParam", &tm, "1700000000.500"},
		{"time.Duration keeps its own text, not String()", 90 * time.Minute, "01:30:00"},
		{"fmt.Stringer is sent raw and unquoted", uuid.MustParse("11111111-1111-1111-1111-111111111111"), "11111111-1111-1111-1111-111111111111"},
		{"fmt.Stringer pointer is sent raw and unquoted", &addr, "10.0.0.1"},
		{"reader with String method", bytes.NewBufferString("ab"), "ab"},
		{"slice", []int{1, 2}, "[1, 2]"},
		{"map", map[string]int{"a": 1}, "{'a':1}"},
		{"named bool", flag(true), "true"},
		{"nested byte array", [][2]byte{{1, 2}}, "[[1, 2]]"},
		{"other types go through formatValue", 42, "42"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			options := &QueryOptions{}
			query, err := bindQueryOrAppendParameters(true, options, "SELECT {p:String}", time.UTC, Named("p", tc.value))
			require.NoError(t, err)
			assert.Equal(t, "SELECT {p:String}", query)
			assert.Equal(t, tc.want, options.parameters["p"])
		})
	}
}

func TestBindQueryOrAppendParametersNestedStringerStaysQuoted(t *testing.T) {
	cases := []struct {
		name  string
		query string
		value any
		want  string
	}{
		{"array element", "SELECT {p:Array(UUID)}", []uuid.UUID{uuid.MustParse("11111111-1111-1111-1111-111111111111")}, "['11111111-1111-1111-1111-111111111111']"},
		{"tuple element", "SELECT {p:Tuple(UUID, UInt8)}", GroupSet{Value: []any{uuid.MustParse("11111111-1111-1111-1111-111111111111"), uint8(1)}}, "('11111111-1111-1111-1111-111111111111', 1)"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			options := &QueryOptions{}
			_, err := bindQueryOrAppendParameters(true, options, tc.query, time.UTC, Named("p", tc.value))
			require.NoError(t, err)
			assert.Equal(t, tc.want, options.parameters["p"])
		})
	}
}

// TestNamedStringEscaper checks that control characters in a raw Named string
// are TSV-escaped once at the point of entry. The same representation works on
// both protocols: HTTP feeds it straight into the URL query string (the server
// decodes it via deserializeTextEscaped once), and TCP re-escapes the backslashes
// in encodeFieldDump so the escapes survive readQuoted and are then decoded by
// deserializeTextEscaped.
func TestNamedStringEscaper(t *testing.T) {
	cases := []struct {
		name  string
		value string
		want  string
	}{
		{"plain string", "hello", "hello"},
		{"tab", "a\tb", `a\tb`},
		{"newline", "a\nb", `a\nb`},
		{"carriage return", "a\rb", `a\rb`},
		{"backslash", `a\b`, `a\\b`},
		{"backslash before n is preserved", `a\nb`, `a\\nb`},
		{"single quote left to the boundary", "it's", "it's"},
		{"NUL byte", "a\x00b", `a\0b`},
		{"mixed", "t:\tx\nnewline\\backslash'quote", `t:\tx\nnewline\\backslash'quote`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			options := &QueryOptions{}
			_, err := bindQueryOrAppendParameters(true, options, "SELECT {p:String}", time.UTC, Named("p", tc.value))
			require.NoError(t, err)
			assert.Equal(t, tc.want, options.parameters["p"])
		})
	}
}

func TestBindQueryOrAppendParametersNamedDateValue(t *testing.T) {
	tm := time.Unix(1700000000, 123_000_000)

	options := &QueryOptions{}
	_, err := bindQueryOrAppendParameters(true, options, "SELECT {p:DateTime64(3)}", time.UTC, DateNamed("p", tm, MilliSeconds))
	require.NoError(t, err)
	assert.Equal(t, "1700000000.123", options.parameters["p"])
}

func TestBindQueryOrAppendParametersErrors(t *testing.T) {
	type namedBytes []byte
	cases := []struct {
		name  string
		arg   any
		query string
		want  error
	}{
		{"NamedDateValue with zero value", DateNamed("p", time.Time{}, Seconds), "SELECT {p:DateTime}", ErrInvalidValueInNamedDateValue},
		{"NamedDateValue with empty name", DateNamed("", time.Now(), Seconds), "SELECT {p:DateTime}", ErrInvalidValueInNamedDateValue},
		{"unsupported arg type", 42, "SELECT {p:Int32}", ErrUnsupportedQueryParameter},
		{"reader", Named("p", strings.NewReader("ab")), "SELECT {p:String}", ErrUnsupportedQueryParameter},
		{"nested reader", Named("p", []any{strings.NewReader("ab")}), "SELECT {p:Array(String)}", ErrUnsupportedQueryParameter},
		{"struct", Named("p", struct{ Name string }{"ab"}), "SELECT {p:String}", ErrUnsupportedQueryParameter},
		{"byte array", Named("p", [3]byte{'a', 'b', 'c'}), "SELECT {p:String}", ErrUnsupportedQueryParameter},
		{"quoted array placeholder", Named("p", [2]byte{1, 2}), "SELECT '{p:Array(UInt8)}', {p:String}", ErrUnsupportedQueryParameter},
		{"mixed parameter types", Named("p", [2]byte{1, 2}), "SELECT {p:Array(UInt8)}, {p:String}", ErrUnsupportedQueryParameter},
		{"named byte slice", Named("p", namedBytes("ab")), "SELECT {p:String}", ErrUnsupportedQueryParameter},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			options := &QueryOptions{}
			_, err := bindQueryOrAppendParameters(true, options, tc.query, time.UTC, tc.arg)
			assert.ErrorIs(t, err, tc.want)
			assert.Empty(t, options.parameters)
		})
	}
}

func TestQueryParameterRawMessage(t *testing.T) {
	value := json.RawMessage(`{"a":1}`)
	options := &QueryOptions{}
	_, err := bindQueryOrAppendParameters(true, options, "SELECT {p:String}", time.UTC, Named("p", value))
	// With jsonv2, json.RawMessage implements fmt.Stringer.
	if _, ok := any(value).(fmt.Stringer); ok {
		require.NoError(t, err)
		assert.Equal(t, string(value), options.parameters["p"])
		return
	}
	assert.ErrorIs(t, err, ErrUnsupportedQueryParameter)
}

func TestIsNilParamValue(t *testing.T) {
	var nilInt *int
	notNilInt := 5

	cases := []struct {
		name  string
		value any
		want  bool
	}{
		{"untyped nil", nil, true},
		{"typed nil pointer", nilInt, true},
		{"non-nil pointer", &notNilInt, false},
		{"non-pointer zero value", 0, false},
		{"empty string", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isNilParamValue(tc.value))
		})
	}
}

func TestFormatEpoch(t *testing.T) {
	tm := time.Unix(1700000000, 123_456_789)

	cases := []struct {
		name   string
		digits int
		want   string
	}{
		{"whole seconds", 0, "1700000000"},
		{"milliseconds", 3, "1700000000.123"},
		{"microseconds", 6, "1700000000.123456"},
		{"nanoseconds", 9, "1700000000.123456789"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, formatEpoch(tm, tc.digits))
		})
	}
}

func TestFormatEpochBeforeUnixEpoch(t *testing.T) {
	// 1969-12-31T23:59:59.5Z decomposes as sec=-1, nsec=5e8 in Go's time
	// representation; formatEpoch must recombine that into "-0.5", not "-1.5".
	tm := time.Unix(-1, 500_000_000)

	cases := []struct {
		name   string
		digits int
		want   string
	}{
		{"whole seconds", 0, "-1"},
		{"milliseconds", 3, "-0.500"},
		{"nanoseconds", 9, "-0.500000000"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, formatEpoch(tm, tc.digits))
		})
	}
}
