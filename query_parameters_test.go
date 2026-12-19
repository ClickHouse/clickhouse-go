package clickhouse

import (
	"net/netip"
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

// Date and Date32 parameters need calendar-date text, not epoch seconds: the
// server's date reader consumes at most YYYYMMDD from a numeric value and
// rejects the rest, so "1778803200" fails with BAD_QUERY_PARAMETER (issue
// #1927). Temporal types that carry a time of day keep the epoch form, which
// is what makes them zone-independent.
func TestBindQueryOrAppendParametersDateTypes(t *testing.T) {
	d := time.Date(2026, 5, 15, 0, 0, 0, 0, time.UTC)
	d32 := time.Date(2026, 5, 20, 0, 0, 0, 0, time.UTC)

	options := &QueryOptions{}
	_, err := bindQueryOrAppendParameters(true, options,
		"SELECT {d:Date}, {n:Nullable(Date32)}, {a:Array(Date)}, {m:Map(String, Date)}, {s:DateTime}",
		time.UTC,
		Named("d", d),
		Named("n", &d32),
		Named("a", []time.Time{d, d32}),
		Named("m", map[string]time.Time{"k": d}),
		Named("s", d),
	)
	require.NoError(t, err)
	assert.Equal(t, "2026-05-15", options.parameters["d"])
	assert.Equal(t, "2026-05-20", options.parameters["n"])
	assert.Equal(t, "['2026-05-15', '2026-05-20']", options.parameters["a"])
	assert.Equal(t, "{'k':'2026-05-15'}", options.parameters["m"])
	assert.Equal(t, "1778803200", options.parameters["s"])
}

// A Date has no timezone: the date is the calendar day of the value as
// passed, so a midnight value in a zone ahead of the server is not shifted to
// the previous day.
func TestBindQueryOrAppendParametersDateUsesValueCalendarDay(t *testing.T) {
	tokyo := time.FixedZone("Asia/Tokyo", 9*3600)
	in := time.Date(2026, 5, 16, 1, 0, 0, 0, tokyo) // 2026-05-15 16:00 UTC

	options := &QueryOptions{}
	_, err := bindQueryOrAppendParameters(true, options, "SELECT {d:Date}", time.UTC, Named("d", in))
	require.NoError(t, err)
	assert.Equal(t, "2026-05-16", options.parameters["d"])
}

// A {name:Type} inside a string, comment, or heredoc is query text, not a
// declaration. The real type has to win, or a Date is sent as epoch seconds
// and a DateTime as a calendar date.
func TestDeclaredParamTypesIgnoreProtectedRegions(t *testing.T) {
	d := time.Date(2026, 5, 15, 0, 0, 0, 0, time.UTC)
	cases := []struct {
		name  string
		query string
		want  string
	}{
		{"string does not override Date", "SELECT {d:Date}, '{d:DateTime}'", "2026-05-15"},
		{"line comment does not override Date", "SELECT {d:Date} -- {d:DateTime}", "2026-05-15"},
		{"block comment does not override Date", "SELECT {d:Date} /* {d:DateTime} */", "2026-05-15"},
		{"heredoc does not override Date", "SELECT {d:Date}, $${d:DateTime}$$", "2026-05-15"},
		{"hash comment does not override Date32", "SELECT {d:Date32} # {d:DateTime}", "2026-05-15"},
		{"string does not override DateTime", "SELECT {d:DateTime}, '{d:Date}'", "1778803200"},
		{"comment does not override DateTime", "SELECT {d:DateTime} -- {d:Date}", "1778803200"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			options := &QueryOptions{}
			_, err := bindQueryOrAppendParameters(true, options, tc.query, time.UTC, Named("d", d))
			require.NoError(t, err)
			assert.Equal(t, tc.want, options.parameters["d"])
		})
	}
}

func TestBindQueryOrAppendParametersDateNamedDateType(t *testing.T) {
	in := time.Date(2026, 5, 15, 13, 45, 0, 0, time.UTC)

	options := &QueryOptions{}
	_, err := bindQueryOrAppendParameters(true, options, "SELECT {p:Date}", time.UTC, DateNamed("p", in, Seconds))
	require.NoError(t, err)
	assert.Equal(t, "2026-05-15", options.parameters["p"])
}

func TestBindQueryOrAppendParametersErrors(t *testing.T) {
	cases := []struct {
		name  string
		arg   any
		query string
		want  error
	}{
		{"NamedDateValue with zero value", DateNamed("p", time.Time{}, Seconds), "SELECT {p:DateTime}", ErrInvalidValueInNamedDateValue},
		{"NamedDateValue with empty name", DateNamed("", time.Now(), Seconds), "SELECT {p:DateTime}", ErrInvalidValueInNamedDateValue},
		{"unsupported arg type", 42, "SELECT {p:Int32}", ErrUnsupportedQueryParameter},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			options := &QueryOptions{}
			_, err := bindQueryOrAppendParameters(true, options, tc.query, time.UTC, tc.arg)
			assert.ErrorIs(t, err, tc.want)
		})
	}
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
