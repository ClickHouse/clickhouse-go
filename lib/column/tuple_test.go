package column

import (
	"math"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTupleScanRowReturnsMapKeyError(t *testing.T) {
	col, err := Type("Tuple(name String, value UInt64)").Column("tuple", nil)
	require.NoError(t, err)

	err = col.AppendRow(map[string]any{"name": "hello", "value": uint64(42)})
	require.NoError(t, err)

	var result map[int]any
	err = col.ScanRow(&result, 0)
	require.EqualError(t, err, "int: column tuple - map keys must be a string")
}

func TestTupleParseElementNames(t *testing.T) {
	for _, tc := range []struct {
		chType  string
		names   []string
		types   []string
		isNamed bool
	}{
		{
			chType:  "Tuple(key String, values Array(String))",
			names:   []string{"key", "values"},
			types:   []string{"String", "Array(String)"},
			isNamed: true,
		},
		{
			// reserved words are backquoted by ClickHouse 26.5+
			chType:  "Tuple(key String, `values` Array(String), `from` UInt8)",
			names:   []string{"key", "values", "from"},
			types:   []string{"String", "Array(String)", "UInt8"},
			isNamed: true,
		},
		{
			// pretty type names as sent over HTTP
			chType:  "Tuple(\n    key String,\n    `values` Array(String))",
			names:   []string{"key", "values"},
			types:   []string{"String", "Array(String)"},
			isNamed: true,
		},
		{
			chType:  "Tuple(`56` String, `a22\\`` Int64)",
			names:   []string{"56", "a22`"},
			types:   []string{"String", "Int64"},
			isNamed: true,
		},
		{
			chType:  "Tuple(`a b` Int64, `c\\` d` Decimal(10, 2), e String)",
			names:   []string{"a b", "c` d", "e"},
			types:   []string{"Int64", "Decimal(10, 2)", "String"},
			isNamed: true,
		},
		{
			// parentheses and commas in a backquoted name belong to the name
			chType:  "Tuple(`price (usd)` Float64, `a, b` Int64, `x (y` Int8, `z)` Int8, e String)",
			names:   []string{"price (usd)", "a, b", "x (y", "z)", "e"},
			types:   []string{"Float64", "Int64", "Int8", "Int8", "String"},
			isNamed: true,
		},
		{
			// a backtick inside an enum value is not a name
			chType:  "Tuple(a Enum8('x`y' = 1, 'z' = 2), `b c` Int64)",
			names:   []string{"a", "b c"},
			types:   []string{"Enum8('x`y' = 1, 'z' = 2)", "Int64"},
			isNamed: true,
		},
		{
			// a parenthesis inside an enum value does not end the element
			chType:  "Tuple(a Enum8('x)y' = 1, 'z' = 2), b Int8)",
			names:   []string{"a", "b"},
			types:   []string{"Enum8('x)y' = 1, 'z' = 2)", "Int8"},
			isNamed: true,
		},
		{
			// a lone backtick is not a quoted name and must not panic
			chType:  "Tuple(` String)",
			names:   []string{"`"},
			types:   []string{"String"},
			isNamed: true,
		},
		{
			// a newline or tab may separate a name from its type
			chType:  "Tuple(`a b`\nDecimal(10, 2), `c`\tInt64, d\tString, e\n    UInt8)",
			names:   []string{"a b", "c", "d", "e"},
			types:   []string{"Decimal(10, 2)", "Int64", "String", "UInt8"},
			isNamed: true,
		},
		{
			// the type may follow the closing quote directly
			chType:  "Tuple(`a b`Int64, \"c d\"String)",
			names:   []string{"a b", "c d"},
			types:   []string{"Int64", "String"},
			isNamed: true,
		},
		{
			// double-quoted names: plain, with an escaped quote, with a comma and parentheses
			chType:  `Tuple("a b" Int64, "c\"d" String, "e, (f)" Int8)`,
			names:   []string{"a b", `c"d`, "e, (f)"},
			types:   []string{"Int64", "String", "Int8"},
			isNamed: true,
		},
		{
			// escaped backslashes, on the wire `a\\`, `b\\\`` and "c\\": the names a\, b\` and c\
			chType:  "Tuple(`a\\\\` Int64, `b\\\\\\`` String, \"c\\\\\" UInt8)",
			names:   []string{`a\`, "b\\`", `c\`},
			types:   []string{"Int64", "String", "UInt8"},
			isNamed: true,
		},
		{
			// the other quote inside a quoted name is plain text
			chType:  "Tuple(`a\"b` Int8, \"c`d\" String)",
			names:   []string{`a"b`, "c`d"},
			types:   []string{"Int8", "String"},
			isNamed: true,
		},
		{
			// the server writes control characters in a name as \t, \n, \r, \0, \b and \f
			chType:  "Tuple(`a\\tb` Int64, `c\\nd` String, `e\\rf\\0g\\bh\\fi` UInt8)",
			names:   []string{"a\tb", "c\nd", "e\rf\x00g\bh\fi"},
			types:   []string{"Int64", "String", "UInt8"},
			isNamed: true,
		},
		{
			chType:  "Tuple(String, Decimal(9, 2))",
			names:   []string{"", ""},
			types:   []string{"String", "Decimal(9, 2)"},
			isNamed: false,
		},
		{
			chType:  "Tuple(Enum8('x)y' = 1, 'z' = 2), Enum8('x`y' = 1, 'z' = 2), String)",
			names:   []string{"", "", ""},
			types:   []string{"Enum8('x)y' = 1, 'z' = 2)", "Enum8('x`y' = 1, 'z' = 2)", "String"},
			isNamed: false,
		},
		{
			chType:  "Tuple(Tuple(`z)` Int8), String)",
			names:   []string{"", ""},
			types:   []string{"Tuple(`z)` Int8)", "String"},
			isNamed: false,
		},
	} {
		t.Run(tc.chType, func(t *testing.T) {
			col, err := Type(tc.chType).Column("tuple", nil)
			require.NoError(t, err)
			tuple := col.(*Tuple)
			require.Equal(t, tc.isNamed, tuple.isNamed)
			require.Len(t, tuple.columns, len(tc.names))
			for i := range tc.names {
				require.Equal(t, tc.names[i], tuple.columns[i].Name())
				require.Equal(t, tc.types[i], string(tuple.columns[i].Type()))
			}
		})
	}
}

func TestNestedParseQuotedNamesIssue2073(t *testing.T) {
	for _, tc := range []struct {
		chType Type
		names  []string
		types  []Type
	}{
		{
			chType: "Nested(`z)` Int8, value String)",
			names:  []string{"z)", "value"},
			types:  []Type{"Int8", "String"},
		},
		{
			chType: "Nested(\"x(y\" Int8, value String)",
			names:  []string{"x(y", "value"},
			types:  []Type{"Int8", "String"},
		},
		{
			chType: "Nested(`a, b` Decimal(10, 2), `c\\` d` String)",
			names:  []string{"a, b", "c` d"},
			types:  []Type{"Decimal(10, 2)", "String"},
		},
		{
			chType: "Nested(value Enum8('x)y' = 1, 'z' = 2), other String)",
			names:  []string{"value", "other"},
			types:  []Type{"Enum8('x)y' = 1, 'z' = 2)", "String"},
		},
		{
			// Recursive Nested columns must remain canonical Array(Tuple) children.
			chType: "Nested(id UInt8, children Nested(name String, count UInt8))",
			names:  []string{"id", "children"},
			types:  []Type{"UInt8", "Array(Tuple(name String, count UInt8))"},
		},
		{
			chType: "Nested(id UInt8, children Nested(`a b` Int8, leaf Nested(`z)` String)))",
			names:  []string{"id", "children"},
			types:  []Type{"UInt8", "Array(Tuple(`a b` Int8, leaf Array(Tuple(`z)` String))))"},
		},
		{
			chType: "Nested(\"c\\\"d\" String, `a\\\\` Int64, `b\\\\\\`` Int8, `a\"b` UInt8, \"c`d\" String)",
			names:  []string{"c\"d", `a\`, "b\\`", `a"b`, "c`d"},
			types:  []Type{"String", "Int64", "Int8", "UInt8", "String"},
		},
		{
			chType: "Nested(`a\\tb` Int64, `c\\nd` String, `e\\rf\\0g\\bh\\fi` UInt8)",
			names:  []string{"a\tb", "c\nd", "e\rf\x00g\bh\fi"},
			types:  []Type{"Int64", "String", "UInt8"},
		},
		{
			chType: "Nested(\n    `a b`\nDecimal(10, 2), `c`\tInt64, \"d e\"String, f\tUInt8)",
			names:  []string{"a b", "c", "d e", "f"},
			types:  []Type{"Decimal(10, 2)", "Int64", "String", "UInt8"},
		},
		{
			chType: "Nested(value Enum8('x`y' = 1, 'z)' = 2), other String)",
			names:  []string{"value", "other"},
			types:  []Type{"Enum8('x`y' = 1, 'z)' = 2)", "String"},
		},
	} {
		t.Run(string(tc.chType), func(t *testing.T) {
			col, err := tc.chType.Column("nested", nil)
			require.NoError(t, err)
			nested := col.(*Nested)
			array := nested.Interface.(*Array)
			tuple := array.Base().(*Tuple)
			require.Len(t, tuple.columns, len(tc.names))
			for i, name := range tc.names {
				require.Equal(t, name, tuple.columns[i].Name())
				require.Equal(t, tc.types[i], tuple.columns[i].Type())
				if name == "children" {
					require.IsType(t, &Array{}, tuple.columns[i])
				}
			}
		})
	}
}

func TestTupleQuotedNamesThroughWrappersIssue2073(t *testing.T) {
	const enumType = "Enum8('x`y' = 1, 'z)' = 2)"
	const tupleType = "Tuple(`a, b` Nullable(" + enumType + "), `z)` String)"
	for _, tc := range []struct {
		name   string
		chType Type
	}{
		{name: "array", chType: "Array(" + tupleType + ")"},
		{name: "array of variant", chType: "Array(Variant(" + tupleType + ", UInt64))"},
		{name: "simple aggregate function", chType: "SimpleAggregateFunction(anyLast, " + tupleType + ")"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			col, err := tc.chType.Column("wrapped", nil)
			require.NoError(t, err)
			require.Equal(t, tc.chType, col.Type())
			require.Equal(t, "wrapped", col.Name())
			var inner Interface
			switch wrapper := col.(type) {
			case *Array:
				require.Equal(t, 1, wrapper.depth)
				inner = wrapper.Base()
			case *SimpleAggregateFunction:
				inner = wrapper.base
			default:
				t.Fatalf("unexpected wrapper type %T", col)
			}
			if variant, ok := inner.(*Variant); ok {
				require.Len(t, variant.columns, 2)
				require.Equal(t, Type("UInt64"), variant.columns[1].Type())
				require.Equal(t, map[string]uint8{tupleType: 0, "UInt64": 1}, variant.columnTypeIndex)
				inner = variant.columns[0]
			}
			tuple := inner.(*Tuple)
			require.Equal(t, Type(tupleType), tuple.Type())
			require.True(t, tuple.isNamed)
			require.Len(t, tuple.columns, 2)
			require.Equal(t, map[string]int{"a, b": 0, "z)": 1}, tuple.index)
			nullable := tuple.columns[0].(*Nullable)
			require.True(t, nullable.enable)
			require.Equal(t, "a, b", nullable.Name())
			require.Equal(t, Type(enumType), nullable.Base().Type())
			require.Equal(t, "z)", tuple.columns[1].Name())
			require.Equal(t, Type("String"), tuple.columns[1].Type())
		})
	}
}

func TestUnescapeColName(t *testing.T) {
	for _, tc := range []struct {
		in, want string
	}{
		{in: "", want: ""},
		{in: "`", want: "`"},
		{in: "``", want: ""},
		{in: "`values`", want: "values"},
		{in: "`a22\\``", want: "a22`"},
		{in: "values", want: "values"},
	} {
		t.Run(tc.in, func(t *testing.T) {
			require.NotPanics(t, func() {
				require.Equal(t, tc.want, unescapeColName(tc.in), "unescapeColName(%q)", tc.in)
			})
		})
	}
}

func TestTupleBackquotedStructTags(t *testing.T) {
	// before element names were stored unquoted, a backquoted tag was the only way to match
	// names such as `56` from a struct, so it must keep working
	type element struct {
		Num  string "ch:\"`56`\""
		From string "json:\"`from`\""
	}
	col, err := Type("Tuple(`56` String, `from` String)").Column("tuple", nil)
	require.NoError(t, err)

	want := element{Num: "n", From: "x"}
	require.NoError(t, col.AppendRow(want))

	var got element
	require.NoError(t, col.ScanRow(&got, 0))
	require.Equal(t, want, got)
}

func TestTupleNestedQuotedElementNames(t *testing.T) {
	col, err := Type("Tuple(`from` Tuple(`values` String, id UInt8))").Column("tuple", nil)
	require.NoError(t, err)
	outer := col.(*Tuple)
	require.Equal(t, "from", outer.columns[0].Name())
	inner := outer.columns[0].(*Tuple)
	require.Equal(t, "values", inner.columns[0].Name())
	require.Equal(t, "id", inner.columns[1].Name())
}

func TestTupleQuotedElementNamesRoundTrip(t *testing.T) {
	type element struct {
		Values []string `ch:"values"`
		From   string   `ch:"from"`
		Num    uint8    `ch:"56"`
	}
	col, err := Type("Tuple(`values` Array(String), `from` String, `56` UInt8)").Column("tuple", nil)
	require.NoError(t, err)

	fromStruct := element{Values: []string{"a", "b"}, From: "x", Num: 1}
	require.NoError(t, col.AppendRow(fromStruct))
	fromMap := map[string]any{"values": []string{"c"}, "from": "y", "56": uint8(2)}
	require.NoError(t, col.AppendRow(fromMap))

	var gotStruct element
	require.NoError(t, col.ScanRow(&gotStruct, 0))
	require.Equal(t, fromStruct, gotStruct)

	var gotMap map[string]any
	require.NoError(t, col.ScanRow(&gotMap, 1))
	require.Equal(t, fromMap, gotMap)

	err = col.AppendRow(map[string]any{"values": []string{}, "from": "z", "missing": uint8(0)})
	require.ErrorContains(t, err, "sub column 'missing' does not exist")
}

func TestSetJSONFieldValueIntegerBounds(t *testing.T) {
	type customInt16 int16
	type customUint8 uint8

	t.Run("in range succeeds", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			target any
			value  any
			want   any
		}{
			{"int64 min int16", new(int16), int64(math.MinInt16), int16(math.MinInt16)},
			{"int64 max int16", new(int16), int64(math.MaxInt16), int16(math.MaxInt16)},
			{"uint64 max int64", new(int64), uint64(math.MaxInt64), int64(math.MaxInt64)},
			{"int64 zero uint8", new(uint8), int64(0), uint8(0)},
			{"int64 max uint8", new(uint8), int64(math.MaxUint8), uint8(math.MaxUint8)},
			{"float64 min int64", new(int64), float64(math.MinInt64), int64(math.MinInt64)},
			{"float64 into int16", new(int16), float64(32767), int16(32767)},
			{"float64 into uint8", new(uint8), float64(255), uint8(255)},
			{"custom int16", new(customInt16), int64(1234), customInt16(1234)},
			{"custom uint8", new(customUint8), int64(200), customUint8(200)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				field := reflect.ValueOf(tc.target).Elem()
				require.NoError(t, setJSONFieldValue(field, reflect.ValueOf(tc.value)))
				assert.Equal(t, tc.want, field.Interface())
			})
		}
	})

	t.Run("out of range returns error", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			target any
			value  any
		}{
			{"int64 > int16", new(int16), int64(4294967301)},
			{"int64 < int16", new(int16), int64(math.MinInt16 - 1)},
			{"int32 > int8", new(int8), int32(65541)},
			{"uint32 > int16", new(int16), uint32(4294967295)},
			{"uint64 > int64", new(int64), uint64(math.MaxUint64)},
			{"uint64 MaxInt64+1 > int64", new(int64), uint64(math.MaxInt64) + 1},
			{"int64 negative into uint8", new(uint8), int64(-1)},
			{"int64 > uint8", new(uint8), int64(256)},
			{"uint64 > uint16", new(uint16), uint64(65536)},
			{"float64 1e30 > int64", new(int64), float64(1e30)},
			{"float64 -1e30 < int64", new(int64), float64(-1e30)},
			{"float64 2^63 > int64", new(int64), float64(0x1p63)},
			{"float64 2^64 > uint64", new(uint64), float64(0x1p64)},
			{"float64 negative into uint8", new(uint8), float64(-1)},
			{"float64 > int16", new(int16), float64(32768)},
			{"float64 NaN into int64", new(int64), math.NaN()},
			{"float64 +Inf into uint64", new(uint64), math.Inf(1)},
			{"float64 -Inf into int64", new(int64), math.Inf(-1)},
			{"custom int16 overflow", new(customInt16), int64(40000)},
			{"custom uint8 negative", new(customUint8), int64(-1)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				field := reflect.ValueOf(tc.target).Elem()
				err := setJSONFieldValue(field, reflect.ValueOf(tc.value))
				require.Error(t, err)
				assert.ErrorContains(t, err, "out of range")
			})
		}
	})
}

func TestArrayAndTupleNarrowIntScanOverflow(t *testing.T) {
	t.Run("Array(Int64) into []int16", func(t *testing.T) {
		col, err := Type("Array(Int64)").Column("arr", nil)
		require.NoError(t, err)
		require.NoError(t, col.AppendRow([]int64{4294967301}))
		require.NoError(t, col.AppendRow([]int64{-32768, 42, 32767}))

		var overflow []int16
		err = col.ScanRow(&overflow, 0)
		require.Error(t, err)
		assert.ErrorContains(t, err, "out of range")

		var ok []int16
		require.NoError(t, col.ScanRow(&ok, 1))
		assert.Equal(t, []int16{-32768, 42, 32767}, ok)
	})

	t.Run("Array(Array(Int64)) into [][]int16", func(t *testing.T) {
		col, err := Type("Array(Array(Int64))").Column("arr", nil)
		require.NoError(t, err)
		require.NoError(t, col.AppendRow([][]int64{{4294967301}}))
		require.NoError(t, col.AppendRow([][]int64{{5, -7}}))

		var overflow [][]int16
		require.Error(t, col.ScanRow(&overflow, 0))

		var ok [][]int16
		require.NoError(t, col.ScanRow(&ok, 1))
		assert.Equal(t, [][]int16{{5, -7}}, ok)
	})

	t.Run("Array(UInt64) into []int64", func(t *testing.T) {
		col, err := Type("Array(UInt64)").Column("arr", nil)
		require.NoError(t, err)
		require.NoError(t, col.AppendRow([]uint64{math.MaxUint64}))

		var out []int64
		require.Error(t, col.ScanRow(&out, 0))
	})

	t.Run("Array(Int64) negative into []uint8", func(t *testing.T) {
		col, err := Type("Array(Int64)").Column("arr", nil)
		require.NoError(t, err)
		require.NoError(t, col.AppendRow([]int64{-1}))

		var out []uint8
		require.Error(t, col.ScanRow(&out, 0))
	})

	t.Run("Array(Float64) 1e30 into []int64", func(t *testing.T) {
		col, err := Type("Array(Float64)").Column("arr", nil)
		require.NoError(t, err)
		require.NoError(t, col.AppendRow([]float64{1e30}))

		var out []int64
		require.Error(t, col.ScanRow(&out, 0))
	})

	t.Run("Tuple(a Int64) into struct{ A int16 }", func(t *testing.T) {
		type rowStruct struct {
			A int16 `ch:"a"`
		}
		col, err := Type("Tuple(a Int64)").Column("tup", nil)
		require.NoError(t, err)
		require.NoError(t, col.AppendRow(map[string]any{"a": int64(4294967301)}))
		require.NoError(t, col.AppendRow(map[string]any{"a": int64(42)}))

		var overflow rowStruct
		require.Error(t, col.ScanRow(&overflow, 0))

		var ok rowStruct
		require.NoError(t, col.ScanRow(&ok, 1))
		assert.Equal(t, rowStruct{A: 42}, ok)
	})

	t.Run("Array(Tuple(a Int64)) into []struct{ A int16 }", func(t *testing.T) {
		type rowStruct struct {
			A int16 `ch:"a"`
		}
		col, err := Type("Array(Tuple(a Int64))").Column("arr", nil)
		require.NoError(t, err)
		require.NoError(t, col.AppendRow([]map[string]any{{"a": int64(4294967301)}}))
		require.NoError(t, col.AppendRow([]map[string]any{{"a": int64(-100)}, {"a": int64(200)}}))

		var overflow []rowStruct
		require.Error(t, col.ScanRow(&overflow, 0))

		var ok []rowStruct
		require.NoError(t, col.ScanRow(&ok, 1))
		assert.Equal(t, []rowStruct{{A: -100}, {A: 200}}, ok)
	})
}
