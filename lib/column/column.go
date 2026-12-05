package column

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/ch-go/proto"
)

// to escape and unescape special chars
var colUnEscape = strings.NewReplacer("\\`", "`", "\\\\", "\\")

type Type string

func (t Type) params() string {
	switch start, end := strings.Index(string(t), "("), strings.LastIndex(string(t), ")"); {
	case len(t) == 0, start <= 0, end <= 0, end < start:
		return ""
	default:
		return string(t[start+1 : end])
	}
}

// aliasWithPrecision rewrites Time(P) and DateTime(P[, 'tz']) names, which the
// server treats as aliases: with a precision P > 0 they are Time64(P) and
// DateTime64(P[, 'tz']), with P = 0 they are the plain types. See
// src/DataTypes/registerDataTypeDateTime.cpp in the ClickHouse server.
func aliasWithPrecision(t Type) (Type, bool) {
	strType := string(t)
	var base string
	switch {
	case strings.HasPrefix(strType, "Time("):
		base = "Time"
	case strings.HasPrefix(strType, "DateTime("):
		base = "DateTime"
	default:
		return t, false
	}
	// The whole string must be exactly Time(...)/DateTime(...): text after the
	// closing parenthesis means this is not the alias alone, and rewriting it
	// would drop the trailing part.
	name, params, ok := splitTypeArgs(t)
	if !ok || name != base {
		return t, false
	}
	precision, tz := params, ""
	if comma := strings.IndexByte(params, ','); comma >= 0 {
		precision, tz = params[:comma], strings.TrimSpace(params[comma+1:])
	}
	p, err := strconv.ParseInt(strings.TrimSpace(precision), 10, 8)
	if err != nil || p < 0 {
		return t, false
	}
	if p == 0 {
		if tz == "" {
			return Type(base), true
		}
		return Type(base + "(" + tz + ")"), true
	}
	if tz == "" {
		return Type(base + "64(" + strconv.FormatInt(p, 10) + ")"), true
	}
	return Type(base + "64(" + strconv.FormatInt(p, 10) + ", " + tz + ")"), true
}

// aliasWithPrecisionDeep applies aliasWithPrecision to t and, for the wrappers
// whose parameters are type names, to those parameters as well. It lets
// Array(...) report e.g. Array(Nullable(Time(1))) as Array(Nullable(Time64(1))).
// Wrappers that parse to their own column and keep the supplied name (geometry,
// Nested, Tuple, Variant, ...) are returned unchanged.
func aliasWithPrecisionDeep(t Type) (Type, bool) {
	if alias, ok := aliasWithPrecision(t); ok {
		return alias, true
	}
	// Only descend into a complete `name(args)` type: the parenthesis opened
	// after name must close at the final character, so sibling arguments are
	// never sliced off by a rewrite.
	name, params, ok := splitTypeArgs(t)
	if !ok {
		return t, false
	}
	switch name {
	case "Nullable", "LowCardinality", "Array":
		if inner, ok := aliasWithPrecisionDeep(Type(params)); ok {
			return Type(name + "(" + string(inner) + ")"), true
		}
	case "SimpleAggregateFunction":
		// The first parameter is the aggregate function name, not a type.
		if idx := indexTopLevelComma(params); idx >= 0 {
			fn, typ := params[:idx], strings.TrimSpace(params[idx+1:])
			if inner, ok := aliasWithPrecisionDeep(Type(typ)); ok {
				return Type(name + "(" + fn + ", " + string(inner) + ")"), true
			}
		}
	case "Map":
		if idx := indexTopLevelComma(params); idx >= 0 {
			key, value := strings.TrimSpace(params[:idx]), strings.TrimSpace(params[idx+1:])
			k, kok := aliasWithPrecisionDeep(Type(key))
			v, vok := aliasWithPrecisionDeep(Type(value))
			if kok || vok {
				return Type(name + "(" + string(k) + ", " + string(v) + ")"), true
			}
		}
	}
	return t, false
}

// splitTypeArgs splits a complete `name(args)` type name: the parenthesis
// opened after name must close at the final character, so strings with
// trailing text or unbalanced parens are not treated as type names.
func splitTypeArgs(t Type) (name, params string, ok bool) {
	s := string(t)
	open := strings.IndexByte(s, '(')
	if open <= 0 || s[len(s)-1] != ')' {
		return "", "", false
	}
	depth := 0
	for i := open; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return s[:open], s[open+1 : len(s)-1], i == len(s)-1
			}
		}
	}
	return "", "", false
}

func indexTopLevelComma(s string) int {
	var (
		depth   int
		quote   byte
		escaped bool
	)
	for i := range len(s) {
		if escaped {
			escaped = false
			continue
		}
		if quote != 0 {
			switch s[i] {
			case '\\':
				escaped = true
			case quote:
				quote = 0
			}
			continue
		}
		switch s[i] {
		case '\'', '"', '`':
			quote = s[i]
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

type Error struct {
	ColumnType string
	Err        error
}

func (e *Error) Error() string {
	return fmt.Sprintf("%s: %s", e.ColumnType, e.Err)
}

type ColumnConverterError struct {
	Op       string
	Hint     string
	From, To string
}

func (e *ColumnConverterError) Error() string {
	var hint string
	if len(e.Hint) != 0 {
		hint += ". " + e.Hint
	}
	return fmt.Sprintf("clickhouse [%s]: converting %s to %s is unsupported%s", e.Op, e.From, e.To, hint)
}

type UnsupportedColumnTypeError struct {
	t Type
}

func (e *UnsupportedColumnTypeError) Error() string {
	return fmt.Sprintf("clickhouse: unsupported column type %q", e.t)
}

type Interface interface {
	Name() string
	Type() Type
	Rows() int
	Row(i int, ptr bool) any
	ScanRow(dest any, row int) error
	Append(v any) (nulls []uint8, err error)
	AppendRow(v any) error
	Decode(reader *proto.Reader, rows int) error
	Encode(buffer *proto.Buffer)
	ScanType() reflect.Type
	Reset()
}

type CustomSerialization interface {
	ReadStatePrefix(*proto.Reader) error
	WriteStatePrefix(*proto.Buffer) error
}

type ServerContext struct {
	Revision     uint64
	VersionMajor uint64
	VersionMinor uint64
	VersionPatch uint64
	Timezone     *time.Location
}
