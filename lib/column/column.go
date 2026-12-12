package column

import (
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/ClickHouse/ch-go/proto"
)

// to escape and unescape special chars
var colUnEscape = strings.NewReplacer("\\`", "`", "\\\\", "\\")

type Type string

// sameTypeName reports whether two type names differ at most in whitespace
// outside quotes, e.g. "Decimal(9,2)" and "Decimal(9, 2)", or a Tuple name
// written on one line and on several lines.
func sameTypeName(a, b string) bool {
	return a == b || canonicalTypeName(a) == canonicalTypeName(b)
}

func canonicalTypeName(s string) string {
	var (
		sb      strings.Builder
		quote   byte
		escaped bool
		space   bool
	)
	sb.Grow(len(s))
	for i := range len(s) {
		c := s[i]
		if quote != 0 {
			sb.WriteByte(c)
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == quote:
				quote = 0
			}
			continue
		}
		if isTypeSpace(c) {
			space = true
			continue
		}
		// A space survives only between two bytes that would otherwise run
		// together into one token, e.g. the name and the type in "a String".
		if space && sb.Len() > 0 && isTypeWordByte(c) && isTypeWordByte(sb.String()[sb.Len()-1]) {
			sb.WriteByte(' ')
		}
		if c == '\'' || c == '"' || c == '`' {
			quote = c
		}
		space = false
		sb.WriteByte(c)
	}
	return sb.String()
}

func isTypeSpace(c byte) bool {
	switch c {
	case ' ', '\t', '\n', '\r', '\f', '\v':
		return true
	}
	return false
}

// isTypeWordByte reports whether c can be part of an identifier-like token. Quotes,
// brackets, commas and "=" are delimiters: whitespace next to them is optional.
func isTypeWordByte(c byte) bool {
	switch c {
	case '(', ')', ',', '=', '\'', '"', '`':
		return false
	}
	return !isTypeSpace(c)
}

func (t Type) params() string {
	switch start, end := strings.Index(string(t), "("), strings.LastIndex(string(t), ")"); {
	case len(t) == 0, start <= 0, end <= 0, end < start:
		return ""
	default:
		return string(t[start+1 : end])
	}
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
