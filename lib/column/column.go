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

// isTypeSpace reports the bytes that the SQL syntax allows as spacing inside a type
// name. See https://clickhouse.com/docs/reference/syntax#spaces.
func isTypeSpace(c byte) bool {
	switch c {
	case ' ', '\t', '\n', '\r', '\v', '\f':
		return true
	default:
		return false
	}
}

// trimParenthesisSpace drops the whitespace that the SQL syntax allows after "(" and
// before ")" of a type name, so that a name the application writes reads as the type
// the server reads. Only the wrapped names the switch below lists drop it: the other
// wrapped names keep the text of their arguments as written. Bytes inside quotes stay
// as written.
func trimParenthesisSpace(t Type) Type {
	s := string(t)
	start := strings.IndexByte(s, '(')
	if start <= 0 {
		return t
	}
	switch s[:start] {
	case "Nullable", "LowCardinality", "Array", "Map", "FixedString", "DateTime", "DateTime64", "Time64":
	default:
		return t
	}
	var (
		b     strings.Builder
		quote byte
	)
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		if quote != 0 {
			b.WriteByte(c)
			if c == '\\' && i+1 < len(s) {
				i++
				b.WriteByte(s[i])
			} else if c == quote {
				quote = 0
			}
			continue
		}
		switch {
		case c == '\'' || c == '"' || c == '`':
			quote = c
			b.WriteByte(c)
		case c == '(':
			b.WriteByte(c)
			for i+1 < len(s) && isTypeSpace(s[i+1]) {
				i++
			}
		case isTypeSpace(c):
			last := i
			for last+1 < len(s) && isTypeSpace(s[last+1]) {
				last++
			}
			// Drop the run of spacing when the parenthesis closes right after it.
			if last+1 < len(s) && s[last+1] == ')' {
				i = last
				continue
			}
			b.WriteByte(c)
		default:
			b.WriteByte(c)
		}
	}
	return Type(b.String())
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
