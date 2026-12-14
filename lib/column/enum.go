package column

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/ClickHouse/ch-go/proto"
)

func Enum(chType Type, name string) (Interface, error) {
	enumType, values, indexes, valid := extractEnumNamedValues(chType)
	if !valid {
		return nil, &Error{
			ColumnType: string(chType),
			Err:        errors.New("invalid Enum"),
		}
	}

	if enumType == enum8Type {
		enum := Enum8{
			iv:     make(map[string]proto.Enum8, len(values)),
			vi:     make(map[proto.Enum8]string, len(values)),
			chType: chType,
			name:   name,
		}
		for i := range values {
			v := int8(indexes[i])
			enum.iv[values[i]] = proto.Enum8(v)
			enum.vi[proto.Enum8(v)] = values[i]

			enum.enumValuesBitset[uint8(v)>>6] |= 1 << (v & 63)
		}
		return &enum, nil
	}
	enum := Enum16{
		iv:     make(map[string]proto.Enum16, len(values)),
		vi:     make(map[proto.Enum16]string, len(values)),
		chType: chType,
		name:   name,
		// to be updated below, when ranging over all index/enum values
		minEnum: math.MaxInt16,
		maxEnum: math.MinInt16,
	}

	for i := range values {
		k := int16(indexes[i])
		enum.iv[values[i]] = proto.Enum16(k)
		enum.vi[proto.Enum16(k)] = values[i]
		if k < enum.minEnum {
			enum.minEnum = k
		}
		if k > enum.maxEnum {
			enum.maxEnum = k
		}
	}
	enum.continuous = (enum.maxEnum-enum.minEnum)+1 == int16(len(enum.vi))
	return &enum, nil
}

const (
	enum8Type = "Enum8"
	E
	enum16Type = "Enum16"
)

func extractEnumNamedValues(chType Type) (typ string, values []string, indexes []int, valid bool) {
	src := []byte(chType)

	var bracketOpen, stringOpen bool
	// literalBase is 16 or 2 inside a hexadecimal (x'61') or binary
	// (b'01100001') string literal, and 0 inside a plain one.
	var literalBase int

	var foundName []byte
	var indexFound bool
	var valueFound bool
	var valueIndex = 0

	for c := 0; c < len(src); c++ {
		token := src[c]

		switch {
		// open bracket found, capture the type
		case token == '(' && !stringOpen:
			typ = string(src[:c])

			// Ignore everything captured as non-enum type
			if typ != enum8Type && typ != enum16Type {
				return
			}

			bracketOpen = true
		// when inside a bracket, we can start capture value inside single quotes
		case bracketOpen && token == '\'' && !stringOpen:
			foundName = foundName[:0]
			stringOpen = true
			literalBase = stringLiteralBase(src, c)
		// close the string and capture the value
		case token == '\'' && stringOpen:
			stringOpen = false
			valueFound = true
			if literalBase != 0 {
				decoded, ok := decodeHexOrBinLiteral(foundName, literalBase)
				if !ok {
					return
				}
				foundName = append(foundName[:0], decoded...)
			}
		// escape character, decode the character that follows it. Only a plain
		// label has escapes: in a hexadecimal or binary literal a backslash is
		// not a digit, so the label is not valid, as on the server.
		case token == '\\' && stringOpen && literalBase == 0:
			c++
			if c < len(src) {
				foundName = append(foundName, unescapeEnumChar(src[c]))
			}
		case stringOpen:
			foundName = append(foundName, token)
		// capture optional index. `=` token is followed with an integer index
		case token == '=' && !stringOpen:
			if !valueFound {
				return
			}
			indexStart := c + 1
			// find the end of the index, it's either a comma or a closing bracket
			for _, token := range src[indexStart:] {
				if token == ',' || token == ')' {
					break
				}
				c++
			}

			idx, err := parseEnumNumber(string(bytes.TrimSpace(src[indexStart : c+1])))
			if err != nil {
				return
			}
			valueIndex = idx
			indexFound = true
		// capture the value and index when a comma or closing bracket is found
		case (token == ',' || token == ')') && !stringOpen:
			if !valueFound {
				return
			}
			// if no index was found for current value, increment the value index
			// e.g. Enum8('a','b') is equivalent to Enum8('a'=1,'b'=2)
			// or Enum8('a'=3,'b') is equivalent to Enum8('a'=3,'b'=4)
			// so if no index is provided, we increment the value index
			if !indexFound {
				valueIndex++
			}

			// if the index is out of range, return
			if (typ == enum8Type && valueIndex > math.MaxUint8) ||
				(typ == enum16Type && valueIndex > math.MaxUint16) {
				return
			}

			indexes = append(indexes, valueIndex)
			values = append(values, string(foundName))
			indexFound = false
			valueFound = false
		}
	}

	// Enum type must have at least one value
	if len(indexes) == 0 {
		return
	}

	valid = true
	return
}

// stringLiteralBase returns 16 if the quote at src[quote] opens a hexadecimal
// string literal (x'...' or X'...'), 2 if it opens a binary one (b'...' or
// B'...'), and 0 otherwise. The prefix must start a token.
func stringLiteralBase(src []byte, quote int) int {
	if quote < 1 {
		return 0
	}
	if quote >= 2 {
		switch src[quote-2] {
		case '(', ',', ' ', '\t', '\n', '\r', '\f', '\v':
		default:
			return 0
		}
	}
	switch src[quote-1] {
	case 'x', 'X':
		return 16
	case 'b', 'B':
		return 2
	}
	return 0
}

// decodeHexOrBinLiteral returns the bytes of the digits of a hexadecimal
// (base 16, two digits for each byte) or binary (base 2, eight digits for each
// byte) string literal, as the server reads them (hexStringDecode and
// binStringDecode in ClickHouse): digits left over in front of the whole bytes
// make one more byte, padded with zeros on the left. For binary digits that
// byte is dropped when it is zero and whole bytes follow it, so b'0' is one
// zero byte but b'001100001' is "a". It reports false if a digit is not valid,
// which the server rejects too.
func decodeHexOrBinLiteral(digits []byte, base int) ([]byte, bool) {
	width := 2
	if base == 2 {
		width = 8
	}
	out := make([]byte, 0, (len(digits)+width-1)/width)
	if lead := len(digits) % width; lead != 0 {
		b, err := strconv.ParseUint(string(digits[:lead]), base, 8)
		if err != nil {
			return nil, false
		}
		if base != 2 || b != 0 || lead == len(digits) {
			out = append(out, byte(b))
		}
		digits = digits[lead:]
	}
	for i := 0; i < len(digits); i += width {
		b, err := strconv.ParseUint(string(digits[i:i+width]), base, 8)
		if err != nil {
			return nil, false
		}
		out = append(out, byte(b))
	}
	return out, true
}

// parseEnumNumber parses the number of an Enum member as the server does: an
// optional sign, then decimal digits, a 0x or 0X prefix and hexadecimal
// digits, or a 0b or 0B prefix and binary digits. An underscore may separate
// two decimal digits (1_000). A leading zero does not mean octal: 010 is ten.
func parseEnumNumber(s string) (int, error) {
	digits, sign := s, ""
	if len(digits) > 0 && (digits[0] == '+' || digits[0] == '-') {
		digits, sign = digits[1:], digits[:1]
	}
	base := 10
	if len(digits) > 2 && digits[0] == '0' {
		switch digits[1] {
		case 'x', 'X':
			base, digits = 16, digits[2:]
		case 'b', 'B':
			base, digits = 2, digits[2:]
		}
	}
	if strings.Contains(digits, "_") {
		for i := 0; i < len(digits); i++ {
			if digits[i] == '_' && (base != 10 || i == 0 || i == len(digits)-1 || digits[i-1] == '_') {
				return 0, fmt.Errorf("invalid Enum number %q", s)
			}
		}
		digits = strings.ReplaceAll(digits, "_", "")
	}
	if digits == "" || digits[0] == '+' || digits[0] == '-' {
		return 0, fmt.Errorf("invalid Enum number %q", s)
	}
	n, err := strconv.ParseInt(sign+digits, base, strconv.IntSize)
	if err != nil {
		return 0, err
	}
	return int(n), nil
}

// unescapeEnumChar returns the character that the escape sequence \c stands
// for in an Enum name. The server writes control characters in the type name
// as \b, \f, \n, \r, \t and \0. Any other character, like a quote or a
// backslash, stands for itself.
func unescapeEnumChar(c byte) byte {
	switch c {
	case 'b':
		return '\b'
	case 'f':
		return '\f'
	case 'n':
		return '\n'
	case 'r':
		return '\r'
	case 't':
		return '\t'
	case '0':
		return 0
	}
	return c
}
