package column

import (
	"strings"
)

// typeAliases maps the type names that the server reads case-insensitively, and
// the aliases of system.data_type_families, to the canonical type name. Keys are
// upper case with single spaces. Names that are case-sensitive on the server
// (Int64, String, ...) are not here, so "int64" stays an error.
var typeAliases = map[string]string{
	// Canonical names that the server reads in any letter case.
	"BOOL":       "Bool",
	"BOOLEAN":    "Bool",
	"DATE":       "Date",
	"DATE32":     "Date32",
	"DATETIME":   "DateTime",
	"DATETIME32": "DateTime",
	"DATETIME64": "DateTime64",
	"DECIMAL":    "Decimal",
	"DECIMAL32":  "Decimal32",
	"DECIMAL64":  "Decimal64",
	"DECIMAL128": "Decimal128",
	"DECIMAL256": "Decimal256",
	"ENUM":       "Enum",
	"JSON":       "JSON",
	"TIME":       "Time",
	"TIME64":     "Time64",

	// Aliases.
	"TIMESTAMP": "DateTime",

	"DEC":     "Decimal",
	"FIXED":   "Decimal",
	"NUMERIC": "Decimal",

	"BINARY": "FixedString",

	"FLOAT":            "Float32",
	"REAL":             "Float32",
	"SINGLE":           "Float32",
	"DOUBLE":           "Float64",
	"DOUBLE PRECISION": "Float64",

	"INET4": "IPv4",
	"INET6": "IPv6",

	"BYTE":           "Int8",
	"INT1":           "Int8",
	"INT1 SIGNED":    "Int8",
	"TINYINT":        "Int8",
	"TINYINT SIGNED": "Int8",

	"SMALLINT":        "Int16",
	"SMALLINT SIGNED": "Int16",

	"INT":              "Int32",
	"INT SIGNED":       "Int32",
	"INTEGER":          "Int32",
	"INTEGER SIGNED":   "Int32",
	"MEDIUMINT":        "Int32",
	"MEDIUMINT SIGNED": "Int32",

	"BIGINT":        "Int64",
	"BIGINT SIGNED": "Int64",
	"SIGNED":        "Int64",

	"INT1 UNSIGNED":    "UInt8",
	"TINYINT UNSIGNED": "UInt8",

	"SMALLINT UNSIGNED": "UInt16",
	"YEAR":              "UInt16",

	"INT UNSIGNED":       "UInt32",
	"INTEGER UNSIGNED":   "UInt32",
	"MEDIUMINT UNSIGNED": "UInt32",

	"BIGINT UNSIGNED": "UInt64",
	"BIT":             "UInt64",
	"SET":             "UInt64",
	"UNSIGNED":        "UInt64",

	"BINARY LARGE OBJECT":             "String",
	"BINARY VARYING":                  "String",
	"BLOB":                            "String",
	"BYTEA":                           "String",
	"CHAR":                            "String",
	"CHAR LARGE OBJECT":               "String",
	"CHAR VARYING":                    "String",
	"CHARACTER":                       "String",
	"CHARACTER LARGE OBJECT":          "String",
	"CHARACTER VARYING":               "String",
	"CLOB":                            "String",
	"LONGBLOB":                        "String",
	"LONGTEXT":                        "String",
	"MEDIUMBLOB":                      "String",
	"MEDIUMTEXT":                      "String",
	"NATIONAL CHAR":                   "String",
	"NATIONAL CHAR VARYING":           "String",
	"NATIONAL CHARACTER":              "String",
	"NATIONAL CHARACTER LARGE OBJECT": "String",
	"NATIONAL CHARACTER VARYING":      "String",
	"NCHAR":                           "String",
	"NCHAR LARGE OBJECT":              "String",
	"NCHAR VARYING":                   "String",
	"NVARCHAR":                        "String",
	"TEXT":                            "String",
	"TINYBLOB":                        "String",
	"TINYTEXT":                        "String",
	"VARBINARY":                       "String",
	"VARCHAR":                         "String",
	"VARCHAR2":                        "String",
}

// typeWithoutParams lists canonical types whose alias parameters the server
// ignores, such as the length of VARCHAR(255) or the display width of INT(11).
var typeWithoutParams = map[string]bool{
	"Bool": true, "String": true, "IPv4": true, "IPv6": true,
	"Float32": true, "Float64": true,
	"Int8": true, "Int16": true, "Int32": true, "Int64": true,
	"UInt8": true, "UInt16": true, "UInt32": true, "UInt64": true,
}

// canonicalTypeName returns the canonical name of a type name that is an alias
// or a case-insensitive name in another letter case, as the server resolves it:
// BIGINT is Int64, VARCHAR(255) is String, decimal(9, 2) is Decimal(9, 2),
// TIMESTAMP(3) is DateTime64(3) and DateTime32 is DateTime. Other names, and
// the names inside a wrapper such as Nullable(...), are returned unchanged:
// each wrapper resolves its own inner types.
func canonicalTypeName(t Type) Type {
	s := strings.TrimSpace(string(t))
	if s == "" || !isTypeNameStart(s[0]) {
		return t
	}

	// The family name runs up to the parameters. MySQL style names can have
	// words after them as well: BIGINT(20) UNSIGNED.
	family, params, rest := s, "", ""
	if open := strings.IndexByte(s, '('); open >= 0 {
		end := matchingParen(s, open)
		if end < 0 {
			return t
		}
		family, params, rest = s[:open], s[open:end+1], strings.TrimSpace(s[end+1:])
	}
	key := strings.ToUpper(strings.Join(strings.Fields(family), " "))
	if rest != "" {
		key += " " + strings.ToUpper(strings.Join(strings.Fields(rest), " "))
	}

	canonical, ok := typeAliases[key]
	if !ok {
		return t
	}
	switch {
	case typeWithoutParams[canonical]:
		params = ""
	case (canonical == "DateTime" || canonical == "Time") && params != "" && dateTimeScale(params) != "":
		// The server reads DateTime(3), TIMESTAMP(3), DateTime(3, 'UTC') and
		// Time(3) as DateTime64 and Time64, and a scale of 0 as DateTime and
		// Time: DateTime(0, 'UTC') is DateTime('UTC').
		if strings.Trim(dateTimeScale(params), "0") != "" {
			canonical += "64"
		} else {
			args := splitTypeArgs(params[1 : len(params)-1])[1:]
			params = ""
			if len(args) > 0 {
				params = "(" + strings.Join(args, ", ") + ")"
			}
		}
	case canonical == strings.TrimSpace(family) && rest == "":
		// Already the canonical name (DateTime('UTC'), JSON(...), Decimal(9, 2)).
		return t
	}
	return Type(canonical + params)
}

func isTypeNameStart(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'
}

// matchingParen returns the index of the parenthesis that closes s[open],
// skipping quoted text, or -1.
func matchingParen(s string, open int) int {
	depth := 0
	var quote byte
	for i := open; i < len(s); i++ {
		c := s[i]
		switch {
		case quote != 0:
			if c == '\\' {
				i++
			} else if c == quote {
				quote = 0
			}
		case c == '\'' || c == '`' || c == '"':
			quote = c
		case c == '(':
			depth++
		case c == ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

// dateTimeScale returns the first parameter in params when it is an integer, as
// the 3 in "(3)" or "(3, 'UTC')", and "" otherwise.
func dateTimeScale(params string) string {
	args := splitTypeArgs(params[1 : len(params)-1])
	if len(args) == 0 || args[0] == "" {
		return ""
	}
	for i := 0; i < len(args[0]); i++ {
		if args[0][i] < '0' || args[0][i] > '9' {
			return ""
		}
	}
	return args[0]
}

// splitTypeArgs splits the parameters of a type at the top-level commas,
// skipping quoted text and nested parentheses, and trims each one.
func splitTypeArgs(s string) []string {
	var args []string
	depth, start := 0, 0
	var quote byte
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case quote != 0:
			if c == '\\' {
				i++
			} else if c == quote {
				quote = 0
			}
		case c == '\'' || c == '`' || c == '"':
			quote = c
		case c == '(':
			depth++
		case c == ')':
			depth--
		case c == ',' && depth == 0:
			args = append(args, strings.TrimSpace(s[start:i]))
			start = i + 1
		}
	}
	if rest := strings.TrimSpace(s[start:]); rest != "" || len(args) > 0 {
		args = append(args, rest)
	}
	return args
}

// canonicalTypeString resolves the aliases in a type name and in the types
// inside its wrappers, and writes the parameters with ", " between them. Two
// names of the same type give the same string: Array(TEXT) and Array(String),
// Map(String,BIGINT) and Map(String, Int64). It is used to match a Dynamic
// variant; the columns themselves resolve their inner types on their own.
func canonicalTypeString(name string) string {
	s := strings.TrimSpace(string(canonicalTypeName(Type(name))))
	open := strings.IndexByte(s, '(')
	if open < 0 || matchingParen(s, open) != len(s)-1 {
		return s
	}
	family, args := s[:open], splitTypeArgs(s[open+1:len(s)-1])
	switch family {
	case "Nullable", "Array", "LowCardinality", "Map", "Variant":
		for i := range args {
			args[i] = canonicalTypeString(args[i])
		}
	case "SimpleAggregateFunction":
		for i := 1; i < len(args); i++ {
			args[i] = canonicalTypeString(args[i])
		}
	case "Tuple", "JSON":
		for i, arg := range args {
			args[i] = canonicalElement(family, arg)
		}
	case "Nested":
		// A Nested column reports its type as Array(Tuple(...)).
		for i, arg := range args {
			args[i] = canonicalElement("Tuple", arg)
		}
		return "Array(Tuple(" + strings.Join(args, ", ") + "))"
	}
	return family + "(" + strings.Join(args, ", ") + ")"
}

// canonicalElement resolves the type of a Tuple element ("a BIGINT" or
// "BIGINT") or a JSON typed path, splitting the name off the way the Tuple
// parser does. JSON settings and SKIP clauses are kept as they are.
func canonicalElement(family, arg string) string {
	if family == "JSON" && (strings.HasPrefix(arg, "SKIP") || strings.Contains(arg, "=")) {
		return arg
	}
	_, typ := splitTupleElement(arg)
	name := strings.TrimSpace(arg[:len(arg)-len(typ)])
	if name == "" {
		return canonicalTypeString(typ)
	}
	return name + " " + canonicalTypeString(typ)
}
