package clickhouse

import (
	std_driver "database/sql/driver"
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

var (
	ErrInvalidTimezone = errors.New("invalid timezone value")
)

// Named gives a query argument a name. It works with both placeholder
// styles: with server-side query parameters (`{name:Type}`) the value is
// sent to the server separately from the query, with client-side binding
// (`@name`) it is written into the query text as a SQL literal.
//
// Either way, a time.Time keeps the moment it points to, whatever timezone
// it or the target carries: query parameters send it as epoch seconds, and
// client-side binding emits a SQL form that carries the zone when it needs
// to. On the query-parameter path, sub-second precision is kept when the
// value has any — fine for `DateTime64`, but a plain `DateTime` parameter
// rejects fractions. Use DateNamed to choose the precision yourself.
func Named(name string, value any) driver.NamedValue {
	return driver.NamedValue{
		Name:  name,
		Value: value,
	}
}

type TimeUnit uint8

const (
	Seconds TimeUnit = iota
	MilliSeconds
	MicroSeconds
	NanoSeconds
)

type GroupSet struct {
	Value []any
}

type ArraySet []any

// DateNamed is Named for a time.Time with the precision chosen by you
// instead of inferred from the value: the scale decides how many fractional
// digits are sent (Seconds none, MilliSeconds 3, and so on), and anything
// finer is dropped. Pick the scale that matches the parameter's type —
// Seconds for `DateTime`, MilliSeconds for `DateTime64(3)`. Like Named, the
// moment the value points to is preserved regardless of timezones.
func DateNamed(name string, value time.Time, scale TimeUnit) driver.NamedDateValue {
	return driver.NamedDateValue{
		Name:  name,
		Value: value,
		Scale: uint8(scale),
	}
}

func bind(tz *time.Location, query string, args ...any) (string, error) {
	if len(args) == 0 {
		return query, nil
	}
	var (
		haveNumeric    bool
		havePositional bool
	)

	allArgumentsNamed, err := checkAllNamedArguments(args...)
	if err != nil {
		return "", err
	}

	if allArgumentsNamed {
		return bindNamed(tz, query, args...)
	}

	haveNumeric, havePositional = bindParamsFormats(query)
	if haveNumeric && havePositional {
		return "", ErrBindMixedParamsFormats
	}
	if haveNumeric {
		return bindNumeric(tz, query, args...)
	}
	return bindPositional(tz, query, args...)
}

func checkAllNamedArguments(args ...any) (bool, error) {
	var (
		haveNamed     bool
		haveAnonymous bool
	)
	for _, v := range args {
		switch v.(type) {
		case driver.NamedValue, driver.NamedDateValue:
			haveNamed = true
		default:
			haveAnonymous = true
		}
		if haveNamed && haveAnonymous {
			return haveNamed, ErrBindMixedParamsFormats
		}
	}
	return haveNamed, nil
}

// bindQuoteState tracks whether the scanner is currently inside a region of the
// query where bind placeholders ('?', '$N', '@name') must NOT be substituted: a
// quoted identifier (backtick, double quote, or Unicode double quote “…”), a
// string literal (single quote or Unicode single quote ‘…’), or a comment.
//
// ClickHouse comment syntax: single-line comments start with "--", "//", "#"
// or "#!" and run to the end of the line; block comments are delimited by "/*"
// and "*/" and may be nested.
//
// ClickHouse 24.5+ also supports Unicode-quoted strings (‘…’, U+2018..U+2019)
// and identifiers (“…”, U+201C..U+201D); inside them, neither backslash escapes
// nor doubled quotes are recognized.
type bindQuoteState struct {
	inBacktick      bool
	inSingle        bool
	inDouble        bool
	unicodeQuoteEnd byte // 0 inactive, 0x99 inside ‘…’, 0x9D inside “…”
	inLineComment   bool
	blockComment    int // nesting depth of /* */ comments (ClickHouse nests them)
	afterHeredoc    int // index just after the last heredoc that skipHeredoc skipped
}

// inProtectedContext reports whether the current position is inside a quoted
// identifier, string literal, or comment: any region where '?', '$N' and
// '@name' markers are part of the query text rather than bind placeholders.
func (s *bindQuoteState) inProtectedContext() bool {
	return s.inBacktick || s.inSingle || s.inDouble || s.unicodeQuoteEnd != 0 || s.inLineComment || s.blockComment > 0
}

// preservesEscapedQuestion reports whether the current position is inside a
// quoted identifier (backtick, double quote, or Unicode double quote), a
// Unicode-quoted string literal, or a comment. In these contexts the query text
// is passed through untouched, including any backslash that precedes a '?'.
// This is deliberately distinct from an ASCII single-quoted string literal,
// where "\?" is unescaped to a literal "?" for backward compatibility (see
// bindPositional).
func (s *bindQuoteState) preservesEscapedQuestion() bool {
	return s.inBacktick || s.inDouble || s.unicodeQuoteEnd != 0 || s.inLineComment || s.blockComment > 0
}

// update consumes the byte at pos and advances the quote/comment state. It
// returns the index of the last byte it consumed, which may be pos+1 when a
// two-byte token (a doubled quote delimiter, "--", "//", "/*" or "*/") or pos+2 when
// a three-byte UTF-8 Unicode quote delimiter is recognized so the caller's loop
// skips the remaining bytes. For ASCII quotes, doubled delimiters and backslash
// escapes keep the scanner inside the current quoted context.
func (s *bindQuoteState) update(query string, pos int) int {
	switch {
	case s.inLineComment:
		if query[pos] == '\n' {
			s.inLineComment = false
		}
	case s.blockComment > 0:
		// Block comments nest in ClickHouse, so track depth rather than a bool.
		switch {
		case query[pos] == '/' && pos+1 < len(query) && query[pos+1] == '*':
			s.blockComment++
			return pos + 1
		case query[pos] == '*' && pos+1 < len(query) && query[pos+1] == '/':
			s.blockComment--
			return pos + 1
		}
	case s.inBacktick:
		if query[pos] == '`' && !isEscaped(query, pos) {
			if pos+1 < len(query) && query[pos+1] == '`' {
				return pos + 1
			}
			s.inBacktick = false
		}
	case s.inSingle:
		if query[pos] == '\'' && !isEscaped(query, pos) {
			if pos+1 < len(query) && query[pos+1] == '\'' {
				return pos + 1
			}
			s.inSingle = false
		}
	case s.inDouble:
		if query[pos] == '"' && !isEscaped(query, pos) {
			if pos+1 < len(query) && query[pos+1] == '"' {
				return pos + 1
			}
			s.inDouble = false
		}
	case s.unicodeQuoteEnd != 0:
		if pos+2 < len(query) && query[pos] == 0xE2 && query[pos+1] == 0x80 && query[pos+2] == s.unicodeQuoteEnd {
			s.unicodeQuoteEnd = 0
			return pos + 2
		}
	default:
		// Raw context: a backslash-escaped delimiter does not open anything.
		if isEscaped(query, pos) {
			return pos
		}
		switch {
		case query[pos] == '`':
			s.inBacktick = true
		case query[pos] == '\'':
			s.inSingle = true
		case query[pos] == '"':
			s.inDouble = true
		case query[pos] == 0xE2 && pos+2 < len(query) && query[pos+1] == 0x80 && (query[pos+2] == 0x98 || query[pos+2] == 0x9C):
			s.unicodeQuoteEnd = query[pos+2] + 1
			return pos + 2
		case query[pos] == '#':
			// "#" and "#!" both start a single-line comment.
			s.inLineComment = true
		case query[pos] == '-' && pos+1 < len(query) && query[pos+1] == '-':
			s.inLineComment = true
			return pos + 1
		case query[pos] == '/' && pos+1 < len(query) && query[pos+1] == '/':
			// "//" starts a single-line comment, like "--".
			s.inLineComment = true
			return pos + 1
		case query[pos] == '/' && pos+1 < len(query) && query[pos+1] == '*':
			s.blockComment++
			return pos + 1
		}
	}
	return pos
}

// skipHeredoc returns the last byte of a complete dollar-quoted literal at pos,
// or pos if there is none. heredocEnd finds the literal, as it does for
// PrepareBatch, so both paths agree where a literal ends. It accepts empty and
// numeric tags and requires a matching closing tag. The checks here are special
// to binding: a literal does not start in a quoted region or a comment, after a
// backslash, or inside a bare word.
// Call this before recognizing placeholders: $1$ is a valid heredoc delimiter.
func (s *bindQuoteState) skipHeredoc(query string, pos int) int {
	if query[pos] != '$' || s.inProtectedContext() || isEscaped(query, pos) {
		return pos
	}
	if s.inBareWord(query, pos) {
		return pos
	}
	n := heredocEnd(query[pos:])
	if n == 0 {
		return pos
	}
	s.afterHeredoc = pos + n
	return pos + n - 1
}

// inBareWord reports whether the $ at pos is part of a bare word such as b$c$.
// The server lexer reads a bare word as one token: after its first word byte, it
// takes all the word bytes and $ bytes that follow. A literal cannot start inside
// a token. So the $ bytes that end at pos are part of a bare word only if a word
// byte comes before them. A lone $ is a token of its own.
// The closing tag of a literal ends its token, so the look-back stops at
// afterHeredoc. This lets a literal start right after another one: $$a$$$t$?$t$.
// A digit counts as a word byte here. The server ends a number before a $, so
// this check is wider than the server for a number that comes before a $.
func (s *bindQuoteState) inBareWord(query string, pos int) bool {
	start := pos
	for start > s.afterHeredoc && query[start-1] == '$' {
		start--
	}
	return start > s.afterHeredoc && isNameChar(query[start-1])
}

func isEscaped(query string, pos int) bool {
	backslashes := 0
	for i := pos - 1; i >= 0 && query[i] == '\\'; i-- {
		backslashes++
	}
	return backslashes%2 == 1
}

func isDigit(ch byte) bool {
	return ch >= '0' && ch <= '9'
}

// isNameChar reports whether ch is valid in a named placeholder (@name).
// ClickHouse allows dollar signs in identifier and parameter names.
func isNameChar(ch byte) bool {
	return ch == '_' || ch == '$' ||
		(ch >= '0' && ch <= '9') ||
		(ch >= 'a' && ch <= 'z') ||
		(ch >= 'A' && ch <= 'Z')
}

func bindParamsFormats(query string) (haveNumeric, havePositional bool) {
	var state bindQuoteState
	for i := 0; i < len(query); i++ {
		if end := state.skipHeredoc(query, i); end > i {
			i = end
			continue
		}
		if !state.inProtectedContext() {
			switch {
			case query[i] == '?' && (i == 0 || query[i-1] != '\\'):
				havePositional = true
			case query[i] == '$' && i+1 < len(query) && isDigit(query[i+1]):
				haveNumeric = true
			}
			if haveNumeric && havePositional {
				return haveNumeric, havePositional
			}
		}
		i = state.update(query, i)
	}
	return haveNumeric, havePositional
}

func bindPositional(tz *time.Location, query string, args ...any) (_ string, err error) {
	var (
		lastMatchIndex = -1 // Position of previous match for copying
		argIndex       = 0  // Index for the argument at current position
		buf            = make([]byte, 0, len(query))
		unbindCount    = 0 // Number of positional arguments that couldn't be matched
		state          bindQuoteState
	)

	for i := 0; i < len(query); i++ {
		if end := state.skipHeredoc(query, i); end > i {
			i = end
			continue
		}
		if query[i] == '?' {
			// Inside quoted identifiers, Unicode-quoted literals, or comments,
			// the text is passed through unchanged, including any backslash
			// that precedes the '?'.
			if state.preservesEscapedQuestion() {
				continue
			}
			if i > 0 && query[i-1] == '\\' {
				// Escaped "\?" becomes a literal "?" (the backslash is dropped).
				// Applies in raw and single-quoted contexts; kept for backward
				// compatibility.
				buf = append(buf, query[lastMatchIndex+1:i-1]...)
				buf = append(buf, '?')
				lastMatchIndex = i
				continue
			}
			if state.inSingle {
				// An unescaped '?' inside a string literal is verbatim.
				continue
			}

			// Copy all previous index to here characters
			buf = append(buf, query[lastMatchIndex+1:i]...)

			// Append the argument value
			if argIndex < len(args) {
				v := args[argIndex]
				if fn, ok := v.(std_driver.Valuer); ok {
					if v, err = callValuerValue(fn); err != nil {
						return "", err
					}
				}

				value, err := format(tz, Seconds, v)
				if err != nil {
					return "", err
				}

				buf = append(buf, value...)
				argIndex++
			} else {
				unbindCount++
			}

			lastMatchIndex = i
			continue
		}
		i = state.update(query, i)
	}

	// If there were no replacements, quick return without copying the string
	if lastMatchIndex < 0 {
		return query, nil
	}

	// Append the remainder
	buf = append(buf, query[lastMatchIndex+1:]...)

	if unbindCount > 0 {
		return "", fmt.Errorf("have no arg for param ? at last %d positions", unbindCount)
	}

	return string(buf), nil
}

func bindNumeric(tz *time.Location, query string, args ...any) (_ string, err error) {
	var (
		lastMatchIndex = -1
		unbind         = make(map[string]struct{})
		params         = make(map[string]string)
		buf            = make([]byte, 0, len(query))
		state          bindQuoteState
	)
	for i, v := range args {
		if fn, ok := v.(std_driver.Valuer); ok {
			if v, err = callValuerValue(fn); err != nil {
				return "", err
			}
		}
		val, err := format(tz, Seconds, v)
		if err != nil {
			return "", err
		}
		params[fmt.Sprintf("$%d", i+1)] = val
	}

	for i := 0; i < len(query); i++ {
		if end := state.skipHeredoc(query, i); end > i {
			i = end
			continue
		}
		if !state.inProtectedContext() && query[i] == '$' && i+1 < len(query) && isDigit(query[i+1]) {
			j := i + 2
			for j < len(query) && isDigit(query[j]) {
				j++
			}
			param := query[i:j]
			buf = append(buf, query[lastMatchIndex+1:i]...)
			if value, found := params[param]; found {
				buf = append(buf, value...)
			} else {
				unbind[param] = struct{}{}
			}
			lastMatchIndex = j - 1
			i = j - 1
			continue
		}
		i = state.update(query, i)
	}
	if lastMatchIndex < 0 {
		return query, nil
	}
	buf = append(buf, query[lastMatchIndex+1:]...)
	for param := range unbind {
		return "", fmt.Errorf("have no arg for %s param", param)
	}
	return string(buf), nil
}

var valuerType = reflect.TypeOf((*std_driver.Valuer)(nil)).Elem()

// callValuerValue returns vr.Value(), except that a nil pointer whose element
// type implements driver.Valuer binds as NULL, as in database/sql: calling the
// value-receiver method through the nil pointer would panic.
func callValuerValue(vr std_driver.Valuer) (std_driver.Value, error) {
	if rv := reflect.ValueOf(vr); rv.Kind() == reflect.Pointer &&
		rv.IsNil() &&
		rv.Type().Elem().Implements(valuerType) {
		return nil, nil
	}
	return vr.Value()
}

func bindNamed(tz *time.Location, query string, args ...any) (_ string, err error) {
	var (
		lastMatchIndex = -1
		unbind         = make(map[string]struct{})
		params         = make(map[string]string)
		buf            = make([]byte, 0, len(query))
		state          bindQuoteState
	)
	for _, v := range args {
		switch v := v.(type) {
		case driver.NamedValue:
			value := v.Value
			if fn, ok := v.Value.(std_driver.Valuer); ok {
				if value, err = callValuerValue(fn); err != nil {
					return "", err
				}
			}
			val, err := format(tz, Seconds, value)
			if err != nil {
				return "", err
			}
			params["@"+v.Name] = val
		case driver.NamedDateValue:
			val, err := format(tz, TimeUnit(v.Scale), v.Value)
			if err != nil {
				return "", err
			}
			params["@"+v.Name] = val
		}
	}

	// prevToken is the index of the last byte of the token before i: the last
	// byte that is not whitespace and not part of a comment, or -1.
	prevToken := -1
	accounts := isAccountStatement(query)
	for i := 0; i < len(query); i++ {
		if end := state.skipHeredoc(query, i); end > i {
			i = end
			prevToken = end
			continue
		}
		// A named placeholder is "@" followed by at least one name character, and
		// only counts outside of quoted identifiers, string literals and comments.
		// An "@" that is part of other syntax (the JSON subobject j.@a, the
		// account u1@localhost) is not a placeholder.
		if !state.inProtectedContext() && query[i] == '@' && i+1 < len(query) && isNameChar(query[i+1]) && !atContinuesToken(query, i, prevToken, accounts) {
			j := i + 1
			for j < len(query) && isNameChar(query[j]) {
				j++
			}
			param := query[i:j]
			buf = append(buf, query[lastMatchIndex+1:i]...)
			if value, found := params[param]; found {
				buf = append(buf, value...)
			} else {
				unbind[param] = struct{}{}
			}
			lastMatchIndex = j - 1
			i = j - 1
			prevToken = i
			continue
		}
		inComment := state.inLineComment || state.blockComment > 0
		end := state.update(query, i)
		if !inComment && !state.inLineComment && state.blockComment == 0 && !isSpace(query[i]) {
			prevToken = end
		}
		i = end
	}

	// If there were no replacements, quick return without copying the string.
	if lastMatchIndex < 0 {
		return query, nil
	}
	buf = append(buf, query[lastMatchIndex+1:]...)
	for param := range unbind {
		return "", fmt.Errorf("have no arg for %q param", param)
	}
	return string(buf), nil
}

// atContinuesToken reports whether the "@" at pos is part of the syntax around
// it rather than a placeholder. prevToken is the index of the last byte of the
// token before pos, skipping whitespace and comments, or -1. The caller only
// calls this outside quoted text and comments.
//
//   - After a dot, "@" starts a JSON subobject path: j.@a reads the subobject a
//     of j. The server skips whitespace and comments between the tokens, so
//     j. @a and j./* c */@a are the same path.
//   - In a statement that names accounts (see isAccountStatement), an "@" right
//     after a name or a closing quote joins a user name and a host:
//     u1@localhost, 'u1'@localhost. A keyword such as BY or LIKE right before
//     the "@" is not a user name, so BY@pw and LIKE@pattern stay placeholders,
//     unless the keyword stands where the statement names an account
//     (see namesAccountAt), as in CREATE USER name@localhost.
//
// Everywhere else an "@" right after a word is a placeholder, as in
// SELECT 'abc' LIKE@pattern.
func atContinuesToken(query string, pos, prevToken int, accounts bool) bool {
	if prevToken >= 0 && query[prevToken] == '.' {
		return true
	}
	if !accounts || pos == 0 || prevToken != pos-1 {
		return false
	}
	switch prev := query[pos-1]; prev {
	case '\'', '"', '`':
		// An escaped quote outside quoted text opens and closes nothing.
		return !isEscaped(query, pos-1)
	default:
		if !isNameChar(prev) {
			return false
		}
		start := pos - 1
		for start > 0 && isNameChar(query[start-1]) {
			start--
		}
		if _, keyword := keywordsBeforeValue[strings.ToUpper(query[start:pos])]; !keyword {
			return true
		}
		// A keyword can also be an unquoted user name, as in
		// CREATE USER name@localhost. It is one when it stands where the
		// statement names an account.
		return namesAccountAt(query, start)
	}
}

// accountIntroducers lists words after which an access statement names an
// account: CREATE USER name@h, DROP USER IF EXISTS name@h, GRANT r TO all@h,
// REVOKE r FROM name@h, EXECUTE AS name@h, DEFAULT ROLE ALL EXCEPT name@h.
// FOR and REPLACE are not here: they are only introducers in SHOW GRANTS FOR
// and CREATE USER OR REPLACE (see namesAccountAt), and elsewhere, as in
// db.replace or db.for as a table name, they must not be read as introducers.
var accountIntroducers = map[string]struct{}{
	"USER": {}, "USERS": {}, "ROLE": {}, "ROLES": {}, "TO": {}, "FROM": {},
	"EXISTS": {}, "AS": {}, "EXCEPT": {}, "GRANTEES": {},
}

// skipSpaceAndCommentsBackward returns the index just before pos after
// skipping whitespace and comments backwards: block comments (nested, ending
// in "*/") and line comments ("--" or "#" to the end of the line, which the
// caller has crossed by skipping the newline that ends them). It stops at
// the last byte of the token before pos.
func skipSpaceAndCommentsBackward(query string, pos int) int {
	for pos > 0 {
		sawNewline := false
		for pos > 0 && isSpace(query[pos-1]) {
			if query[pos-1] == '\n' {
				sawNewline = true
			}
			pos--
		}
		if pos == 0 {
			return 0
		}
		// A line comment can precede a token only across its ending newline,
		// so look for one before the block check: a line comment swallows a
		// "*/" inside it. The search scans the line forwards so that a "--"
		// or "#" inside a string or an earlier block comment is not mistaken
		// for the comment that ends the line.
		if sawNewline {
			if start, ok := lineCommentStartBefore(query, pos); ok {
				pos = start
				continue
			}
		}
		if pos >= 2 && query[pos-2:pos] == "*/" {
			if start, ok := blockCommentStartBackward(query, pos); ok {
				pos = start
				continue
			}
		}
		return pos
	}
	return pos
}

// blockCommentStartBackward returns the index of the "/*" that opens the
// block comment ending at pos, counting nested comments backwards.
func blockCommentStartBackward(query string, pos int) (int, bool) {
	depth := 0
	for i := pos; i >= 2; {
		switch query[i-2 : i] {
		case "*/":
			depth++
			i -= 2
			continue
		case "/*":
			depth--
			i -= 2
			if depth == 0 {
				return i, true
			}
			continue
		}
		i--
	}
	return 0, false
}

// lineCommentStartBefore returns the index where the line comment on the line
// ending at pos starts ("--" or "#"), scanning that line forwards and
// ignoring markers inside quoted text or a block comment on the line.
func lineCommentStartBefore(query string, pos int) (int, bool) {
	start := pos
	for start > 0 && query[start-1] != '\n' {
		start--
	}
	var state bindQuoteState
	for i := start; i < pos; i++ {
		if !state.inProtectedContext() && (query[i] == '#' || strings.HasPrefix(query[i:pos], "--")) {
			return i, true
		}
		i = state.update(query, i)
	}
	return 0, false
}

// previousWord returns the start and end (exclusive) of the bare word before
// end, skipping whitespace and comments backwards. ok is false when no bare
// word precedes end.
func previousWord(query string, end int) (int, int, bool) {
	pos := skipSpaceAndCommentsBackward(query, end)
	if pos == 0 || !isNameChar(query[pos-1]) {
		return 0, 0, false
	}
	start := pos
	for start > 0 && isNameChar(query[start-1]) {
		start--
	}
	return start, pos, true
}

// namesAccountAt reports whether the word starting at start stands where an
// access statement names an account: after a comma in a list of accounts or
// after one of accountIntroducers. FOR counts only after GRANTS (SHOW GRANTS
// FOR name@h) and REPLACE only after USER OR (CREATE USER OR REPLACE
// name@h), so a table named db.for or db.replace is not an introducer.
func namesAccountAt(query string, start int) bool {
	pos := skipSpaceAndCommentsBackward(query, start)
	if pos == 0 {
		return false
	}
	if query[pos-1] == ',' {
		return true
	}
	begin := pos
	for begin > 0 && isNameChar(query[begin-1]) {
		begin--
	}
	if begin == pos {
		return false
	}
	switch strings.ToUpper(query[begin:pos]) {
	case "FOR":
		prevStart, prevEnd, ok := previousWord(query, begin)
		return ok && strings.ToUpper(query[prevStart:prevEnd]) == "GRANTS"
	case "REPLACE":
		orStart, orEnd, ok := previousWord(query, begin)
		if !ok || strings.ToUpper(query[orStart:orEnd]) != "OR" {
			return false
		}
		userStart, userEnd, ok := previousWord(query, orStart)
		return ok && strings.ToUpper(query[userStart:userEnd]) == "USER"
	}
	_, ok := accountIntroducers[strings.ToUpper(query[begin:pos])]
	return ok
}

// keywordsBeforeValue lists keywords that can come right before a value in a
// statement that names accounts, such as IDENTIFIED BY@pw or HOST LIKE@pattern.
// A word in this list right before an "@" is not a user name, so the "@" starts
// a placeholder.
var keywordsBeforeValue = map[string]struct{}{
	"ALL": {}, "AND": {}, "ANY": {}, "AS": {}, "BETWEEN": {}, "BY": {},
	"CASE": {}, "CONST": {}, "ELSE": {}, "EXCEPT": {}, "FOR": {}, "FROM": {},
	"ILIKE": {}, "IN": {}, "INTERVAL": {}, "IP": {}, "IS": {}, "LIKE": {},
	"MAX": {}, "MIN": {}, "NAME": {}, "NOT": {}, "ON": {}, "OR": {},
	"REGEXP": {}, "SELECT": {}, "THEN": {}, "TO": {}, "UNTIL": {},
	"USING": {}, "WHEN": {}, "WHERE": {}, "WITH": {},
}

// isAccountStatement reports whether query is an access control statement,
// the only kind of statement that names accounts as user@host: CREATE, ALTER,
// DROP or MOVE of a user, role, quota, row policy or settings profile, GRANT,
// REVOKE, SHOW GRANTS, SHOW CREATE of an access entity, SET DEFAULT ROLE and
// EXECUTE AS.
func isAccountStatement(query string) bool {
	words := leadingWords(query, 3)
	if len(words) == 0 {
		return false
	}
	accessEntity := func(i int) bool {
		if i >= len(words) {
			return false
		}
		switch words[i] {
		case "USER", "USERS", "ROLE", "ROLES", "QUOTA", "QUOTAS", "POLICY", "POLICIES",
			"ROW", "SETTINGS", "PROFILE", "PROFILES":
			return true
		}
		return false
	}
	switch words[0] {
	case "GRANT", "REVOKE":
		return true
	case "CREATE", "ALTER", "DROP", "MOVE":
		return accessEntity(1)
	case "SHOW":
		return len(words) > 1 && (words[1] == "GRANTS" || words[1] == "ACCESS" ||
			(words[1] == "CREATE" && accessEntity(2)))
	case "SET":
		return len(words) > 1 && words[1] == "DEFAULT"
	case "EXECUTE":
		return len(words) > 1 && words[1] == "AS"
	}
	return false
}

// leadingWords returns up to n bare words at the start of query, in upper
// case, skipping whitespace and comments. It stops at the first token that is
// not a bare word.
func leadingWords(query string, n int) []string {
	var words []string
	i := 0
	for i < len(query) && len(words) < n {
		switch {
		case isSpace(query[i]):
			i++
		case query[i] == '#' || strings.HasPrefix(query[i:], "--"):
			for i < len(query) && query[i] != '\n' {
				i++
			}
		case strings.HasPrefix(query[i:], "/*"):
			depth := 0
			for i < len(query) {
				if strings.HasPrefix(query[i:], "/*") {
					depth++
					i += 2
				} else if strings.HasPrefix(query[i:], "*/") {
					depth--
					i += 2
					if depth == 0 {
						break
					}
				} else {
					i++
				}
			}
		case isNameChar(query[i]) && !isDigit(query[i]):
			start := i
			for i < len(query) && isNameChar(query[i]) {
				i++
			}
			words = append(words, strings.ToUpper(query[start:i]))
		default:
			return words
		}
	}
	return words
}

// isSpace reports whether ch is whitespace that separates tokens.
func isSpace(ch byte) bool {
	switch ch {
	case ' ', '\t', '\n', '\r', '\f', '\v':
		return true
	}
	return false
}

func formatTime(tz *time.Location, scale TimeUnit, value time.Time) (string, error) {
	locVal := value.Location().String()

	switch locVal {
	case "Local", "":
		// It's required to pass timestamp as string due to decimal overflow for higher precision,
		// but zero-value string "toDateTime('0')" will be not parsed by ClickHouse.
		if value.Unix() == 0 {
			return "toDateTime(0)", nil
		}

		switch scale {
		case Seconds:
			return fmt.Sprintf("toDateTime('%d')", value.Unix()), nil
		case MilliSeconds:
			return fmt.Sprintf("toDateTime64('%d', 3)", value.UnixMilli()), nil
		case MicroSeconds:
			return fmt.Sprintf("toDateTime64('%d', 6)", value.UnixMicro()), nil
		case NanoSeconds:
			return fmt.Sprintf("toDateTime64('%d', 9)", value.UnixNano()), nil
		}
	case tz.String():
		if scale == Seconds {
			return value.Format("toDateTime('2006-01-02 15:04:05')"), nil
		}
		return fmt.Sprintf("toDateTime64('%s', %d)", value.Format(fmt.Sprintf("2006-01-02 15:04:05.%0*d", int(scale*3), 0)), int(scale*3)), nil
	}

	// Escape the timezone string (timezone may contain malicious SQL query)
	escapedTimezone := stringQuoteReplacer.Replace(locVal)
	if locVal != escapedTimezone {
		return "", fmt.Errorf("%w: %q", ErrInvalidTimezone, locVal)
	}

	if scale == Seconds {
		return fmt.Sprintf("toDateTime('%s', '%s')", value.Format("2006-01-02 15:04:05"), escapedTimezone), nil
	}
	return fmt.Sprintf("toDateTime64('%s', %d, '%s')", value.Format(fmt.Sprintf("2006-01-02 15:04:05.%0*d", int(scale*3), 0)), int(scale*3), escapedTimezone), nil
}

// Escape order: backslash first so later replacements are not re-escaped.
// NUL is written as \0 so binary String values survive client-side bind.
var stringQuoteReplacer = strings.NewReplacer(`\`, `\\`, `'`, `\'`, "\x00", `\0`)

// formatMode says which syntax formatValue should produce. A value spliced
// into the query text needs SQL syntax; a server-side query parameter needs
// the text format the server parses instead. The two disagree for bools,
// maps, floats, and times, so the caller has to pick one.
type formatMode uint8

const (
	// formatSQL produces SQL literals for client-side binding (the ?, $1,
	// and @name placeholders): bools as 1/0, maps as map('k', v), floats as
	// cast(..., 'Float64'), times as toDateTime(...).
	formatSQL formatMode = iota
	// formatParamText produces the text format the server expects for
	// {name:Type} query parameters: bools as true/false, maps as {'k':v},
	// floats as plain numbers, times as quoted epoch seconds like
	// '1577934245' (see formatTimeParam). The server parses these values
	// with the declared type's text reader, which does not understand SQL
	// function syntax.
	formatParamText
)

// format turns v into a SQL literal for client-side binding, where
// placeholders like `?`, `$1`, and `@name` are replaced directly in the query
// text. Server-side query parameters need formatParamText instead.
func format(tz *time.Location, scale TimeUnit, v any) (string, error) {
	return formatValue(tz, scale, v, formatSQL)
}

// formatDuration renders a time.Duration as a quoted ClickHouse Time/Time64
// literal: 'HH:MM:SS' or 'HH:MM:SS.frac' with trailing fractional zeros
// trimmed. It returns the quoted form directly, like formatTime does with
// its toDateTime('...') wrapper, so the API is consistent.
func formatDuration(d time.Duration) string {
	return "'" + stringQuoteReplacer.Replace(formatDurationBody(d)) + "'"
}

// formatDurationBody is the unquoted Time/Time64 text. Top-level {name:Time}
// query parameters send this raw; client-side bind wraps it in quotes.
func formatDurationBody(d time.Duration) string {
	sign := ""
	u := uint64(d)
	if d < 0 {
		sign = "-"
		u = -u
	}
	hours := u / uint64(time.Hour)
	u -= hours * uint64(time.Hour)
	mins := u / uint64(time.Minute)
	u -= mins * uint64(time.Minute)
	secs := u / uint64(time.Second)
	frac := u % uint64(time.Second)
	if frac == 0 {
		return fmt.Sprintf("%s%02d:%02d:%02d", sign, hours, mins, secs)
	}
	fracStr := strings.TrimRight(fmt.Sprintf("%09d", frac), "0")
	return fmt.Sprintf("%s%02d:%02d:%02d.%s", sign, hours, mins, secs, fracStr)
}

// formatValue turns v into a string in the given mode. The mode carries down
// into nested values, so a bool or map keeps its formatting at any depth.
//
// In formatParamText mode, values come out quoted the way the server expects
// them *inside* a composite type. Top-level String and DateTime parameters
// must be sent raw instead — bindQueryOrAppendParameters takes care of those
// before calling here.
func formatValue(tz *time.Location, scale TimeUnit, v any, mode formatMode) (string, error) {
	return formatValueAt(tz, scale, v, mode, false)
}

func formatValueAt(tz *time.Location, scale TimeUnit, v any, mode formatMode, nested bool) (string, error) {
	quote := func(v string) string {
		return "'" + stringQuoteReplacer.Replace(v) + "'"
	}
	switch v := v.(type) {
	case nil:
		return "NULL", nil
	case string:
		return quote(v), nil
	case []byte:
		// Top-level []byte is a driver.Value for String (issue #1942).
		// A nil []byte is the driver.Value convention for SQL NULL.
		// Nested []uint8 is the same Go type and must stay Array(UInt8)
		// so map[K][]uint8 / Array(Array(UInt8)) keep working.
		if v == nil {
			return "NULL", nil
		}
		if !nested {
			return quote(string(v)), nil
		}
		values := make([]string, len(v))
		for i, b := range v {
			values[i] = strconv.FormatUint(uint64(b), 10)
		}
		return fmt.Sprintf("[%s]", strings.Join(values, ", ")), nil
	case time.Time:
		if mode == formatParamText {
			return quote(formatTimeParam(v)), nil
		}
		return formatTime(tz, scale, v)
	case *time.Time:
		if v == nil {
			return "NULL", nil
		}
		if mode == formatParamText {
			return quote(formatTimeParam(*v)), nil
		}
		return formatTime(tz, scale, *v)
	case time.Duration:
		// Must precede fmt.Stringer: Duration.String() is Go's "14h30m0s".
		// formatDuration already returns a quoted literal like formatTime.
		return formatDuration(v), nil
	case *time.Duration:
		if v == nil {
			return "NULL", nil
		}
		return formatDuration(*v), nil
	case bool:
		if mode == formatParamText {
			if v {
				return "true", nil
			}
			return "false", nil
		}
		if v {
			return "1", nil
		}
		return "0", nil
	case float32:
		return formatFloat(float64(v), 32, mode), nil
	case float64:
		return formatFloat(v, 64, mode), nil
	case GroupSet:
		val, err := join(tz, scale, v.Value, mode)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(%s)", val), nil
	case []GroupSet:
		val, err := join(tz, scale, v, mode)
		if err != nil {
			return "", err
		}
		return val, err
	case ArraySet:
		// An ArraySet of big.Int values gets the same single-type treatment as
		// a plain slice (see bigIntArray); otherwise join formats each element.
		if s, ok := bigIntArray(reflect.ValueOf(v), mode); ok {
			return s, nil
		}
		val, err := join(tz, scale, v, mode)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("[%s]", val), nil
	case big.Int:
		return formatBigInt(&v, mode)
	case *big.Int:
		if v == nil {
			return "NULL", nil
		}
		return formatBigInt(v, mode)
	case fmt.Stringer:
		if v := reflect.ValueOf(v); v.Kind() == reflect.Pointer &&
			v.IsNil() &&
			v.Type().Elem().Implements(reflect.TypeOf((*fmt.Stringer)(nil)).Elem()) {
			return "NULL", nil
		}
		return quote(v.String()), nil
	case column.OrderedMap:
		entries := make([]mapEntry, 0)
		for key := range v.Keys() {
			name, err := formatValueAt(tz, scale, key, mode, true)
			if err != nil {
				return "", err
			}
			value, _ := v.Get(key)
			val, err := formatValueAt(tz, scale, value, mode, true)
			if err != nil {
				return "", err
			}
			entries = append(entries, mapEntry{name, val})
		}
		return formatMap(entries, mode), nil
	case column.IterableOrderedMap:
		entries := make([]mapEntry, 0)
		iter := v.Iterator()
		for iter.Next() {
			key, value := iter.Key(), iter.Value()
			name, err := formatValueAt(tz, scale, key, mode, true)
			if err != nil {
				return "", err
			}
			val, err := formatValueAt(tz, scale, value, mode, true)
			if err != nil {
				return "", err
			}
			entries = append(entries, mapEntry{name, val})
		}
		return formatMap(entries, mode), nil
	}
	switch v := reflect.ValueOf(v); v.Kind() {
	case reflect.String:
		return quote(v.String()), nil
	case reflect.Slice, reflect.Array:
		// A slice whose elements are all big.Int renders with one wide-integer
		// conversion for the whole array (see bigIntArray); every other slice
		// formats element by element.
		if s, ok := bigIntArray(v, mode); ok {
			return s, nil
		}
		values := make([]string, 0, v.Len())
		for i := 0; i < v.Len(); i++ {
			val, err := formatValueAt(tz, scale, v.Index(i).Interface(), mode, true)
			if err != nil {
				return "", err
			}
			values = append(values, val)
		}
		return fmt.Sprintf("[%s]", strings.Join(values, ", ")), nil
	case reflect.Map: // map
		entries := make([]mapEntry, 0, v.Len())
		for _, key := range v.MapKeys() {
			name, err := formatValueAt(tz, scale, key.Interface(), mode, true)
			if err != nil {
				return "", err
			}
			val, err := formatValueAt(tz, scale, v.MapIndex(key).Interface(), mode, true)
			if err != nil {
				return "", err
			}
			entries = append(entries, mapEntry{name, val})
		}
		return formatMap(entries, mode), nil
	case reflect.Float32:
		return formatFloat(v.Float(), 32, mode), nil
	case reflect.Float64:
		return formatFloat(v.Float(), 64, mode), nil
	case reflect.Ptr:
		if v.IsNil() {
			return "NULL", nil
		}
		return formatValueAt(tz, scale, v.Elem().Interface(), mode, nested)
	}
	return fmt.Sprint(v), nil
}

// mapEntry is one already-formatted key/value pair of a map.
type mapEntry struct {
	key, value string
}

// formatMap joins formatted key/value pairs into a whole map: map('k', v)
// in SQL mode, {'k':v} in query-parameter text mode.
func formatMap(entries []mapEntry, mode formatMode) string {
	pairs := make([]string, len(entries))
	if mode == formatParamText {
		for i, e := range entries {
			pairs[i] = e.key + ":" + e.value
		}
		return "{" + strings.Join(pairs, ",") + "}"
	}
	for i, e := range entries {
		pairs[i] = e.key + ", " + e.value
	}
	return "map(" + strings.Join(pairs, ", ") + ")"
}

// formatFloat renders a float.
//
// In SQL mode it wraps the number in a CAST to the matching Float type.
// Without it, a value like 1.0 renders as the bare literal "1", which
// ClickHouse treats as an integer and later narrows, breaking typed float
// scans. NaN and infinities are quoted in the lowercase form ClickHouse
// accepts, since Go's "NaN" and "+Inf" are not valid SQL.
//
// In query-parameter text mode none of that applies: the parameter already
// has a declared type, and the server's text reader rejects cast(...) but
// happily takes plain numbers and bare nan/inf/-inf.
func formatFloat(f float64, bitSize int, mode formatMode) string {
	if mode == formatParamText {
		switch {
		case math.IsNaN(f):
			return "nan"
		case math.IsInf(f, 1):
			return "inf"
		case math.IsInf(f, -1):
			return "-inf"
		}
		return strconv.FormatFloat(f, 'g', -1, bitSize)
	}
	chType := "Float64"
	if bitSize == 32 {
		chType = "Float32"
	}
	switch {
	case math.IsNaN(f):
		return fmt.Sprintf("cast('nan', '%s')", chType)
	case math.IsInf(f, 1):
		return fmt.Sprintf("cast('inf', '%s')", chType)
	case math.IsInf(f, -1):
		return fmt.Sprintf("cast('-inf', '%s')", chType)
	}
	return fmt.Sprintf("cast(%s, '%s')", strconv.FormatFloat(f, 'g', -1, bitSize), chType)
}

// Bounds of ClickHouse's wide-integer types, used to pick the narrowest
// conversion that holds a big.Int exactly. Read-only after init.
var (
	int128Min  = new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 127))                // -2^127
	int128Max  = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 127), big.NewInt(1)) // 2^127-1
	uint128Max = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 128), big.NewInt(1)) // 2^128-1
	int256Min  = new(big.Int).Neg(new(big.Int).Lsh(big.NewInt(1), 255))                // -2^255
	int256Max  = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 255), big.NewInt(1)) // 2^255-1
	uint256Max = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 256), big.NewInt(1)) // 2^256-1
)

// formatBigInt renders a big.Int, the Go type behind Int128/UInt128/Int256/
// UInt256.
//
// In query-parameter text mode the {name:Type} placeholder already declares the
// type, so the server parses the bare decimal with the matching reader and the
// value stays exact.
//
// In SQL mode there is no declared type, and the server reads a bare decimal
// literal wider than 64 bits as Float64, losing precision (a WHERE on an Int128
// column then matches nothing). Wrapping the exact decimal in the narrowest
// wide-integer conversion that fits keeps both the value and an integer type,
// the same way times bind as toDateTime(...) and floats as cast(..., 'Float64').
func formatBigInt(v *big.Int, mode formatMode) (string, error) {
	if mode == formatParamText {
		return v.String(), nil
	}
	fn, err := bigIntConvFunc(v)
	if err != nil {
		return "", err
	}
	// big.Int.String is only an optional sign followed by digits, so it needs
	// no escaping inside the quotes.
	return fn + "('" + v.String() + "')", nil
}

// bigIntConvFunc returns the ClickHouse conversion function for the narrowest
// wide-integer type that holds v exactly, or an error if v fits none of them.
func bigIntConvFunc(v *big.Int) (string, error) {
	if v.Sign() >= 0 {
		switch {
		case v.Cmp(int128Max) <= 0:
			return "toInt128", nil
		case v.Cmp(uint128Max) <= 0:
			return "toUInt128", nil
		case v.Cmp(int256Max) <= 0:
			return "toInt256", nil
		case v.Cmp(uint256Max) <= 0:
			return "toUInt256", nil
		}
	} else {
		switch {
		case v.Cmp(int128Min) >= 0:
			return "toInt128", nil
		case v.Cmp(int256Min) >= 0:
			return "toInt256", nil
		}
	}
	return "", fmt.Errorf("big.Int value %s is out of range for Int128, UInt128, Int256 and UInt256", v.String())
}

// bigIntArray renders v — a slice or array — as one ClickHouse array literal
// when every element is a big.Int or *big.Int, using a single wide-integer
// conversion for all of them (see commonBigIntConvFunc). ok is false for any
// other slice, in query-parameter text mode (where the declared type already
// covers the array), or when no single wide type holds every element; the
// caller then formats the elements itself.
func bigIntArray(v reflect.Value, mode formatMode) (string, bool) {
	if mode != formatSQL {
		return "", false
	}
	fn, ok := commonBigIntConvFunc(v)
	if !ok {
		return "", false
	}
	values := make([]string, 0, v.Len())
	for i := 0; i < v.Len(); i++ {
		switch e := v.Index(i).Interface().(type) {
		case *big.Int:
			if e == nil {
				values = append(values, "NULL")
				continue
			}
			values = append(values, fn+"('"+e.String()+"')")
		case big.Int:
			values = append(values, fn+"('"+e.String()+"')")
		}
	}
	return fmt.Sprintf("[%s]", strings.Join(values, ", ")), true
}

// commonBigIntConvFunc reports whether every element of slice v is a big.Int or
// *big.Int and, if so, returns the single wide-integer conversion function that
// holds them all. ok is false when the elements are not all big.Int, when there
// is no non-nil element, or when no one wide-integer type holds every value; the
// caller then formats each element on its own.
//
// A slice binds as one array literal, so every element needs the same
// conversion. Choosing the narrowest type per value can mix e.g. toInt128 and
// toUInt256, which have no common ClickHouse type unless use_variant_as_common_type
// is on (off by default before 26.x) — [toUInt256('1'), toUInt256('...')] is a
// plain Array(UInt256), while [toInt128('1'), toUInt256('...')] makes
// WHERE ... IN ? fail.
//
// The unification is one level deep: mixed-magnitude big.Int values nested in a
// map, in a nested array, or in a tuple used as an IN set still get per-element
// conversions and can still hit NO_COMMON_TYPE.
func commonBigIntConvFunc(v reflect.Value) (string, bool) {
	var lo, hi *big.Int
	for i := 0; i < v.Len(); i++ {
		var b *big.Int
		switch e := v.Index(i).Interface().(type) {
		case *big.Int:
			b = e
		case big.Int:
			b = &e
		default:
			return "", false
		}
		if b == nil {
			continue
		}
		if lo == nil || b.Cmp(lo) < 0 {
			lo = b
		}
		if hi == nil || b.Cmp(hi) > 0 {
			hi = b
		}
	}
	if lo == nil {
		return "", false
	}
	// A non-negative range is held by the type of its largest value. A range
	// that includes a negative value needs a signed type wide enough for both
	// ends; if none is, fall back to per-element formatting.
	if lo.Sign() >= 0 {
		fn, err := bigIntConvFunc(hi)
		return fn, err == nil
	}
	switch {
	case lo.Cmp(int128Min) >= 0 && hi.Cmp(int128Max) <= 0:
		return "toInt128", true
	case lo.Cmp(int256Min) >= 0 && hi.Cmp(int256Max) <= 0:
		return "toInt256", true
	}
	return "", false
}

func join[E any](tz *time.Location, scale TimeUnit, values []E, mode formatMode) (string, error) {
	items := make([]string, len(values))
	for i := range values {
		val, err := formatValueAt(tz, scale, values[i], mode, true)
		if err != nil {
			return "", err
		}
		items[i] = val
	}
	return strings.Join(items, ", "), nil
}

func rebind(in []std_driver.NamedValue) []any {
	args := make([]any, 0, len(in))
	for _, v := range in {
		switch {
		case len(v.Name) != 0:
			args = append(args, driver.NamedValue{
				Name:  v.Name,
				Value: v.Value,
			})

		default:
			args = append(args, v.Value)
		}
	}
	return args
}
