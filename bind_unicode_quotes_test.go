package clickhouse

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBindUnicodeQuotes(t *testing.T) {
	for _, tc := range []struct {
		name  string
		query string
		args  []any
		want  string
	}{
		// Basic placeholders inside Unicode single quotes (‘…’) and double quotes (“…”).
		{"single_positional", "SELECT ‘a?b’, ?", []any{7}, "SELECT ‘a?b’, 7"},
		{"single_numeric", "SELECT ‘$1’, $1", []any{7}, "SELECT ‘$1’, 7"},
		{"single_named", "SELECT ‘@n’, @n", []any{Named("n", 7)}, "SELECT ‘@n’, 7"},
		{"double_positional", "SELECT “a?b”, ?", []any{7}, "SELECT “a?b”, 7"},
		{"double_numeric", "SELECT “$1”, $1", []any{7}, "SELECT “$1”, 7"},
		{"double_named", "SELECT “@n”, @n", []any{Named("n", 7)}, "SELECT “@n”, 7"},

		// Mixed-format false positives: placeholder syntax inside Unicode quotes must not trigger mixed-format errors.
		{"single_mixed_question_and_numeric", "SELECT ‘?’, $1", []any{7}, "SELECT ‘?’, 7"},
		{"double_mixed_numeric_and_question", "SELECT “$1”, ?", []any{7}, "SELECT “$1”, 7"},

		// Escaped question mark stays verbatim inside both ‘…’ and “…”.
		{"single_escaped_question", `SELECT ‘a\?b’, ?`, []any{7}, `SELECT ‘a\?b’, 7`},
		{"double_escaped_question", `SELECT “a\?b”, ?`, []any{7}, `SELECT “a\?b”, 7`},

		// ASCII quotes and comment markers inside Unicode quotes do not leak out.
		{"single_with_ascii_quote_then_string_and_placeholder", "SELECT ‘it's’, 'what?', ?", []any{7}, "SELECT ‘it's’, 'what?', 7"},
		{"double_with_ascii_quote_then_string_and_placeholder", "SELECT “it's”, 'what?', ?", []any{7}, "SELECT “it's”, 'what?', 7"},
		{"single_with_quote_and_comment_then_placeholder", "SELECT ‘don't -- ?’, 'what?', ?", []any{7}, "SELECT ‘don't -- ?’, 'what?', 7"},
		{"double_with_block_comment_then_placeholder", "SELECT “a /* ?”, 'what?', ?", []any{7}, "SELECT “a /* ?”, 'what?', 7"},

		// Backslash before closing quote and doubled closing quote: neither escapes the close.
		{"single_backslash_before_close", `SELECT ‘a\’, ?`, []any{7}, `SELECT ‘a\’, 7`},
		{"single_doubled_close", "SELECT ‘a’’, ?", []any{7}, "SELECT ‘a’’, 7"},
		{"double_backslash_before_close", `SELECT “a\”, ?`, []any{7}, `SELECT “a\”, 7`},
		{"double_doubled_close", "SELECT “a””, ?", []any{7}, "SELECT “a””, 7"},

		// Mismatched Unicode quotes do not close each other.
		{"single_contains_double_quotes", "SELECT ‘“?”’, ?", []any{7}, "SELECT ‘“?”’, 7"},
		{"double_contains_single_quotes", "SELECT “‘?’”, ?", []any{7}, "SELECT “‘?’”, 7"},

		// Unterminated Unicode quotes and truncated UTF-8 sequences at EOF must not panic.
		{"unterminated_single_at_eof", "SELECT ?, ‘?", []any{7}, "SELECT 7, ‘?"},
		{"unterminated_double_at_eof", "SELECT ?, “?", []any{7}, "SELECT 7, “?"},
		{"truncated_1byte_e2_at_eof", "SELECT ?, \xE2", []any{7}, "SELECT 7, \xE2"},
		{"truncated_2byte_e2_80_at_eof", "SELECT ?, \xE2\x80", []any{7}, "SELECT 7, \xE2\x80"},
		{"unterminated_single_with_truncated_close_at_eof", "SELECT ?, ‘a\xE2\x80", []any{7}, "SELECT 7, ‘a\xE2\x80"},

		// Non-quote 0xE2 UTF-8 sequences and stray closing quotes do not enter Unicode quote state.
		{"non_quote_e2_minus_sign", "SELECT 5 \u2212 ?", []any{7}, "SELECT 5 \u2212 7"},
		{"stray_closing_single_quote", "SELECT ’, ?", []any{7}, "SELECT ’, 7"},
		{"stray_closing_double_quote", "SELECT ”, ?", []any{7}, "SELECT ”, 7"},

		// Opening Unicode quotes inside ASCII strings, comments, or heredocs open nothing.
		{"unicode_open_inside_ascii_string", "SELECT 'x‘', ?, ‘?’", []any{7}, "SELECT 'x‘', 7, ‘?’"},
		{"unicode_open_inside_block_comment", "SELECT /* ‘ */ ?", []any{7}, "SELECT /* ‘ */ 7"},
		{"unicode_open_inside_heredoc", "SELECT $$‘$$, ?", []any{7}, "SELECT $$‘$$, 7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := bind(time.UTC, tc.query, tc.args...)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}
