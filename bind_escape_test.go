package clickhouse

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIsEscaped(t *testing.T) {
	for _, tc := range []struct {
		name  string
		query string
		pos   int
		want  bool
	}{
		{"pos_zero_question_mark", "?", 0, false},
		{"pos_zero_backslash", `\`, 0, false},
		{"no_preceding_backslash", "a?", 1, false},
		{"one_backslash_at_start", `\?`, 1, true},
		{"one_backslash_mid_string", `a\?`, 2, true},
		{"two_backslashes_at_start", `\\?`, 2, false},
		{"two_backslashes_mid_string", `a\\?`, 3, false},
		{"three_backslashes_mid_string", `a\\\?`, 4, true},
		{"four_backslashes_mid_string", `a\\\\?`, 5, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isEscaped(tc.query, tc.pos))
		})
	}
}

func TestBindParamsFormats(t *testing.T) {
	for _, tc := range []struct {
		name           string
		query          string
		wantNumeric    bool
		wantPositional bool
	}{
		{"positional_at_index_zero", "?", false, true},
		{"escaped_question_mark_at_index_one", `\?`, false, false},
		{"double_backslash_before_question_mark", `SELECT \\?`, false, true},
		{"triple_backslash_before_question_mark", `SELECT \\\?`, false, false},
		{"escaped_question_mark_with_numeric_param", `SELECT \?, $1`, true, false},
		{"numeric_only", "SELECT $1", true, false},
		{"mixed_positional_then_numeric", "SELECT ?, $1", true, true},
		{"mixed_numeric_then_positional", "SELECT $1, ?", true, true},
		{"trailing_dollar_sign", "SELECT $", false, false},
		{"subtraction_before_positional", "SELECT a - ?", false, true},
		{"division_before_positional", "SELECT a / ?", false, true},
		{"question_mark_inside_single_quotes", "SELECT '?'", false, false},
		{"question_mark_inside_double_quotes", `SELECT "?"`, false, false},
		{"question_mark_inside_backticks", "SELECT `?`", false, false},
		{"question_mark_inside_line_comment", "SELECT 1 -- ?\n", false, false},
		{"question_mark_inside_hash_comment", "SELECT 1 # ?\n", false, false},
		{"question_mark_inside_nested_block_comment", "SELECT /* a /* ? */ ? */ 1", false, false},
		{"question_mark_inside_heredoc", "SELECT $$?$$", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotNumeric, gotPositional := bindParamsFormats(tc.query)
			assert.Equal(t, tc.wantNumeric, gotNumeric)
			assert.Equal(t, tc.wantPositional, gotPositional)
		})
	}
}

func TestBindPositionalEscapingAndQuoting(t *testing.T) {
	for _, tc := range []struct {
		name  string
		query string
		args  []any
		want  string
	}{
		{"insert_escaped_backslash_before_question_mark", `INSERT INTO t (id, pattern) VALUES (?, '\\?')`, []any{1}, `INSERT INTO t (id, pattern) VALUES (1, '\\?')`},
		{"insert_two_escaped_backslashes_before_question_mark", `INSERT INTO t (id, pattern) VALUES (?, '\\\\?')`, []any{1}, `INSERT INTO t (id, pattern) VALUES (1, '\\\\?')`},
		{"regex_match_literal_question_mark", `SELECT id FROM urls WHERE id = ? AND match(url, 'foo\\?bar')`, []any{42}, `SELECT id FROM urls WHERE id = 42 AND match(url, 'foo\\?bar')`},
		{"escaped_single_quote_and_escaped_backslash", `SELECT 'it\'s \\?', ?`, []any{7}, `SELECT 'it\'s \\?', 7`},
		{"positional_at_index_zero", "?", []any{1}, "1"},
		{"escaped_question_mark_at_index_zero", `\?`, []any{1}, "?"},
		{"triple_backslash_inside_single_quotes", `SELECT '\\\?', ?`, []any{5}, `SELECT '\\?', 5`},
		{"consecutive_escaped_question_marks", `SELECT '\?\?', ?`, []any{1}, `SELECT '??', 1`},
		{"even_then_odd_backslashes", `SELECT '\\?\?', ?`, []any{1}, `SELECT '\\??', 1`},
		{"escaped_backslash_before_closing_single_quote", `SELECT 'trailing\\', ?`, []any{3}, `SELECT 'trailing\\', 3`},
		{"escaped_backslash_before_closing_double_quote", `SELECT "trailing\\", ?`, []any{3}, `SELECT "trailing\\", 3`},
		{"escaped_backslash_before_closing_backtick", "SELECT `trailing\\\\`, ?", []any{3}, "SELECT `trailing\\\\`, 3"},
		{"escaped_single_quote_inside_string", `SELECT 'it\'s ?', ?`, []any{4}, `SELECT 'it\'s ?', 4`},
		{"escaped_double_quote_inside_identifier", `SELECT "a\"?", ?`, []any{4}, `SELECT "a\"?", 4`},
		{"escaped_backtick_inside_identifier", "SELECT `a\\`?`, ?", []any{4}, "SELECT `a\\`?`, 4"},
		{"doubled_quotes_in_all_quote_styles", "SELECT 'a''?', \"b\"\"?\", `c``?`, ?", []any{8}, "SELECT 'a''?', \"b\"\"?\", `c``?`, 8"},
		{"nested_block_comments_with_slash_and_star", "SELECT /* outer /* inner ? */ a / b * ? */ ?", []any{9}, "SELECT /* outer /* inner ? */ a / b * ? */ 9"},
		{"subtraction_and_division_before_positional", "SELECT a - ? / ? -- ?\n + ?", []any{1, 2, 3}, "SELECT a - 1 / 2 -- ?\n + 3"},
		{"escaped_backslash_in_comments_and_identifiers", "SELECT `col\\\\?`, \"col\\\\?\", ? -- \\\\?\n/* \\\\? */", []any{11}, "SELECT `col\\\\?`, \"col\\\\?\", 11 -- \\\\?\n/* \\\\? */"},
		{"escaped_backslash_before_raw_question_mark", `SELECT \\?`, []any{6}, `SELECT \\6`},
		{"escaped_quote_in_raw_context", `SELECT \' ?`, []any{12}, `SELECT \' 12`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := bind(time.UTC, tc.query, tc.args...)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestBindPositionalMissingArgs(t *testing.T) {
	for _, tc := range []struct {
		name      string
		query     string
		args      []any
		wantError string
	}{
		{"one_missing", "SELECT ?, ?", []any{1}, "last 1 positions"},
		{"two_missing", "SELECT ?, ?, ?", []any{1}, "last 2 positions"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := bind(time.UTC, tc.query, tc.args...)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantError)
		})
	}
}
