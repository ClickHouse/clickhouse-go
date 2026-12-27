//go:build go1.27

package clickhouse

import (
	"database/sql"
	"database/sql/driver"
	"fmt"
	"io"
	"log/slog"
	"reflect"
	"strings"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
)

// With Go 1.27 and later, stdRows implements driver.RowsColumnScanner.
// database/sql then calls NextRow and ScanColumn instead of Next, so the
// driver sees the destination of each column. This lets an Enum8 or Enum16
// column give its number to a numeric or bool destination. With Next,
// database/sql only gets the Enum name and parses that name.
var _ driver.RowsColumnScanner = (*stdRows)(nil)

// NextRow advances to the next row. It returns io.EOF when there are no more rows.
func (r *stdRows) NextRow() error {
	if r.rows.Next() {
		return nil
	}
	if err := r.rows.Err(); err != nil {
		r.logger.Error("next rows error", slog.Any("error", err))
		return err
	}
	return io.EOF
}

// ScanColumn copies the value of column idx in the current row into dest.
func (r *stdRows) ScanColumn(scanCtx driver.ScanContext, idx int, dest any) error {
	if idx < 0 || idx >= len(r.rows.block.Columns) {
		return &OpError{
			Op:  "ScanColumn",
			Err: fmt.Errorf("column index %d out of range [0, %d)", idx, len(r.rows.block.Columns)),
		}
	}
	if number, ok := r.enumNumber(idx, dest); ok {
		return sql.ConvertAssign(scanCtx, dest, number)
	}
	value, err := r.columnValue(idx)
	if err != nil {
		return err
	}
	return sql.ConvertAssign(scanCtx, dest, value)
}

// enumNumber returns the number of an Enum8 or Enum16 value in column idx of the
// current row, when dest takes a number or a bool. It returns false for all other
// columns and destinations, and for NULL values.
func (r *stdRows) enumNumber(idx int, dest any) (int64, bool) {
	col := r.rows.block.Columns[idx]
	row := r.rows.row - 1
	if nullable, ok := col.(*column.Nullable); ok {
		if nullable.Row(row, true) == nil {
			return 0, false
		}
		col = nullable.Base()
	}
	switch col.(type) {
	case *column.Enum8, *column.Enum16:
	default:
		return 0, false
	}
	if !takesNumber(dest) {
		return 0, false
	}
	var number int64
	if err := col.ScanRow(&number, row); err != nil {
		return 0, false
	}
	return number, true
}

// takesNumber reports whether dest is a pointer to a number or a bool (at any
// pointer depth), or a sql.Null type for a number or a bool, such as
// sql.NullInt64 or sql.Null[int8]. Other sql.Scanner types get the Enum name,
// as before.
func takesNumber(dest any) bool {
	t := reflect.TypeOf(dest)
	if t == nil || t.Kind() != reflect.Pointer {
		return false
	}
	if _, ok := dest.(sql.Scanner); ok {
		// The sql.Null types keep their value in the first field.
		e := t.Elem()
		if e.Kind() != reflect.Struct || e.PkgPath() != "database/sql" || !strings.HasPrefix(e.Name(), "Null") || e.NumField() == 0 {
			return false
		}
		return isNumberOrBool(e.Field(0).Type.Kind())
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return isNumberOrBool(t.Kind())
}

func isNumberOrBool(k reflect.Kind) bool {
	switch k {
	case reflect.Bool,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		return true
	}
	return false
}
