package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	chproto "github.com/ClickHouse/ch-go/proto"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// inputTransport is implemented by the transports that support InsertInput.
type inputTransport interface {
	insertInput(ctx context.Context, release nativeTransportRelease, query string, input chproto.Input, rows int) error
}

var (
	_ driver.InputInserter = (*clickhouse)(nil)
	_ inputTransport       = (*connect)(nil)
	_ inputTransport       = (*httpConnect)(nil)
)

// InsertInput sends input as a single block of the INSERT statement query.
// See driver.InputInserter for the full contract.
//
// Experimental: this API is experimental and may change or be removed in a
// future minor release.
func (ch *clickhouse) InsertInput(ctx context.Context, query string, input chproto.Input) error {
	rows, err := inputRows(input)
	if err != nil {
		return err
	}
	// Validate before acquiring, so that a bad call does not cost a pooled
	// connection.
	query, _, columns, err := extractNormalizedInsertQueryAndColumns(query)
	if err != nil {
		return err
	}
	if err := checkInputColumns(columns, input); err != nil {
		return err
	}
	if rows == 0 {
		return nil
	}
	conn, err := ch.acquire(ctx)
	if err != nil {
		return err
	}
	transport, ok := conn.(inputTransport)
	if !ok {
		ch.release(conn, nil)
		return fmt.Errorf("clickhouse: InsertInput: not supported by %T", conn)
	}
	conn.getLogger().Debug("executing input insert",
		slog.String("sql", query),
		slog.Int("columns", len(input)),
		slog.Int("rows", rows))
	return transport.insertInput(ctx, ch.release, query, input, rows)
}

// inputRows returns the row count of input, after checking that it has at
// least one column, unique column names and columns of equal length.
func inputRows(input chproto.Input) (int, error) {
	if len(input) == 0 {
		return 0, errors.New("clickhouse: InsertInput: input has no columns")
	}
	rows := input[0].Data.Rows()
	seen := make(map[string]struct{}, len(input))
	for _, col := range input {
		if _, ok := seen[col.Name]; ok {
			return 0, fmt.Errorf("clickhouse: InsertInput: input has more than one column %q", col.Name)
		}
		seen[col.Name] = struct{}{}
		if n := col.Data.Rows(); n != rows {
			return 0, fmt.Errorf("clickhouse: InsertInput: column %q has %d rows, but column %q has %d rows", col.Name, n, input[0].Name, rows)
		}
	}
	return rows, nil
}

// checkInputColumns checks that the INSERT statement lists the columns of
// input in the same order. The list is required: without it, the server by
// default drops block columns with unknown names and, over the native
// protocol, fills omitted columns with zero values instead of their DEFAULT
// expressions.
func checkInputColumns(columns []string, input chproto.Input) error {
	if len(columns) == 0 {
		return fmt.Errorf("clickhouse: InsertInput: the INSERT statement must list the columns of input, as in INSERT INTO t %s", input.Columns())
	}
	if len(columns) != len(input) {
		return fmt.Errorf("clickhouse: InsertInput: the INSERT statement lists %d columns, but input has %d columns", len(columns), len(input))
	}
	for i, name := range columns {
		if input[i].Name != name {
			return fmt.Errorf("clickhouse: InsertInput: column %d of the INSERT statement is %q, but column %d of input is %q", i, name, i, input[i].Name)
		}
	}
	return nil
}
