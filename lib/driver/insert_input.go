package driver

import (
	"context"

	chproto "github.com/ClickHouse/ch-go/proto"
)

// InputInserter inserts columns built with the ch-go proto package
// (github.com/ClickHouse/ch-go/proto) without converting them to rows. The
// Conn returned by clickhouse.Open implements it; get it with a type
// assertion:
//
//	ins, ok := conn.(driver.InputInserter)
//	if !ok {
//		// conn is a wrapper that does not forward InsertInput: use PrepareBatch.
//	}
//	err := ins.InsertInput(ctx, "INSERT INTO db.logs "+input.Columns(), input)
//
// Experimental: this interface is experimental and may change or be removed
// in a future minor release.
type InputInserter interface {
	// InsertInput sends input as a single block of the INSERT statement query,
	// over either protocol, with the same pool, settings and compression as
	// PrepareBatch. It returns once the server has accepted or rejected the
	// data.
	//
	// query must have a column list that names the columns of input in the
	// same order; input.Columns() builds one. Do not use input.Into with a
	// database-qualified table: it quotes "db.logs" as a single identifier.
	// A VALUES suffix or FORMAT clause is replaced. Column names must be
	// unique and all columns must have the same number of rows; an input with
	// no rows sends nothing. input is not retained after the call returns, so
	// the columns can be Reset and reused.
	InsertInput(ctx context.Context, query string, input chproto.Input) error
}
