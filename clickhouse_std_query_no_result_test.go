package clickhouse

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"log/slog"
	"testing"

	chdriver "github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// noResultConnect is a stdConnect whose query ends the stream before any block,
// as the native protocol does for statements without a result set.
type noResultConnect struct{ queries int }

func (c *noResultConnect) healthCheck() error { return nil }
func (c *noResultConnect) close() error       { return nil }
func (c *noResultConnect) query(context.Context, nativeTransportRelease, string, ...any) (*rows, error) {
	c.queries++
	return nil, io.EOF
}
func (c *noResultConnect) exec(context.Context, string, ...any) error { return nil }
func (c *noResultConnect) ping(context.Context) error                 { return nil }
func (c *noResultConnect) prepareBatch(context.Context, nativeTransportRelease, nativeTransportAcquire, string, chdriver.PrepareBatchOptions) (chdriver.Batch, error) {
	return nil, io.EOF
}
func (c *noResultConnect) asyncInsert(context.Context, string, bool, ...any) error { return nil }

func TestQueryContextNoResultSetIsNotEmpty(t *testing.T) {
	conn := &noResultConnect{}
	std := &stdDriver{conn: conn, logger: slog.Default()}

	rows, err := std.QueryContext(context.Background(), "INSERT INTO t VALUES (1)", nil)
	if err != nil {
		t.Fatalf("QueryContext() error = %v, want no error for a statement without a result set", err)
	}
	if rows == nil {
		t.Fatal("QueryContext() rows = nil, want empty rows")
	}
	if columns := rows.Columns(); len(columns) != 0 {
		t.Errorf("Columns() = %v, want none", columns)
	}
	if err := rows.Next(make([]driver.Value, 0)); !errors.Is(err, io.EOF) {
		t.Errorf("Next() error = %v, want io.EOF", err)
	}
	if err := rows.Close(); err != nil {
		t.Errorf("Close() error = %v", err)
	}
	if conn.queries != 1 {
		t.Errorf("query calls = %d, want 1", conn.queries)
	}
}
