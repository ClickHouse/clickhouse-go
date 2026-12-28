package clickhouse

import (
	"reflect"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

type columnType struct {
	name     string
	chType   string
	nullable bool
	scanType reflect.Type
}

func (c *columnType) Name() string {
	return c.name
}

func (c *columnType) Nullable() bool {
	return c.nullable
}

func (c *columnType) ScanType() reflect.Type {
	return c.scanType
}

func (c *columnType) DatabaseTypeName() string {
	return c.chType
}

func (r *rows) ColumnTypes() []driver.ColumnType {
	types := make([]driver.ColumnType, 0, len(r.columns))
	for i, c := range r.block.Columns {
		_, nullable := c.(*column.Nullable)
		types = append(types, &columnType{
			name:     r.columns[i],
			chType:   string(c.Type()),
			nullable: nullable,
			scanType: r.columnScanType(i),
		})
	}
	return types
}

func (r *rows) columnScanType(idx int) reflect.Type {
	col := r.block.Columns[idx]
	if r.block.Rows() == 0 {
		// The native header has no serialization prefix. Only the first data
		// block tells us whether JSON is encoded as objects or strings.
		// HasData buffers that block without advancing the row cursor.
		for {
			wrapper, ok := col.(interface{ Base() column.Interface })
			if !ok {
				break
			}
			col = wrapper.Base()
		}
		if _, ok := col.(*column.JSON); ok {
			r.HasData()
		}
	}
	return r.block.Columns[idx].ScanType()
}
