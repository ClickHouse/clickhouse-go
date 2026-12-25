package column

import (
	"errors"
	"fmt"
	"reflect"

	"github.com/ClickHouse/ch-go/proto"
)

// dynamicUnsupportedColumn holds values for a ClickHouse type that appears in a
// Dynamic column's type list but has no dedicated driver decoder. In the
// native format, such values are length-prefixed binary blobs (the same layout
// as String). Rows that select other, supported types can still be read.
type dynamicUnsupportedColumn struct {
	chType Type
	name   string
	data   proto.ColStr
}

func (c *dynamicUnsupportedColumn) Reset() {
	c.data.Reset()
}

func (c *dynamicUnsupportedColumn) Name() string {
	return c.name
}

func (c *dynamicUnsupportedColumn) Type() Type {
	return c.chType
}

func (c *dynamicUnsupportedColumn) ScanType() reflect.Type {
	return scanTypeDynamic
}

func (c *dynamicUnsupportedColumn) Rows() int {
	return c.data.Rows()
}

func (c *dynamicUnsupportedColumn) Row(int, bool) any {
	return nil
}

func (c *dynamicUnsupportedColumn) ScanRow(any, int) error {
	return fmt.Errorf("clickhouse: dynamic column value has unsupported type %q", c.chType)
}

func (c *dynamicUnsupportedColumn) Append(any) ([]uint8, error) {
	return nil, &UnsupportedColumnTypeError{t: c.chType}
}

func (c *dynamicUnsupportedColumn) AppendRow(any) error {
	return &UnsupportedColumnTypeError{t: c.chType}
}

func (c *dynamicUnsupportedColumn) Decode(reader *proto.Reader, rows int) error {
	return c.data.DecodeColumn(reader, rows)
}

func (c *dynamicUnsupportedColumn) Encode(buffer *proto.Buffer) {
	c.data.EncodeColumn(buffer)
}

func columnForDynamicTypeList(typeName string, sc *ServerContext) (Interface, error) {
	col, err := Type(typeName).Column("", sc)
	if err == nil {
		return col, nil
	}

	var unsupported *UnsupportedColumnTypeError
	if errors.As(err, &unsupported) {
		return &dynamicUnsupportedColumn{chType: Type(typeName)}, nil
	}

	return nil, err
}

var _ Interface = (*dynamicUnsupportedColumn)(nil)
