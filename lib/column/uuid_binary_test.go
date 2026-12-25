package column

import (
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type binaryUUID [16]byte

func (u *binaryUUID) UnmarshalBinary(data []byte) error {
	if len(data) != len(u) {
		return errors.New("binaryUUID: invalid length")
	}
	copy(u[:], data)
	return nil
}

func (u *binaryUUID) Scan(any) error {
	return errors.New("binaryUUID: Scan must not be called")
}

func TestUUIDScanRowBinaryUnmarshaler(t *testing.T) {
	want := uuid.New()
	col := &UUID{name: "id"}
	require.NoError(t, col.AppendRow(want))

	var got binaryUUID
	require.NoError(t, col.ScanRow(&got, 0))
	assert.Equal(t, binaryUUID(want), got)
}
