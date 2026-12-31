package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	chproto "github.com/ClickHouse/ch-go/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

// nativeStringBlock encodes a Native block with a single String column.
func nativeStringBlock(t *testing.T, values ...string) []byte {
	t.Helper()
	block := proto.NewBlock()
	require.NoError(t, block.AddColumn("s", "String"))
	for _, v := range values {
		require.NoError(t, block.Append(v))
	}
	var buf chproto.Buffer
	require.NoError(t, block.Encode(&buf, 0))
	return buf.Buf
}

// Regression test for https://github.com/ClickHouse/clickhouse-go/issues/2203:
// result rows that contain "__exception__\r\n" must not be read as the
// exception block when the server announced a tag in X-ClickHouse-Exception-Tag.
func TestHTTPQueryExceptionMarkerInResultData(t *testing.T) {
	const tag = "zunonrkvuxvatodi"
	const fakeRow = "__exception__\r\nCode: 999. fake"
	const serverMsg = "Code: 395. DB::Exception: boom. (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)"
	exceptionBlock := fmt.Sprintf("\r\n__exception__\r\n%s\r\n%s\n%d %s\r\n__exception__\r\n",
		tag, serverMsg, len(serverMsg), tag)

	tests := []struct {
		name     string
		body     []byte
		wantCode int32 // 0 means a decode error, not a server exception
	}{
		{
			name:     "server exception after rows with the marker",
			body:     append(nativeStringBlock(t, fakeRow, fakeRow), exceptionBlock...),
			wantCode: 395,
		},
		{
			name: "truncated response after rows with the marker",
			body: func() []byte {
				b := nativeStringBlock(t, fakeRow, fakeRow)
				b = append(b, nativeStringBlock(t, fakeRow, fakeRow)...)
				return b[:len(b)-5]
			}(),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set(exceptionTagHeader, tag)
				_, _ = w.Write(tt.body)
			}))
			defer srv.Close()

			h := newTestHTTPConnect(t, srv.URL)
			rows, err := h.query(context.Background(), func(nativeTransport, error) {}, "SELECT 1")
			require.NoError(t, err)
			for rows.Next() {
			}
			err = rows.Err()
			require.Error(t, err)

			var ex *Exception
			if tt.wantCode == 0 {
				assert.False(t, errors.As(err, &ex), "got server exception %v, want decode error", err)
				return
			}
			require.True(t, errors.As(err, &ex), "got %v, want *Exception", err)
			assert.Equal(t, tt.wantCode, ex.Code)
			assert.Contains(t, ex.Message, "boom")
		})
	}
}
