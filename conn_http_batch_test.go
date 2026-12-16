package clickhouse

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/ClickHouse/clickhouse-go/v2/lib/proto"
)

func TestBatchSendExceptionHeaderOn200(t *testing.T) {
	// An insert that fails after the 200 status line was sent with
	// send_progress_in_http_headers=1.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set(exceptionCodeHeader, "469")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("Code: 469. DB::Exception: Constraint `c` for table default.t is violated at row 2. (VIOLATED_CONSTRAINT) (version 26.11.14.9 (official build))\n"))
	}))
	defer srv.Close()

	h := newTestHTTPConnect(t, srv.URL)
	var relErr error
	batch := newTestHTTPBatch(t, h, func(_ nativeTransport, e error) { relErr = e })
	require.NoError(t, batch.Append(int64(1)))

	err := batch.Send()
	require.Error(t, err)
	var ex *Exception
	require.ErrorAs(t, err, &ex)
	assert.Equal(t, int32(469), ex.Code)
	assert.Equal(t, "VIOLATED_CONSTRAINT", ex.CodeName)
	require.Error(t, relErr, "connection must be released with the error")
}

func TestBatchSendEncodeErrorSendsNoRequest(t *testing.T) {
	// Columns of different lengths make the block fail to encode.
	for _, method := range []CompressionMethod{CompressionNone, CompressionGZIP} {
		t.Run(method.String(), func(t *testing.T) {
			var requests atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				w.WriteHeader(http.StatusOK)
			}))
			defer srv.Close()

			h := newTestHTTPConnect(t, srv.URL)
			pool, err := createCompressionPool(&Compression{Method: method})
			require.NoError(t, err)
			h.compression = method
			h.compressionPool = pool

			ctx := Context(context.Background(), WithColumnNamesAndTypes([]ColumnNameAndType{
				{Name: "a", Type: "Int64"},
				{Name: "b", Type: "Int64"},
			}))
			var relErr error
			batch, err := h.prepareBatch(ctx, func(_ nativeTransport, e error) { relErr = e }, nil, "INSERT INTO t (a, b)", driver.PrepareBatchOptions{})
			require.NoError(t, err)
			require.NoError(t, batch.Column(0).Append([]int64{1, 2}))
			require.NoError(t, batch.Column(1).Append([]int64{1}))

			err = batch.Send()
			require.Error(t, err)
			var blockErr *proto.BlockError
			require.ErrorAs(t, err, &blockErr)
			assert.Contains(t, err.Error(), "mismatched len of columns")
			assert.Equal(t, int32(0), requests.Load(), "no request must reach the server")
			require.Error(t, relErr, "connection must be released with the error")
		})
	}
}

func TestBatchSendPartialErrorResponse(t *testing.T) {
	const message = "Code: 60. DB::Exception: Table default.missing does not exist. (UNKNOWN_TABLE)"
	for _, tc := range []struct {
		name, code, body string
	}{
		{"with header", "60", message},
		{"without header", "", message},
		{"header only", "60", ""},
		{"unrecognized body", "60", "partial proxy response"},
		{"no exception", "", "partial proxy response"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				// Closing before the advertised length makes the body read fail
				// after returning the available bytes.
				w.Header().Set("Content-Length", "1024")
				if tc.code != "" {
					w.Header().Set(exceptionCodeHeader, tc.code)
				}
				w.WriteHeader(http.StatusNotFound)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()
			h := newTestHTTPConnect(t, srv.URL)
			batch := newTestHTTPBatch(t, h, func(nativeTransport, error) {})
			require.NoError(t, batch.Append(int64(1)))
			err := batch.Send()
			var httpErr *HTTPError
			require.ErrorAs(t, err, &httpErr)
			require.Equal(t, http.StatusNotFound, httpErr.StatusCode)
			var ex *Exception
			if tc.code == "" && tc.body != message {
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
				require.NotErrorAs(t, err, &ex)
				return
			}
			require.ErrorAs(t, err, &ex)
			require.Equal(t, int32(60), ex.Code)
			if tc.body == message {
				require.Equal(t, "UNKNOWN_TABLE", ex.CodeName)
				require.Contains(t, ex.Message, "Table default.missing does not exist")
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			} else {
				require.Contains(t, ex.Message, "failed to read response body")
			}
		})
	}
}
