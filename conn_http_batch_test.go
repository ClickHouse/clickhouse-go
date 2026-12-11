package clickhouse

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
