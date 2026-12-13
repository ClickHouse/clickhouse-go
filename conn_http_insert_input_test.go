package clickhouse

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ClickHouse/ch-go/compress"
	chproto "github.com/ClickHouse/ch-go/proto"
)

func testInsertInput() chproto.Input {
	ids := new(chproto.ColUInt64)
	names := chproto.NewLowCardinality(new(chproto.ColStr))
	for i, name := range []string{"a", "b", "a"} {
		ids.Append(uint64(i))
		names.Append(name)
	}
	return chproto.Input{{Name: "id", Data: ids}, {Name: "name", Data: names}}
}

func TestHTTPInsertInputSendsNativeBlock(t *testing.T) {
	// Over HTTP the Native format is encoded with revision 0.
	want := new(chproto.Buffer)
	input := testInsertInput()
	require.NoError(t, chproto.Block{Columns: 2, Rows: 3}.EncodeBlock(want, 0, input))

	var (
		gotQuery string
		gotBody  []byte
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.Query().Get("query")
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	h := newTestHTTPConnect(t, srv.URL)
	released := false
	var relErr error
	err := h.insertInput(context.Background(),
		func(_ nativeTransport, e error) { released = true; relErr = e },
		"INSERT INTO t (id, name) FORMAT Native", testInsertInput(), 3)
	require.NoError(t, err)
	assert.Equal(t, "INSERT INTO t (id, name) FORMAT Native", gotQuery)
	assert.True(t, bytes.Equal(want.Buf, gotBody), "body must be the ch-go encoded block")
	assert.True(t, released)
	assert.NoError(t, relErr)
}

func TestHTTPInsertInputExceptionOn200(t *testing.T) {
	// The two ways the server reports a failure after the 200 status line.
	for name, handler := range map[string]http.HandlerFunc{
		"framed": func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(taggedExceptionPayload))
		},
		"header": func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set(exceptionCodeHeader, "395")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("Code: 395. DB::Exception: boom. (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)\n"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(handler)
			defer srv.Close()

			h := newTestHTTPConnect(t, srv.URL)
			var relErr error
			err := h.insertInput(context.Background(),
				func(_ nativeTransport, e error) { relErr = e },
				"INSERT INTO t (id, name) FORMAT Native", testInsertInput(), 3)
			require.Error(t, err)
			var ex *Exception
			require.ErrorAs(t, err, &ex)
			assert.Equal(t, int32(395), ex.Code)
			require.Error(t, relErr, "connection must be released with the error")
		})
	}
}

func TestHTTPInsertInputCompressedFrames(t *testing.T) {
	for _, method := range []CompressionMethod{CompressionLZ4, CompressionZSTD} {
		t.Run(method.String(), func(t *testing.T) {
			var body []byte
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ = io.ReadAll(r.Body)
				w.WriteHeader(http.StatusOK)
			}))
			defer srv.Close()

			h := newTestHTTPConnect(t, srv.URL)
			pool, err := createCompressionPool(&Compression{Method: method})
			require.NoError(t, err)
			h.compression = method
			h.compressionPool = pool
			h.blockCompressor = compress.NewWriter(compress.LevelZero, compress.Method(method))
			h.opt.MaxCompressionBuffer = 4096

			input, rows := testFramesInput()
			want := new(chproto.Buffer)
			require.NoError(t, chproto.Block{Columns: len(input), Rows: rows}.EncodeBlock(want, 0, input))

			require.NoError(t, h.insertInput(context.Background(), func(nativeTransport, error) {},
				"INSERT INTO t (c0, c1, c2, c3, c4, c5, c6, c7) FORMAT Native", input, rows))
			frames, got := readFrames(t, body, 4096)
			assert.Greater(t, frames, 10)
			assert.True(t, bytes.Equal(want.Buf, got), "the decompressed body must be the ch-go encoded block")
		})
	}
}
