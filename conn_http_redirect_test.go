package clickhouse

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func newRedirectTarget(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func listenerPort(t *testing.T, srv *httptest.Server) string {
	t.Helper()
	_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	require.NoError(t, err)
	return port
}

func TestHTTPRedirectPolicy(t *testing.T) {
	require.ErrorIs(t, rejectHTTPRedirect(&http.Request{}, nil), http.ErrUseLastResponse)
	require.ErrorIs(t, rejectHTTPRedirect(nil, nil), http.ErrUseLastResponse)

	redirectStatuses := []int{
		http.StatusMovedPermanently,
		http.StatusFound,
		http.StatusSeeOther,
		http.StatusTemporaryRedirect,
		http.StatusPermanentRedirect,
	}
	for _, status := range redirectStatuses {
		resp := &http.Response{
			StatusCode: status,
			Header:     http.Header{"Location": []string{"http://example.invalid/next"}},
		}
		require.True(t, isHTTPRedirect(resp), "status %d with Location", status)

		noLocation := &http.Response{
			StatusCode: status,
			Header:     http.Header{},
		}
		require.False(t, isHTTPRedirect(noLocation), "status %d without Location", status)
	}

	require.False(t, isHTTPRedirect(nil))
	require.False(t, isHTTPRedirect(&http.Response{
		StatusCode: http.StatusNotModified,
		Header:     http.Header{"Location": []string{"http://example.invalid/next"}},
	}))
	require.False(t, isHTTPRedirect(&http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Location": []string{"http://example.invalid/next"}},
	}))
}

func TestHTTPRedirectRejectedDuringHello(t *testing.T) {
	const locationMarker = "redirect_param_79"
	statuses := []int{
		http.StatusMovedPermanently,
		http.StatusFound,
		http.StatusSeeOther,
		http.StatusTemporaryRedirect,
		http.StatusPermanentRedirect,
	}

	for _, status := range statuses {
		t.Run(fmt.Sprintf("status_%d", status), func(t *testing.T) {
			target, targetHits := newRedirectTarget(t)
			targetURL := fmt.Sprintf("%s/next?sig=%s", target.URL, locationMarker)
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				http.Redirect(w, r, targetURL, status)
			}))
			t.Cleanup(origin.Close)

			addr := origin.Listener.Addr().String()

			t.Run("native_open", func(t *testing.T) {
				conn, err := Open(&Options{
					Addr:        []string{addr},
					Protocol:    HTTP,
					DialTimeout: 5 * time.Second,
				})
				require.NoError(t, err)
				t.Cleanup(func() { _ = conn.Close() })

				err = conn.Ping(context.Background())
				require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
				require.NotContains(t, err.Error(), locationMarker)
				require.Zero(t, targetHits.Load())
			})

			t.Run("std_open_db", func(t *testing.T) {
				db := OpenDB(&Options{
					Addr:        []string{addr},
					Protocol:    HTTP,
					DialTimeout: 5 * time.Second,
				})
				t.Cleanup(func() { _ = db.Close() })

				err := db.PingContext(context.Background())
				require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
				require.NotContains(t, err.Error(), locationMarker)
				require.Zero(t, targetHits.Load())
			})

			t.Run("std_sql_open", func(t *testing.T) {
				db, err := sql.Open("clickhouse", fmt.Sprintf("http://%s", addr))
				require.NoError(t, err)
				t.Cleanup(func() { _ = db.Close() })

				err = db.PingContext(context.Background())
				require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
				require.NotContains(t, err.Error(), locationMarker)
				require.Zero(t, targetHits.Load())
			})
		})
	}
}

func TestHTTPRedirectRejectedCrossHostWithAuthHeaders(t *testing.T) {
	const locationMarker = "redirect_param_79"
	target, targetHits := newRedirectTarget(t)
	targetURL := fmt.Sprintf("http://localhost:%s/redirected?sig=%s", listenerPort(t, target), locationMarker)

	var originSawHeaders atomic.Int64
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.Header.Get("X-ClickHouse-User") == "user_1" && r.Header.Get("X-ClickHouse-Key") == "pass_1" {
			originSawHeaders.Add(1)
		}
		http.Redirect(w, r, targetURL, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(origin.Close)

	addr := origin.Listener.Addr().String()

	t.Run("native_open", func(t *testing.T) {
		conn, err := Open(&Options{
			Addr:        []string{addr},
			Protocol:    HTTP,
			TLS:         &tls.Config{InsecureSkipVerify: true},
			Auth:        Auth{Username: "user_1", Password: "pass_1"},
			DialTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		err = conn.Ping(context.Background())
		require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
		require.NotContains(t, err.Error(), locationMarker)
		require.Zero(t, targetHits.Load())
	})

	t.Run("std_open_db", func(t *testing.T) {
		db := OpenDB(&Options{
			Addr:        []string{addr},
			Protocol:    HTTP,
			TLS:         &tls.Config{InsecureSkipVerify: true},
			Auth:        Auth{Username: "user_1", Password: "pass_1"},
			DialTimeout: 5 * time.Second,
		})
		t.Cleanup(func() { _ = db.Close() })

		err := db.PingContext(context.Background())
		require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
		require.NotContains(t, err.Error(), locationMarker)
		require.Zero(t, targetHits.Load())
	})

	t.Run("std_sql_open", func(t *testing.T) {
		dsn := fmt.Sprintf("https://%s?secure=true&skip_verify=true&username=user_1&password=pass_1", addr)
		db, err := sql.Open("clickhouse", dsn)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		err = db.PingContext(context.Background())
		require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
		require.NotContains(t, err.Error(), locationMarker)
		require.Zero(t, targetHits.Load())
	})

	require.Equal(t, int64(3), originSawHeaders.Load())
	require.Zero(t, targetHits.Load())
}

func TestHTTPRedirectRejectedHTTPStoHTTPWithBearerAuth(t *testing.T) {
	const locationMarker = "redirect_param_79"
	target, targetHits := newRedirectTarget(t)
	targetURL := fmt.Sprintf("http://localhost:%s/redirected?sig=%s", listenerPort(t, target), locationMarker)

	var originSawBearer atomic.Int64
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.Header.Get("Authorization") == "Bearer token_1" {
			originSawBearer.Add(1)
		}
		http.Redirect(w, r, targetURL, http.StatusTemporaryRedirect)
	}))
	t.Cleanup(origin.Close)

	originListenerAddr := origin.Listener.Addr().String()
	originAddr := net.JoinHostPort("localhost", listenerPort(t, origin))
	dialOrigin := func(ctx context.Context, addr string) (net.Conn, error) {
		if addr == originAddr {
			addr = originListenerAddr
		}
		return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "tcp", addr)
	}

	t.Run("native_with_jwt", func(t *testing.T) {
		conn, err := Open(&Options{
			Addr:        []string{originAddr},
			Protocol:    HTTP,
			TLS:         &tls.Config{InsecureSkipVerify: true},
			DialContext: dialOrigin,
			DialTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		ctx := Context(context.Background(), WithJWT("token_1"))
		err = conn.Ping(ctx)
		require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
		require.NotContains(t, err.Error(), locationMarker)
		require.Zero(t, targetHits.Load())
	})

	t.Run("native_get_jwt", func(t *testing.T) {
		conn, err := Open(&Options{
			Addr:        []string{originAddr},
			Protocol:    HTTP,
			TLS:         &tls.Config{InsecureSkipVerify: true},
			DialContext: dialOrigin,
			GetJWT: func(context.Context) (string, error) {
				return "token_1", nil
			},
			DialTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		err = conn.Ping(context.Background())
		require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
		require.NotContains(t, err.Error(), locationMarker)
		require.Zero(t, targetHits.Load())
	})

	t.Run("std_open_db_get_jwt", func(t *testing.T) {
		db := OpenDB(&Options{
			Addr:        []string{originAddr},
			Protocol:    HTTP,
			TLS:         &tls.Config{InsecureSkipVerify: true},
			DialContext: dialOrigin,
			GetJWT: func(context.Context) (string, error) {
				return "token_1", nil
			},
			DialTimeout: 5 * time.Second,
		})
		t.Cleanup(func() { _ = db.Close() })

		err := db.PingContext(context.Background())
		require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
		require.NotContains(t, err.Error(), locationMarker)
		require.Zero(t, targetHits.Load())
	})

	require.Equal(t, int64(3), originSawBearer.Load())
	require.Zero(t, targetHits.Load())
}

func TestHTTPRedirectRejectedAfterConnect(t *testing.T) {
	target, targetHits := newRedirectTarget(t)
	helloBody, err := encodeNativeHello("UTC")
	require.NoError(t, err)

	var helloHits atomic.Int64
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, readErr := io.ReadAll(r.Body)
		if readErr != nil {
			http.Error(w, readErr.Error(), http.StatusInternalServerError)
			return
		}
		if strings.Contains(string(raw), "displayName()") {
			helloHits.Add(1)
			_, _ = w.Write(helloBody)
			return
		}
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	t.Cleanup(origin.Close)

	addr := origin.Listener.Addr().String()

	t.Run("native_ping", func(t *testing.T) {
		conn, err := Open(&Options{
			Addr:        []string{addr},
			Protocol:    HTTP,
			DialTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		err = conn.Ping(context.Background())
		require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
		require.Zero(t, targetHits.Load())
	})

	t.Run("native_query", func(t *testing.T) {
		conn, err := Open(&Options{
			Addr:        []string{addr},
			Protocol:    HTTP,
			DialTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		rows, err := conn.Query(context.Background(), "SELECT 1")
		require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
		require.Nil(t, rows)
		require.Zero(t, targetHits.Load())
	})

	t.Run("native_exec", func(t *testing.T) {
		conn, err := Open(&Options{
			Addr:        []string{addr},
			Protocol:    HTTP,
			DialTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		err = conn.Exec(context.Background(), "SELECT 1")
		require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
		require.NotContains(t, err.Error(), addr)
		require.Zero(t, targetHits.Load())
	})

	t.Run("std_open_db", func(t *testing.T) {
		db := OpenDB(&Options{
			Addr:        []string{addr},
			Protocol:    HTTP,
			DialTimeout: 5 * time.Second,
		})
		t.Cleanup(func() { _ = db.Close() })

		require.ErrorIs(t, db.PingContext(context.Background()), ErrHTTPRedirectNotAllowed)

		rows, err := db.QueryContext(context.Background(), "SELECT 1")
		require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
		require.Nil(t, rows)

		_, err = db.ExecContext(context.Background(), "SELECT 1")
		require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)

		require.Zero(t, targetHits.Load())
	})

	t.Run("std_sql_open", func(t *testing.T) {
		db, err := sql.Open("clickhouse", fmt.Sprintf("http://%s", addr))
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })

		require.ErrorIs(t, db.PingContext(context.Background()), ErrHTTPRedirectNotAllowed)

		rows, err := db.QueryContext(context.Background(), "SELECT 1")
		require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
		require.Nil(t, rows)

		_, err = db.ExecContext(context.Background(), "SELECT 1")
		require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)

		require.Zero(t, targetHits.Load())
	})

	require.Equal(t, int64(5), helloHits.Load())
	require.Zero(t, targetHits.Load())
}

func TestHTTPRedirectStreamingRejected(t *testing.T) {
	const locationMarker = "redirect_param_79"
	helloBody, err := encodeNativeHello("UTC")
	require.NoError(t, err)

	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(fmt.Sprintf("status_%d", status), func(t *testing.T) {
			target, targetHits := newRedirectTarget(t)
			targetURL := fmt.Sprintf("%s/stream?sig=%s", target.URL, locationMarker)

			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, readErr := io.ReadAll(r.Body)
				if readErr != nil {
					http.Error(w, readErr.Error(), http.StatusInternalServerError)
					return
				}
				if strings.Contains(string(raw), "displayName()") {
					_, _ = w.Write(helloBody)
					return
				}
				http.Redirect(w, r, targetURL, status)
			}))
			t.Cleanup(origin.Close)

			conn, err := Open(&Options{
				Addr:        []string{origin.Listener.Addr().String()},
				Protocol:    HTTP,
				DialTimeout: 5 * time.Second,
			})
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })

			pr, pw := io.Pipe()
			// Goroutine exits after the single write completes and pw is closed,
			// or when the test closes pr after InsertFormat returns.
			writerDone := make(chan struct{})
			go func() {
				defer close(writerDone)
				_, _ = io.WriteString(pw, "13\n")
				_ = pw.Close()
			}()

			err = conn.InsertFormat(context.Background(), "CSV", "INSERT INTO items", pr)
			_ = pr.Close()
			<-writerDone

			require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
			var httpErr *HTTPError
			require.ErrorAs(t, err, &httpErr)
			require.Equal(t, status, httpErr.StatusCode)
			require.NotContains(t, err.Error(), locationMarker)
			require.Zero(t, targetHits.Load())
		})
	}

	t.Run("early_redirect", func(t *testing.T) {
		target, targetHits := newRedirectTarget(t)
		targetURL := fmt.Sprintf("%s/stream-early?sig=%s", target.URL, locationMarker)

		var reqCount atomic.Int64
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if reqCount.Add(1) == 1 {
				_, _ = io.Copy(io.Discard, r.Body)
				_, _ = w.Write(helloBody)
				return
			}
			_ = http.NewResponseController(w).EnableFullDuplex()
			http.Redirect(w, r, targetURL, http.StatusTemporaryRedirect)
		}))
		t.Cleanup(origin.Close)

		conn, err := Open(&Options{
			Addr:        []string{origin.Listener.Addr().String()},
			Protocol:    HTTP,
			DialTimeout: 5 * time.Second,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		pr, pw := io.Pipe()
		// Goroutine exits when the test closes pr after InsertFormat returns
		// (the server redirects before reading the body).
		writerDone := make(chan struct{})
		go func() {
			defer close(writerDone)
			_, _ = io.WriteString(pw, "13\n")
			_ = pw.Close()
		}()

		err = conn.InsertFormat(context.Background(), "CSV", "INSERT INTO items", pr)
		_ = pr.Close()
		<-writerDone

		require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
		var httpErr *HTTPError
		require.ErrorAs(t, err, &httpErr)
		require.Equal(t, http.StatusTemporaryRedirect, httpErr.StatusCode)
		require.NotContains(t, err.Error(), locationMarker)
		require.Zero(t, targetHits.Load())
	})
}

func TestHTTPRedirectWithoutLocationReturnsHTTPError(t *testing.T) {
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusFound)
		_, _ = io.WriteString(w, "found without location")
	}))
	t.Cleanup(origin.Close)

	conn, err := Open(&Options{
		Addr:        []string{origin.Listener.Addr().String()},
		Protocol:    HTTP,
		DialTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	err = conn.Ping(context.Background())
	require.Error(t, err)
	require.False(t, errors.Is(err, ErrHTTPRedirectNotAllowed))

	var httpErr *HTTPError
	require.ErrorAs(t, err, &httpErr)
	require.Equal(t, http.StatusFound, httpErr.StatusCode)
}

func TestHTTPRedirectHelloFailureClosesConn(t *testing.T) {
	target, targetHits := newRedirectTarget(t)
	closedCh := make(chan struct{}, 1)

	origin := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	origin.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			select {
			case closedCh <- struct{}{}:
			default:
			}
		}
	}
	origin.Start()
	t.Cleanup(origin.Close)

	conn, err := Open(&Options{
		Addr:        []string{origin.Listener.Addr().String()},
		Protocol:    HTTP,
		DialTimeout: 5 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	err = conn.Ping(context.Background())
	require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
	require.Zero(t, targetHits.Load())

	select {
	case <-closedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("expected origin connection to close after failed hello redirect")
	}
}

func TestHTTPRedirectStalledBodyReturnsPromptly(t *testing.T) {
	target, targetHits := newRedirectTarget(t)
	releaseBody := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() {
		releaseOnce.Do(func() { close(releaseBody) })
	}

	handlerDone := make(chan struct{})
	var handlerDoneOnce sync.Once
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer handlerDoneOnce.Do(func() { close(handlerDone) })
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Location", target.URL)
		w.WriteHeader(http.StatusTemporaryRedirect)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		select {
		case <-releaseBody:
		case <-r.Context().Done():
		}
	}))
	// Register origin.Close before unblock so t.Cleanup (LIFO) unblocks the
	// handler before waiting for origin.Close on failure.
	t.Cleanup(origin.Close)
	t.Cleanup(unblock)

	conn, err := Open(&Options{
		Addr:        []string{origin.Listener.Addr().String()},
		Protocol:    HTTP,
		DialTimeout: 30 * time.Second,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)

	start := time.Now()
	err = conn.Ping(ctx)
	require.NoError(t, ctx.Err())
	require.Less(t, time.Since(start), 10*time.Second)
	require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)

	var httpErr *HTTPError
	require.ErrorAs(t, err, &httpErr)
	require.Equal(t, http.StatusTemporaryRedirect, httpErr.StatusCode)
	require.Zero(t, targetHits.Load())

	select {
	case <-handlerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("expected closing redirect response body to cancel server request context")
	}

	unblock()
}

func TestHTTPRedirectMalformedLocationRejected(t *testing.T) {
	const locationMarker = "redirect_param_79"
	cases := []struct {
		name     string
		status   int
		location string
	}{
		{
			name:     "invalid_escape_302",
			status:   http.StatusFound,
			location: "http://target.invalid/%zz?ref=" + locationMarker,
		},
		{
			name:     "invalid_ipv6_307",
			status:   http.StatusTemporaryRedirect,
			location: "http://[::1/%zz?ref=" + locationMarker,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var originHits atomic.Int64
			origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				originHits.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				w.Header().Set("Location", tc.location)
				w.WriteHeader(tc.status)
			}))
			t.Cleanup(origin.Close)

			addr := origin.Listener.Addr().String()

			checkErr := func(t *testing.T, err error) {
				t.Helper()
				require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
				var httpErr *HTTPError
				require.ErrorAs(t, err, &httpErr)
				require.Equal(t, tc.status, httpErr.StatusCode)
				require.NotContains(t, err.Error(), addr)
				require.NotContains(t, err.Error(), locationMarker)
				require.NotContains(t, err.Error(), "%zz")
			}

			t.Run("native_open", func(t *testing.T) {
				before := originHits.Load()
				conn, err := Open(&Options{
					Addr:        []string{addr},
					Protocol:    HTTP,
					DialTimeout: 5 * time.Second,
				})
				require.NoError(t, err)
				t.Cleanup(func() { _ = conn.Close() })

				checkErr(t, conn.Ping(context.Background()))
				require.Equal(t, before+1, originHits.Load())
			})

			t.Run("std_open_db", func(t *testing.T) {
				before := originHits.Load()
				db := OpenDB(&Options{
					Addr:        []string{addr},
					Protocol:    HTTP,
					DialTimeout: 5 * time.Second,
				})
				t.Cleanup(func() { _ = db.Close() })

				checkErr(t, db.PingContext(context.Background()))
				require.Equal(t, before+1, originHits.Load())
			})

			t.Run("std_sql_open", func(t *testing.T) {
				before := originHits.Load()
				db, err := sql.Open("clickhouse", fmt.Sprintf("http://%s", addr))
				require.NoError(t, err)
				t.Cleanup(func() { _ = db.Close() })

				checkErr(t, db.PingContext(context.Background()))
				require.Equal(t, before+1, originHits.Load())
			})

			require.Equal(t, int64(3), originHits.Load())
		})
	}
}

func TestHTTPRedirectCustomTransportEdgeCases(t *testing.T) {
	t.Run("nil_response_body", func(t *testing.T) {
		conn, err := Open(&Options{
			Addr:        []string{"127.0.0.1:1"},
			Protocol:    HTTP,
			DialTimeout: 5 * time.Second,
			TransportFunc: func(*http.Transport) (http.RoundTripper, error) {
				return roundTripFunc(func(*http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: http.StatusFound,
						Header:     http.Header{"Location": []string{"http://target.invalid/next"}},
						Body:       nil,
					}, nil
				}), nil
			},
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		err = conn.Ping(context.Background())
		require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
		var httpErr *HTTPError
		require.ErrorAs(t, err, &httpErr)
		require.Equal(t, http.StatusFound, httpErr.StatusCode)
	})

	t.Run("nil_transport_func", func(t *testing.T) {
		target, targetHits := newRedirectTarget(t)
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			http.Redirect(w, r, target.URL, http.StatusFound)
		}))
		t.Cleanup(origin.Close)

		conn, err := Open(&Options{
			Addr:        []string{origin.Listener.Addr().String()},
			Protocol:    HTTP,
			DialTimeout: 5 * time.Second,
			TransportFunc: func(*http.Transport) (http.RoundTripper, error) {
				return nil, nil
			},
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		err = conn.Ping(context.Background())
		require.ErrorIs(t, err, ErrHTTPRedirectNotAllowed)
		var httpErr *HTTPError
		require.ErrorAs(t, err, &httpErr)
		require.Equal(t, http.StatusFound, httpErr.StatusCode)
		require.Zero(t, targetHits.Load())
	})
}
