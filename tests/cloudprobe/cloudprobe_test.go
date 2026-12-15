// Package cloudprobe measures where the time of a short integration test goes on
// ClickHouse Cloud: the round-trip time, and the time of CREATE TABLE, INSERT, SELECT and
// DROP TABLE with the settings of the test helpers and with each setting off. It reads the
// server time of each query from system.query_log.
//
// It is a measurement for https://github.com/ClickHouse/clickhouse-go/issues/2343, not for
// merge. It runs only against an external server (CLICKHOUSE_USE_DOCKER=false). It logs only
// aggregated numbers: no host name and no credentials, because the CI logs are public.
package cloudprobe

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math"
	"net"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	clickhouse_tests "github.com/ClickHouse/clickhouse-go/v2/tests"
)

const (
	// iterations is the number of CREATE TABLE, INSERT, SELECT, DROP TABLE cycles for each
	// settings case and protocol.
	iterations = 10
	// connectRepeats is the number of new connections for the connect times.
	connectRepeats = 10
	// selectOneRepeats is the number of `SELECT 1` queries on one connection.
	selectOneRepeats = 20
	queryTimeout     = time.Minute
	// runBudget limits the time of all measured queries, and cycleBudget the time of the
	// cycles. With them, the run ends well before the `go test -timeout` of the workflow, so
	// that the cleanup runs and the report is logged also when the queries are slow.
	runBudget   = 20 * time.Minute
	cycleBudget = 12 * time.Minute
	// maxFailedInARow stops the cycles after this number of failed cycles in a row.
	maxFailedInARow = 3

	// The Go 1.26 job of run 49557043317 (a run of PR #2340), in UTC.
	earlierJobStart = "2026-12-15 13:58:31"
	earlierJobEnd   = "2026-12-15 14:17:27"
)

// errBudget is the error of a query that does not start, because the run budget is used up.
var errBudget = errors.New("the run budget is used up")

// runDeadline is the end of the run budget. TestCloudProbe sets it.
var runDeadline time.Time

// hardDeadline is the end of all queries but the cleanup: it leaves time for the cleanup
// before the deadline of `go test`. TestCloudProbe sets it.
var hardDeadline time.Time

// cleanupTime is the time that the cleanup needs at most: a DROP DATABASE for each settings
// case.
const cleanupTime = 8 * time.Minute

func overBudget() bool {
	return !runDeadline.IsZero() && time.Now().After(runDeadline)
}

// queryContext gives the context of a query: it ends after limit, and at the latest at
// hardDeadline.
func queryContext(limit time.Duration) (context.Context, context.CancelFunc) {
	deadline := time.Now().Add(limit)
	if !hardDeadline.IsZero() && hardDeadline.Before(deadline) {
		deadline = hardDeadline
	}
	return context.WithDeadline(context.Background(), deadline)
}

type target struct {
	host        string
	username    string
	password    string
	useSSL      bool
	nativePort  int
	httpPort    int
	dialTimeout time.Duration
	cloud       bool
}

func loadTarget(t *testing.T) target {
	t.Helper()
	useSSL, err := strconv.ParseBool(clickhouse_tests.GetEnv("CLICKHOUSE_USE_SSL", "false"))
	if err != nil {
		t.Fatalf("parse CLICKHOUSE_USE_SSL: %v", err)
	}
	port := func(name, fallback string) int {
		p, err := strconv.Atoi(clickhouse_tests.GetEnv(name, fallback))
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		return p
	}
	tg := target{
		host:       clickhouse_tests.GetEnv("CLICKHOUSE_HOST", "localhost"),
		username:   clickhouse_tests.GetEnv("CLICKHOUSE_USERNAME", "default"),
		password:   clickhouse_tests.GetEnv("CLICKHOUSE_PASSWORD", ""),
		useSSL:     useSSL,
		nativePort: port("CLICKHOUSE_PORT", "9000"),
		httpPort:   port("CLICKHOUSE_HTTP_PORT", "8123"),
		cloud:      clickhouse_tests.CloudClickHouse,
	}
	if useSSL {
		tg.nativePort = port("CLICKHOUSE_SSL_PORT", "9440")
		tg.httpPort = port("CLICKHOUSE_HTTPS_PORT", "8443")
	}
	tg.dialTimeout = time.Duration(port("CLICKHOUSE_DIAL_TIMEOUT", "10")) * time.Second
	return tg
}

var ipv4 = regexp.MustCompile(`\b\d{1,3}(\.\d{1,3}){3}\b`)

// serverExceptions gives the server exceptions in the error tree of err.
func serverExceptions(err error) []*clickhouse.Exception {
	var out []*clickhouse.Exception
	var walk func(error)
	walk = func(err error) {
		if err == nil {
			return
		}
		if ex, ok := err.(*clickhouse.Exception); ok {
			out = append(out, ex)
		}
		switch e := err.(type) {
		case interface{ Unwrap() error }:
			walk(e.Unwrap())
		case interface{ Unwrap() []error }:
			for _, inner := range e.Unwrap() {
				walk(inner)
			}
		}
	}
	walk(err)
	return out
}

// describe gives an error text that can go to the public log. It removes the message of
// each server exception (the message can name the internal hosts of the replicas), and
// keeps its code. It also removes the host name, the password and IPv4 addresses.
func (tg target) describe(err error) string {
	s := err.Error()
	for _, ex := range serverExceptions(err) {
		if ex.Message != "" {
			s = strings.ReplaceAll(s, ex.Message, "<server message removed>")
		}
	}
	s = ipv4.ReplaceAllString(s, "<ip>")
	if tg.host != "" {
		s = strings.ReplaceAll(s, tg.host, "<host>")
	}
	if tg.password != "" {
		s = strings.ReplaceAll(s, tg.password, "<password>")
	}
	return s
}

func (tg target) errorf(t *testing.T, format string, err error) {
	t.Helper()
	t.Errorf(format, tg.describe(err))
}

func (tg target) fatalf(t *testing.T, format string, err error) {
	t.Helper()
	t.Fatalf(format, tg.describe(err))
}

func (tg target) port(protocol clickhouse.Protocol) int {
	if protocol == clickhouse.HTTP {
		return tg.httpPort
	}
	return tg.nativePort
}

// open opens a connection, and closes it when the test ends.
func (tg target) open(t *testing.T, protocol clickhouse.Protocol, database string, settings clickhouse.Settings) driver.Conn {
	t.Helper()
	conn, err := tg.openConn(protocol, database, settings)
	if err != nil {
		tg.fatalf(t, "open a connection: %s", err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Logf("close a connection: %s", tg.describe(err))
		}
	})
	return conn
}

func (tg target) openConn(protocol clickhouse.Protocol, database string, settings clickhouse.Settings) (driver.Conn, error) {
	var tlsConfig *tls.Config
	if tg.useSSL {
		tlsConfig = &tls.Config{}
	}
	return clickhouse.Open(&clickhouse.Options{
		Protocol: protocol,
		Addr:     []string{net.JoinHostPort(tg.host, strconv.Itoa(tg.port(protocol)))},
		Auth: clickhouse.Auth{
			Database: database,
			Username: tg.username,
			Password: tg.password,
		},
		Settings:    settings,
		TLS:         tlsConfig,
		DialTimeout: tg.dialTimeout,
		Compression: &clickhouse.Compression{
			Method: clickhouse.CompressionLZ4,
		},
		// One connection for all queries, so that the cycle times do not include a new
		// connection.
		MaxOpenConns:    1,
		MaxIdleConns:    1,
		ConnMaxLifetime: time.Hour,
	})
}

// exec runs a query that is not measured.
func exec(conn driver.Conn, query string) error {
	ctx, cancel := queryContext(queryTimeout)
	defer cancel()
	return conn.Exec(ctx, query)
}

// jobSettings are the settings of the test helpers (tests/utils.go) in the `Tests cloud`
// job, which sets CLICKHOUSE_QUORUM_INSERT=2.
func jobSettings() clickhouse.Settings {
	return clickhouse.Settings{
		"database_replicated_enforce_synchronous_settings": 1,
		"insert_quorum":                 2,
		"insert_quorum_parallel":        0,
		"select_sequential_consistency": 1,
		"async_insert":                  0,
	}
}

const jobCase = "job settings"

type settingsCase struct {
	name     string
	settings clickhouse.Settings
}

func settingsCases() []settingsCase {
	with := func(changes clickhouse.Settings) clickhouse.Settings {
		s := jobSettings()
		for k, v := range changes {
			s[k] = v
		}
		return s
	}
	return []settingsCase{
		{name: jobCase, settings: jobSettings()},
		{name: "insert_quorum=1", settings: with(clickhouse.Settings{"insert_quorum": 1})},
		{name: "select_sequential_consistency=0", settings: with(clickhouse.Settings{"select_sequential_consistency": 0})},
		{name: "database_replicated_enforce_synchronous_settings=0", settings: with(clickhouse.Settings{"database_replicated_enforce_synchronous_settings": 0})},
		{name: "all three off", settings: with(clickhouse.Settings{
			"insert_quorum":                                    1,
			"select_sequential_consistency":                    0,
			"database_replicated_enforce_synchronous_settings": 0,
		})},
		{name: "only async_insert=0", settings: clickhouse.Settings{"async_insert": 0}},
	}
}

// checkSettings reads the settings of a settings case on its connection, so that the report
// does not give a case a name that its connection does not have.
func checkSettings(conn driver.Conn, settings clickhouse.Settings) error {
	names := make([]string, 0, len(settings))
	for name := range settings {
		names = append(names, name)
	}
	sort.Strings(names)
	exprs := make([]string, len(names))
	for i, name := range names {
		exprs[i] = fmt.Sprintf("toUInt64(getSetting('%s'))", name)
	}
	ctx, cancel := queryContext(queryTimeout)
	defer cancel()
	got := make([]uint64, len(names))
	dest := make([]any, len(names))
	for i := range got {
		dest[i] = &got[i]
	}
	if err := conn.QueryRow(ctx, "SELECT "+strings.Join(exprs, ", ")).Scan(dest...); err != nil {
		return fmt.Errorf("read the settings: %w", err)
	}
	for i, name := range names {
		if want := fmt.Sprint(settings[name]); strconv.FormatUint(got[i], 10) != want {
			return fmt.Errorf("%s is %d on the connection, want %s", name, got[i], want)
		}
	}
	return nil
}

var protocols = []clickhouse.Protocol{clickhouse.Native, clickhouse.HTTP}

type sample struct {
	group    string
	protocol clickhouse.Protocol
	kind     string
	queryID  string
	client   time.Duration
}

// logEntries is the number of query_log entries of a sample: an HTTP batch sends DESCRIBE
// TABLE and INSERT with the same query_id.
func (s sample) logEntries() uint64 {
	if s.protocol == clickhouse.HTTP && s.kind == "INSERT" {
		return 2
	}
	return 1
}

// recorder gives each query its own query_id and records the client time of the queries
// that succeed. A nil recorder runs the queries without recording them (warm-up).
type recorder struct {
	prefix  string
	seq     int
	samples []sample
}

func (r *recorder) timed(group string, protocol clickhouse.Protocol, kind string, fn func(ctx context.Context) error) error {
	if overBudget() {
		return errBudget
	}
	ctx, cancel := queryContext(queryTimeout)
	defer cancel()
	if r == nil {
		return fn(ctx)
	}
	r.seq++
	id := fmt.Sprintf("%s-%d", r.prefix, r.seq)
	ctx = clickhouse.Context(ctx, clickhouse.WithQueryID(id))
	start := time.Now()
	if err := fn(ctx); err != nil {
		return err
	}
	r.samples = append(r.samples, sample{group: group, protocol: protocol, kind: kind, queryID: id, client: time.Since(start)})
	return nil
}

// cycle runs the queries of a short test: CREATE TABLE, a one-row INSERT, SELECT and DROP
// TABLE. It returns the number of rows that the SELECT read.
func cycle(r *recorder, group string, protocol clickhouse.Protocol, conn driver.Conn, table string) (rows int, err error) {
	create := fmt.Sprintf("CREATE TABLE %s (id UInt64, s String) ENGINE = MergeTree ORDER BY id", table)
	if err := r.timed(group, protocol, "CREATE TABLE", func(ctx context.Context) error {
		return conn.Exec(ctx, create)
	}); err != nil {
		return 0, fmt.Errorf("create table: %w", err)
	}
	defer func() {
		if err == nil {
			return
		}
		if dropErr := exec(conn, "DROP TABLE IF EXISTS "+table); dropErr != nil {
			err = errors.Join(err, fmt.Errorf("drop table after the error: %w", dropErr))
		}
	}()
	if err := r.timed(group, protocol, "INSERT", func(ctx context.Context) error {
		batch, err := conn.PrepareBatch(ctx, "INSERT INTO "+table+" (id, s)")
		if err != nil {
			return err
		}
		if err := batch.Append(uint64(1), "a"); err != nil {
			return errors.Join(err, batch.Abort())
		}
		return batch.Send()
	}); err != nil {
		return 0, fmt.Errorf("insert: %w", err)
	}
	if err := r.timed(group, protocol, "SELECT", func(ctx context.Context) error {
		res, err := conn.Query(ctx, "SELECT id, s FROM "+table)
		if err != nil {
			return err
		}
		for res.Next() {
			rows++
		}
		return errors.Join(res.Err(), res.Close())
	}); err != nil {
		return 0, fmt.Errorf("select: %w", err)
	}
	if err := r.timed(group, protocol, "DROP TABLE", func(ctx context.Context) error {
		return conn.Exec(ctx, "DROP TABLE "+table)
	}); err != nil {
		return rows, fmt.Errorf("drop table: %w", err)
	}
	return rows, nil
}

type serverTime struct {
	entries      uint64
	durationMS   float64
	keeperOps    float64
	keeperWaitMS float64
	replica      string
}

// serverTimes reads the server time of the queries of r from system.query_log. It flushes
// the logs and waits until the log has all the entries of the recorded queries, or until
// it stops waiting. An HTTP batch sends DESCRIBE TABLE and INSERT with the same query_id, so
// the server time of a query_id is the sum of its entries. The time comes from the
// microsecond columns, because query_duration_ms has whole milliseconds only.
func serverTimes(t *testing.T, tg target, conn driver.Conn, r *recorder) map[string]serverTime {
	t.Helper()
	flush, source := "SYSTEM FLUSH LOGS", "system.query_log"
	if tg.cloud {
		flush, source = "SYSTEM FLUSH LOGS ON CLUSTER 'default'", "clusterAllReplicas('default', system.query_log)"
	}
	query := fmt.Sprintf(`
		SELECT
			query_id,
			count(),
			toFloat64(sum(dateDiff('microsecond', query_start_time_microseconds, event_time_microseconds))) / 1000,
			toFloat64(sum(ProfileEvents['ZooKeeperTransactions'])),
			toFloat64(sum(ProfileEvents['ZooKeeperWaitMicroseconds'])) / 1000,
			any(hostName())
		FROM %s
		WHERE event_date >= yesterday()
		  AND startsWith(query_id, ?)
		  AND type IN ('QueryFinish', 'ExceptionWhileProcessing')
		  AND is_initial_query
		GROUP BY query_id`, source)
	var times map[string]serverTime
	foundAll := func() bool {
		for _, s := range r.samples {
			if times[s.queryID].entries < s.logEntries() {
				return false
			}
		}
		return true
	}
	flushFailed := false
	deadline := time.Now().Add(2 * time.Minute)
	if !hardDeadline.IsZero() && hardDeadline.Before(deadline) {
		deadline = hardDeadline
	}
	for {
		// A failed flush is not the end: the server flushes its logs by itself, within
		// some seconds.
		if !flushFailed {
			if err := exec(conn, flush); err != nil {
				flushFailed = true
				t.Logf("flush the logs: %s (the probe waits for the server to flush them)", tg.describe(err))
			}
		}
		err := func() error {
			ctx, cancel := queryContext(queryTimeout)
			defer cancel()
			rows, err := conn.Query(ctx, query, r.prefix+"-")
			if err != nil {
				return err
			}
			read := map[string]serverTime{}
			for rows.Next() {
				var (
					id string
					st serverTime
				)
				if err := rows.Scan(&id, &st.entries, &st.durationMS, &st.keeperOps, &st.keeperWaitMS, &st.replica); err != nil {
					return errors.Join(err, rows.Close())
				}
				read[id] = st
			}
			if err := errors.Join(rows.Err(), rows.Close()); err != nil {
				return err
			}
			times = read
			return nil
		}()
		if err != nil {
			tg.errorf(t, "read the query log: %s", err)
			return times
		}
		if foundAll() || time.Now().After(deadline) {
			return times
		}
		time.Sleep(5 * time.Second)
	}
}

func ms(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
}

// quantile returns the q quantile (nearest rank) of values, or -1 for no values.
func quantile(values []float64, q float64) float64 {
	if len(values) == 0 {
		return -1
	}
	s := append([]float64(nil), values...)
	sort.Float64s(s)
	i := int(math.Ceil(q*float64(len(s)))) - 1
	return s[max(0, min(i, len(s)-1))]
}

func fmtMS(v float64) string {
	if v < 0 {
		return "n/a"
	}
	return strconv.FormatFloat(v, 'f', 1, 64)
}

type key struct {
	group    string
	protocol clickhouse.Protocol
	kind     string
}

type stats struct {
	client, server, overhead, keeperOps, keeperWait []float64
	missing                                         int
}

// collect groups the samples. A sample whose query_log entries are not all there counts as
// missing.
func collect(samples []sample, times map[string]serverTime) map[key]*stats {
	out := map[key]*stats{}
	for _, s := range samples {
		k := key{group: s.group, protocol: s.protocol, kind: s.kind}
		st, ok := out[k]
		if !ok {
			st = &stats{}
			out[k] = st
		}
		st.client = append(st.client, ms(s.client))
		srv, ok := times[s.queryID]
		if !ok || srv.entries < s.logEntries() {
			st.missing++
			continue
		}
		st.server = append(st.server, srv.durationMS)
		st.overhead = append(st.overhead, ms(s.client)-srv.durationMS)
		st.keeperOps = append(st.keeperOps, srv.keeperOps)
		st.keeperWait = append(st.keeperWait, srv.keeperWaitMS)
	}
	return out
}

// replicaUse gives, for each settings case and protocol, the replicas that ran its queries
// and the number of queries of each. A replica gets a number (r1, r2, ...) in place of its
// name, which must not go to the public log.
func replicaUse(samples []sample, times map[string]serverTime) map[key]string {
	index := map[string]int{}
	counts := map[key]map[int]int{}
	for _, s := range samples {
		srv, ok := times[s.queryID]
		if !ok {
			continue
		}
		if _, ok := index[srv.replica]; !ok {
			index[srv.replica] = len(index) + 1
		}
		k := key{group: s.group, protocol: s.protocol}
		if counts[k] == nil {
			counts[k] = map[int]int{}
		}
		counts[k][index[srv.replica]]++
	}
	out := map[key]string{}
	for k, m := range counts {
		replicas := make([]int, 0, len(m))
		for r := range m {
			replicas = append(replicas, r)
		}
		sort.Ints(replicas)
		parts := make([]string, len(replicas))
		for i, r := range replicas {
			parts[i] = fmt.Sprintf("r%d: %d", r, m[r])
		}
		out[k] = strings.Join(parts, ", ")
	}
	return out
}

type connectTimes struct {
	dns, tcp, tlsHandshake, firstPing, ping []float64
}

// measureConnect measures a DNS lookup, a TCP connect to the address that it found and a TLS
// handshake alone. Then it measures a new driver connection up to its first ping (DNS, TCP,
// TLS, hello and ping, as in each test), then a ping on that open connection. It stops at
// the first error.
func measureConnect(t *testing.T, tg target, protocol clickhouse.Protocol) connectTimes {
	t.Helper()
	var ct connectTimes
	port := strconv.Itoa(tg.port(protocol))
	for i := 0; i < connectRepeats && !overBudget(); i++ {
		err := func() error {
			ctx, cancel := queryContext(queryTimeout)
			defer cancel()
			start := time.Now()
			addrs, err := net.DefaultResolver.LookupIPAddr(ctx, tg.host)
			if err != nil {
				return fmt.Errorf("dns lookup: %w", err)
			}
			if len(addrs) == 0 {
				return errors.New("dns lookup: no address")
			}
			ct.dns = append(ct.dns, ms(time.Since(start)))
			dialer := net.Dialer{Timeout: tg.dialTimeout}
			start = time.Now()
			c, err := dialer.DialContext(ctx, "tcp", net.JoinHostPort(addrs[0].IP.String(), port))
			if err != nil {
				return fmt.Errorf("tcp connect: %w", err)
			}
			ct.tcp = append(ct.tcp, ms(time.Since(start)))
			if tg.useSSL {
				tc := tls.Client(c, &tls.Config{ServerName: tg.host})
				start = time.Now()
				if err := tc.HandshakeContext(ctx); err != nil {
					return errors.Join(fmt.Errorf("tls handshake: %w", err), c.Close())
				}
				ct.tlsHandshake = append(ct.tlsHandshake, ms(time.Since(start)))
			}
			if err := c.Close(); err != nil {
				return err
			}

			conn, err := tg.openConn(protocol, "default", clickhouse.Settings{"async_insert": 0})
			if err != nil {
				return fmt.Errorf("open a connection: %w", err)
			}
			start = time.Now()
			if err := conn.Ping(ctx); err != nil {
				return errors.Join(fmt.Errorf("first ping: %w", err), conn.Close())
			}
			ct.firstPing = append(ct.firstPing, ms(time.Since(start)))
			start = time.Now()
			if err := conn.Ping(ctx); err != nil {
				return errors.Join(fmt.Errorf("ping: %w", err), conn.Close())
			}
			ct.ping = append(ct.ping, ms(time.Since(start)))
			return conn.Close()
		}()
		if err != nil {
			tg.errorf(t, "connect: %s", err)
			break
		}
	}
	return ct
}

func TestCloudProbe(t *testing.T) {
	if clickhouse_tests.GetEnv("CLICKHOUSE_USE_DOCKER", "true") != "false" {
		t.Skip("the probe runs only against an external server (CLICKHOUSE_USE_DOCKER=false)")
	}
	runDeadline = time.Now().Add(runBudget)
	if d, ok := t.Deadline(); ok {
		hardDeadline = d.Add(-cleanupTime)
		if hardDeadline.Before(runDeadline) {
			runDeadline = hardDeadline
		}
	}
	t.Cleanup(func() { runDeadline, hardDeadline = time.Time{}, time.Time{} })
	tg := loadTarget(t)
	runID := uuid.NewString()[:8]
	rec := &recorder{prefix: "cloudprobe-" + runID}

	// The report is logged also when the test stops early.
	var report strings.Builder
	logged := false
	t.Cleanup(func() {
		if !logged {
			t.Log("\nThe probe stopped early. The report so far:\n" + report.String())
		}
	})

	admin := tg.open(t, clickhouse.Native, "default", clickhouse.Settings{"async_insert": 0})
	{
		ctx, cancel := queryContext(queryTimeout)
		var version string
		if err := admin.QueryRow(ctx, "SELECT version()").Scan(&version); err != nil {
			cancel()
			tg.fatalf(t, "server version: %s", err)
		}
		replicas := uint64(1)
		if tg.cloud {
			if err := admin.QueryRow(ctx, "SELECT count() FROM clusterAllReplicas('default', system.one)").Scan(&replicas); err != nil {
				tg.errorf(t, "replica count: %s", err)
			}
		}
		cancel()
		fmt.Fprintf(&report, "Server %s, %d replicas, TLS %t, Cloud %t, %d iterations.\n", version, replicas, tg.useSSL, tg.cloud, iterations)
	}

	// Round trip: connect times, and `SELECT 1` on one connection.
	report.WriteString("\n### Round trip (ms, p50 / p90)\n\n")
	report.WriteString("| protocol | DNS lookup | TCP connect | TLS handshake | new connection to first ping (with DNS) | ping on an open connection (HTTP: a SELECT 1 request) |\n")
	report.WriteString("|---|---|---|---|---|---|\n")
	for _, protocol := range protocols {
		ct := measureConnect(t, tg, protocol)
		fmt.Fprintf(&report, "| %s | %s / %s | %s / %s | %s / %s | %s / %s | %s / %s |\n", protocol,
			fmtMS(quantile(ct.dns, 0.5)), fmtMS(quantile(ct.dns, 0.9)),
			fmtMS(quantile(ct.tcp, 0.5)), fmtMS(quantile(ct.tcp, 0.9)),
			fmtMS(quantile(ct.tlsHandshake, 0.5)), fmtMS(quantile(ct.tlsHandshake, 0.9)),
			fmtMS(quantile(ct.firstPing, 0.5)), fmtMS(quantile(ct.firstPing, 0.9)),
			fmtMS(quantile(ct.ping, 0.5)), fmtMS(quantile(ct.ping, 0.9)))

		conn := tg.open(t, protocol, "default", clickhouse.Settings{"async_insert": 0})
		// clickhouse.Open does not connect: the ping opens the connection before the
		// measured queries.
		var notRecorded *recorder
		if err := notRecorded.timed("", protocol, "ping", func(ctx context.Context) error { return conn.Ping(ctx) }); err != nil {
			tg.errorf(t, "ping before SELECT 1: %s", err)
			continue
		}
		for i := 0; i < selectOneRepeats; i++ {
			if err := rec.timed("round trip", protocol, "SELECT 1", func(ctx context.Context) error {
				var one uint8
				return conn.QueryRow(ctx, "SELECT 1").Scan(&one)
			}); err != nil {
				tg.errorf(t, "SELECT 1: %s", err)
				break
			}
		}
	}

	// One database for each settings case, created as the test helpers create the test
	// databases, so that the DDL of one case does not wait in the DDL log of another case.
	cases := settingsCases()
	creator := tg.open(t, clickhouse.Native, "default", jobSettings())
	databases := make([]string, len(cases))
	for c := range cases {
		database := fmt.Sprintf("clickhouse-go-cloudprobe-%s-%d-%d", runID, time.Now().UnixMilli(), c)
		databases[c] = database
		// The cleanup comes first: a CREATE that times out on the client can still create
		// the database on the server.
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), queryTimeout)
			defer cancel()
			if err := creator.Exec(ctx, fmt.Sprintf("DROP DATABASE IF EXISTS `%s`", database)); err != nil {
				tg.errorf(t, "drop a probe database: %s", err)
			}
		})
		if overBudget() {
			t.Fatalf("create a probe database: %s", errBudget)
		}
		if err := exec(creator, fmt.Sprintf("CREATE DATABASE `%s`", database)); err != nil {
			tg.fatalf(t, "create a probe database: %s", err)
		}
	}
	{
		ctx, cancel := queryContext(queryTimeout)
		var dbEngine string
		if err := admin.QueryRow(ctx, "SELECT engine FROM system.databases WHERE name = ?", databases[0]).Scan(&dbEngine); err != nil {
			tg.errorf(t, "database engine: %s", err)
		}
		cancel()
		fmt.Fprintf(&report, "\nProbe database engine: %s.\n", dbEngine)
	}

	// The cycles. One connection for each settings case and protocol. The cases and the
	// protocols take turns in each iteration, so that a change of the service load during
	// the run affects all of them alike.
	conns := map[key]driver.Conn{}
	for c, sc := range cases {
		for _, protocol := range protocols {
			conn := tg.open(t, protocol, databases[c], sc.settings)
			if overBudget() {
				t.Fatalf("settings case %q, %s: %s", sc.name, protocol, errBudget)
			}
			if err := checkSettings(conn, sc.settings); err != nil {
				// The case is left out: its name would not describe its connection.
				t.Errorf("settings case %q, %s, left out: %s", sc.name, protocol, tg.describe(err))
				continue
			}
			conns[key{group: sc.name, protocol: protocol}] = conn
			// Warm-up cycle, not recorded.
			if _, err := cycle(nil, sc.name, protocol, conn, fmt.Sprintf("warmup_%s", protocol)); err != nil {
				tg.errorf(t, "warm-up: %s", err)
			}
		}
	}

	wrongRows := map[key]int{}
	errorCount := map[key]int{}
	cycleDeadline := time.Now().Add(cycleBudget)
	failedInARow := 0
	done := 0
	stopped := ""
cycles:
	for i := 0; i < iterations; i++ {
		if time.Now().After(cycleDeadline) {
			stopped = fmt.Sprintf("the cycles took more than %s", cycleBudget)
			break
		}
		for _, sc := range cases {
			for _, protocol := range protocols {
				k := key{group: sc.name, protocol: protocol}
				conn := conns[k]
				if conn == nil {
					continue
				}
				// The connection was idle while the other cases ran. An HTTP connection that
				// is idle for longer than the keep-alive timeout of the server is closed. The
				// ping, not recorded, opens a new connection before the cycle, so that the
				// cycle times do not include it. After a failed ping, the cycle is not run: its
				// first query would open the connection.
				var notRecorded *recorder
				err := notRecorded.timed(sc.name, protocol, "ping", func(ctx context.Context) error { return conn.Ping(ctx) })
				rows := 0
				if err == nil {
					table := fmt.Sprintf("probe_%s_%d", protocol, i)
					rows, err = cycle(rec, sc.name, protocol, conn, table)
				} else if !errors.Is(err, errBudget) {
					err = fmt.Errorf("ping before the cycle: %w", err)
				}
				if errors.Is(err, errBudget) {
					stopped = err.Error()
					break cycles
				}
				if err != nil {
					errorCount[k]++
					failedInARow++
					t.Logf("%s, %s, iteration %d: %s", sc.name, protocol, i, tg.describe(err))
					if failedInARow >= maxFailedInARow {
						stopped = fmt.Sprintf("%d cycles in a row failed", failedInARow)
						break cycles
					}
					continue
				}
				failedInARow = 0
				if rows != 1 {
					wrongRows[k]++
				}
			}
		}
		done++
	}
	if stopped != "" {
		fmt.Fprintf(&report, "\nThe cycles stopped after %d of %d iterations: %s.\n", done, iterations, stopped)
	}

	times := serverTimes(t, tg, admin, rec)
	all := collect(rec.samples, times)
	replicas := replicaUse(rec.samples, times)
	missing := 0
	for _, st := range all {
		missing += st.missing
	}
	fmt.Fprintf(&report, "\nQueries: %d recorded, %d with all their entries in system.query_log.\n", len(rec.samples), len(rec.samples)-missing)

	report.WriteString("\n### `SELECT 1` on one connection (ms, p50 / p90)\n\n")
	report.WriteString("| protocol | client | server | client - server | replicas (queries) |\n|---|---|---|---|---|\n")
	for _, protocol := range protocols {
		if st := all[key{group: "round trip", protocol: protocol, kind: "SELECT 1"}]; st != nil {
			fmt.Fprintf(&report, "| %s | %s / %s | %s / %s | %s / %s | %s |\n", protocol,
				fmtMS(quantile(st.client, 0.5)), fmtMS(quantile(st.client, 0.9)),
				fmtMS(quantile(st.server, 0.5)), fmtMS(quantile(st.server, 0.9)),
				fmtMS(quantile(st.overhead, 0.5)), fmtMS(quantile(st.overhead, 0.9)),
				replicas[key{group: "round trip", protocol: protocol}])
		}
	}

	kinds := []string{"CREATE TABLE", "INSERT", "SELECT", "DROP TABLE"}
	report.WriteString("\n### Each query of a cycle (ms, p50 / p90)\n\n")
	report.WriteString("- An HTTP INSERT is 2 requests (DESCRIBE TABLE, then INSERT): its server time is the sum of both.\n")
	report.WriteString("- A native INSERT starts at PrepareBatch and ends after Send: its server time includes the round trip that sends the row.\n\n")
	report.WriteString("| settings | protocol | query | client | server | client - server | Keeper operations p50 | Keeper wait p50 (ms) |\n")
	report.WriteString("|---|---|---|---|---|---|---|---|\n")
	for _, sc := range cases {
		for _, protocol := range protocols {
			for _, kind := range kinds {
				st := all[key{group: sc.name, protocol: protocol, kind: kind}]
				if st == nil {
					continue
				}
				fmt.Fprintf(&report, "| %s | %s | %s | %s / %s | %s / %s | %s / %s | %s | %s |\n", sc.name, protocol, kind,
					fmtMS(quantile(st.client, 0.5)), fmtMS(quantile(st.client, 0.9)),
					fmtMS(quantile(st.server, 0.5)), fmtMS(quantile(st.server, 0.9)),
					fmtMS(quantile(st.overhead, 0.5)), fmtMS(quantile(st.overhead, 0.9)),
					fmtMS(quantile(st.keeperOps, 0.5)), fmtMS(quantile(st.keeperWait, 0.5)))
			}
		}
	}

	report.WriteString("\n### A whole cycle: sum of the p50 of its 4 queries (ms)\n\n")
	report.WriteString("| settings | protocol | client | server | replicas (queries) | cycles that read no row or more than 1 row | failed cycles |\n")
	report.WriteString("|---|---|---|---|---|---|---|\n")
	for _, sc := range cases {
		for _, protocol := range protocols {
			client, server := 0.0, 0.0
			for _, kind := range kinds {
				st := all[key{group: sc.name, protocol: protocol, kind: kind}]
				if st == nil || len(st.client) == 0 || client < 0 {
					client = -1
				} else {
					client += quantile(st.client, 0.5)
				}
				if st == nil || len(st.server) == 0 || server < 0 {
					server = -1
				} else {
					server += quantile(st.server, 0.5)
				}
			}
			k := key{group: sc.name, protocol: protocol}
			if conns[k] == nil {
				fmt.Fprintf(&report, "| %s | %s | left out: its connection does not have the settings (see the log) | | | | |\n", sc.name, protocol)
				continue
			}
			fmt.Fprintf(&report, "| %s | %s | %s | %s | %s | %d | %d |\n", sc.name, protocol, fmtMS(client), fmtMS(server), replicas[k], wrongRows[k], errorCount[k])
		}
	}

	report.WriteString(earlierJobReport(t, tg, admin))

	t.Log("\n" + report.String())
	logged = true

	failed := 0
	for _, n := range errorCount {
		failed += n
	}
	if failed > 0 {
		t.Errorf("%d cycles failed (see the log)", failed)
	}
	// The test helpers depend on this: with their settings, a SELECT reads the row that the
	// INSERT before it wrote.
	for _, protocol := range protocols {
		if n := wrongRows[key{group: jobCase, protocol: protocol}]; n > 0 {
			t.Errorf("%s, %s: %d cycles did not read the inserted row", jobCase, protocol, n)
		}
	}
	if stopped != "" {
		t.Errorf("the cycles stopped early: %s", stopped)
	}
}

// earlierJobReport reads the server time of the queries of an earlier `Tests cloud` job from
// system.query_log, by query kind and by test package. It counts only the queries in the test
// databases of clickhouse-go (clickhouse-go-<test set>-...).
func earlierJobReport(t *testing.T, tg target, conn driver.Conn) string {
	t.Helper()
	var report strings.Builder
	source := "system.query_log"
	if tg.cloud {
		source = "clusterAllReplicas('default', system.query_log)"
	}
	where := fmt.Sprintf(`
		WHERE event_date = toDate('%s')
		  AND event_time BETWEEN toDateTime('%s', 'UTC') AND toDateTime('%s', 'UTC')
		  AND type IN ('QueryFinish', 'ExceptionWhileProcessing')
		  AND is_initial_query
		  AND startsWith(current_database, 'clickhouse-go-')
		  AND (client_name ILIKE '%%clickhouse-go%%' OR http_user_agent ILIKE '%%clickhouse-go%%')`,
		earlierJobStart[:10], earlierJobStart, earlierJobEnd)
	queries := []struct{ title, groupBy string }{
		{
			title: "by query kind",
			groupBy: `multiIf(
				match(query, '(?i)^\\s*CREATE\\s+TABLE'), 'CREATE TABLE',
				match(query, '(?i)^\\s*DROP\\s+TABLE'), 'DROP TABLE',
				match(query, '(?i)^\\s*INSERT'), 'INSERT',
				match(query, '(?i)^\\s*SELECT'), 'SELECT',
				toString(query_kind))`,
		},
		{
			title:   "by test package (test database)",
			groupBy: `extract(current_database, '^clickhouse-go-([a-z_]+)-')`,
		},
	}
	fmt.Fprintf(&report, "\n### Server time of the Go 1.26 job of run 49557043317, a run of PR #2340 (%s to %s UTC)\n\n", earlierJobStart, earlierJobEnd)
	report.WriteString("Only the queries in the test databases (clickhouse-go-<test set>-...): not CREATE and DROP DATABASE, and not the connections to the default database.\n")
	for _, q := range queries {
		query := fmt.Sprintf(`
			SELECT
				%s AS name,
				count() AS queries,
				toFloat64(round(quantile(0.5)(query_duration_ms))) AS p50_ms,
				toFloat64(round(quantile(0.9)(query_duration_ms))) AS p90_ms,
				toFloat64(round(sum(query_duration_ms) / 1000)) AS total_s
			FROM %s
			%s
			GROUP BY name
			ORDER BY total_s DESC`, q.groupBy, source, where)
		fmt.Fprintf(&report, "\n%s:\n\n| name | queries | p50 ms | p90 ms | total s |\n|---|---|---|---|---|\n", q.title)
		err := func() error {
			ctx, cancel := queryContext(3 * time.Minute)
			defer cancel()
			rows, err := conn.Query(ctx, query)
			if err != nil {
				return err
			}
			for rows.Next() {
				var (
					name               string
					count              uint64
					p50, p90, totalSec float64
				)
				if err := rows.Scan(&name, &count, &p50, &p90, &totalSec); err != nil {
					return errors.Join(err, rows.Close())
				}
				fmt.Fprintf(&report, "| %s | %d | %.0f | %.0f | %.0f |\n", name, count, p50, p90, totalSec)
			}
			return errors.Join(rows.Err(), rows.Close())
		}()
		if err != nil {
			t.Logf("earlier job, %s: %s", q.title, tg.describe(err))
			fmt.Fprintf(&report, "(the query failed: see the log)\n")
		}
	}
	return report.String()
}
