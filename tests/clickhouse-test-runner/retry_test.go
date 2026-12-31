package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeCurlPrologue is the start of a fake curl. It reads the URL and the SQL
// (--data-binary), and refuses a call without -fsS (a failed request would
// then exit 0) or without --max-time 60 (a hung server would hang the job).
const fakeCurlPrologue = `#!/usr/bin/env bash
flags=""
timeout=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --data-binary) data="$2"; shift 2 ;;
    --max-time) timeout="$2"; shift 2 ;;
    -fsS) flags="$1"; shift ;;
    -*) shift ;;
    *) url="$1"; shift ;;
  esac
done
if [[ "${flags}" != "-fsS" || "${timeout}" != "60" ]]; then
  echo "fake curl: needs -fsS and --max-time 60" >&2
  exit 99
fi
`

// fakeDir makes the directory of the fakes of a test. Its name has a space,
// so a fake that does not quote a path fails. The fakes get the paths of
// their files in the variables FAKE_<NAME>, never in their source.
func fakeDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "dir with space")
	require.NoError(t, os.Mkdir(dir, 0o755))
	return dir
}

// runBash runs the bash script with the arguments, and returns the exit code
// and the combined output.
func runBash(t *testing.T, env []string, script string, args ...string) (int, string) {
	t.Helper()
	cmd := exec.Command("bash", append([]string{"-c", script, "bash"}, args...)...)
	cmd.Env = append(os.Environ(), env...)
	out, err := cmd.CombinedOutput()
	code := 0
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		code = exitErr.ExitCode()
	} else {
		require.NoError(t, err)
	}
	return code, string(out)
}

// readLines returns the lines of the file, or nil when it does not exist.
func readLines(t *testing.T, file string) []string {
	t.Helper()
	b, err := os.ReadFile(file)
	if err != nil {
		return nil
	}
	return strings.Split(strings.TrimSpace(string(b)), "\n")
}

// retryRun is the result of runRetriesWith.
type retryRun struct {
	code   int
	out    string
	calls  int      // number of runner calls
	events []string // "run <n>" for each runner call, "drop <names>" for each call of the drop command, "curl <url> <SQL>" for each request of the default drop command
}

// runRetries runs run_with_retries of scripts/retry.sh with a fake runner,
// for the tests a, b and c and 2 retries. calls is the bash body of the
// fake runner for each call (1, 2, ...): it prints result lines and exits.
// It returns the exit code, the output, and the number of runner calls.
func runRetries(t *testing.T, calls map[int]string) (int, string, int) {
	t.Helper()
	r := runRetriesWith(t, calls, "")
	return r.code, r.out, r.calls
}

// defaultDrop, as the drop body of runRetriesWith, keeps the real
// drop_command of retry.sh. The fake curl then answers it, and writes each
// request to the events as "curl <url> <SQL>".
const defaultDrop = "default drop command"

// runRetriesWith is runRetries with a fake drop command, in place of the
// command that drops the databases over HTTP. dropBody is its bash body
// (its arguments are the names of the databases, and "${FAKE_DIR}" is a
// directory for its files); empty means success.
// runnerArgs are the arguments of the runner (default: -j 4).
// In the body of a fake runner, `db <name>` prints the `Database: <name>`
// line that the runner prints after a failed test.
func runRetriesWith(t *testing.T, calls map[int]string, dropBody string, runnerArgs ...string) retryRun {
	t.Helper()
	dir := fakeDir(t)
	counter := filepath.Join(dir, "calls")
	events := filepath.Join(dir, "events")
	var body strings.Builder
	body.WriteString("#!/usr/bin/env bash\n")
	body.WriteString("n=$(( $(cat \"${FAKE_COUNTER}\" 2>/dev/null || echo 0) + 1 )); echo $n > \"${FAKE_COUNTER}\"\n")
	body.WriteString("echo \"run $n\" >> \"${FAKE_EVENTS}\"\n")
	body.WriteString("ok() { echo \"[ 1 / 3] $1:      [ OK ] 0.1 sec.\"; }\n")
	body.WriteString("fail() { echo \"[ 1 / 3] $1:      [ FAIL ] 0.1 sec.\"; }\n")
	body.WriteString("db() { echo \"Database: $1\"; }\n")
	body.WriteString("case $n in\n")
	for n, script := range calls {
		body.WriteString(strconv.Itoa(n) + ") " + script + " ;;\n")
	}
	body.WriteString("*) echo \"unexpected call $n\"; exit 99 ;;\nesac\n")
	fake := filepath.Join(dir, "fake-runner.sh")
	require.NoError(t, os.WriteFile(fake, []byte(body.String()), 0o755))
	fakeDrop := filepath.Join(dir, "fake-drop.sh")
	drop := "#!/usr/bin/env bash\necho \"drop $*\" >> \"${FAKE_EVENTS}\"\n" + dropBody + "\n"
	require.NoError(t, os.WriteFile(fakeDrop, []byte(drop), 0o755))
	if dropBody == defaultDrop {
		fakeDrop = ""
	}
	// A fake curl, so that the real drop command never reaches a server. For
	// the listing of the databases of <db>, it answers <db>_1.
	bin := filepath.Join(dir, "bin")
	require.NoError(t, os.Mkdir(bin, 0o755))
	fakeCurl := fakeCurlPrologue + `echo "curl ${url} ${data}" >> "${FAKE_EVENTS}"
if [[ "${data}" =~ startsWith\(name,\ \'([a-z0-9_]+)_\'\) ]]; then echo "${BASH_REMATCH[1]}_1"; fi
`
	require.NoError(t, os.WriteFile(filepath.Join(bin, "curl"), []byte(fakeCurl), 0o755))
	if len(runnerArgs) == 0 {
		runnerArgs = []string{"-j", "4"}
	}

	scripts, err := filepath.Abs("scripts")
	require.NoError(t, err)
	code, out := runBash(t, []string{
		"PATH=" + bin + ":" + os.Getenv("PATH"),
		"FAKE_DIR=" + dir,
		"FAKE_COUNTER=" + counter,
		"FAKE_EVENTS=" + events,
	}, `set -euo pipefail
source "$1/selectors.sh"
source "$1/retry.sh"
runner=("$2")
if [[ -n "$3" ]]; then drop_command=("$3"); fi
server_url=http://server:8123/
tests=(a b c)
status=0
shift 3
run_with_retries 2 "$@" || status=$?
exit "${status}"`, append([]string{scripts, fake, fakeDrop}, runnerArgs...)...)
	n := 0
	if lines := readLines(t, counter); lines != nil {
		n, err = strconv.Atoi(lines[0])
		require.NoError(t, err)
	}
	return retryRun{code: code, out: out, calls: n, events: readLines(t, events)}
}

func TestRetryAllPass(t *testing.T) {
	code, out, calls := runRetries(t, map[int]string{1: "ok a; ok b; ok c; exit 0"})
	assert.Equal(t, 0, code, out)
	assert.Equal(t, 1, calls)
}

func TestRetryFlakyTestPasses(t *testing.T) {
	code, out, calls := runRetries(t, map[int]string{
		1: "ok a; fail b; ok c; exit 1",
		2: "ok b; exit 0",
	})
	assert.Equal(t, 0, code, out)
	assert.Equal(t, 2, calls)
	assert.Contains(t, out, "passed on a retry")
}

func TestRetryBrokenTestFails(t *testing.T) {
	code, out, calls := runRetries(t, map[int]string{
		1: "ok a; fail b; ok c; exit 1",
		2: "fail b; exit 1",
		3: "fail b; exit 1",
	})
	assert.Equal(t, 1, code, out)
	assert.Equal(t, 3, calls)
}

// TestRetryKilledRunIsNotRetried: the runner prints a failure for a and is
// killed before b and c run. A retry of a alone must not make the run pass.
func TestRetryKilledRunIsNotRetried(t *testing.T) {
	code, out, calls := runRetries(t, map[int]string{
		1: "fail a; exit 137",
		2: "ok a; exit 0",
	})
	assert.Equal(t, 137, code, out)
	assert.Equal(t, 1, calls)
	assert.Contains(t, out, "did not complete")
}

// TestRetryIncompleteRunIsNotRetried: the runner exits with 1, but b has no
// result line, so b never ran.
func TestRetryIncompleteRunIsNotRetried(t *testing.T) {
	code, out, calls := runRetries(t, map[int]string{
		1: "fail a; ok c; exit 1",
		2: "ok a; exit 0",
	})
	assert.Equal(t, 1, code, out)
	assert.Equal(t, 1, calls)
	assert.Contains(t, out, "Without a result: b")
}

// TestRetryKilledRetryFails: the retry itself is killed.
func TestRetryKilledRetryFails(t *testing.T) {
	code, out, calls := runRetries(t, map[int]string{
		1: "ok a; fail b; ok c; exit 1",
		2: "exit 137",
	})
	assert.Equal(t, 137, code, out)
	assert.Equal(t, 2, calls)
}

// TestRetrySuccessWithoutAllResultsFails: exit code 0, but a test has no
// result line.
func TestRetrySuccessWithoutAllResultsFails(t *testing.T) {
	code, out, calls := runRetries(t, map[int]string{1: "ok a; ok b; exit 0"})
	assert.Equal(t, 1, code, out)
	assert.Equal(t, 1, calls)
	assert.Contains(t, out, "Without a result: c")
}

// TestRetryDropsDatabasesBeforeRetry: a failed test leaves databases. They
// are dropped after the failed attempt and before the retry.
func TestRetryDropsDatabasesBeforeRetry(t *testing.T) {
	r := runRetriesWith(t, map[int]string{
		1: "ok a; fail b; db test_b1c2; ok c; exit 1",
		2: "ok b; exit 0",
	}, "")
	assert.Equal(t, 0, r.code, r.out)
	assert.Equal(t, []string{"run 1", "drop test_b1c2", "run 2"}, r.events)
	assert.Contains(t, r.out, "passed on a retry")
}

// TestRetryDropsDatabasesOfTheLastAttemptOnly: each drop has the databases
// of the attempt before it, and nothing is dropped after the last attempt.
func TestRetryDropsDatabasesOfTheLastAttemptOnly(t *testing.T) {
	r := runRetriesWith(t, map[int]string{
		1: "ok a; fail b; db test_b1; fail c; db test_c1; exit 1",
		2: "fail b; db test_b2; ok c; exit 1",
		3: "fail b; db test_b3; exit 1",
	}, "")
	assert.Equal(t, 1, r.code, r.out)
	assert.Equal(t, []string{"run 1", "drop test_b1 test_c1", "run 2", "drop test_b2", "run 3"}, r.events)
}

// TestRetryAllPassDropsNothing: a green first attempt has no retry.
func TestRetryAllPassDropsNothing(t *testing.T) {
	r := runRetriesWith(t, map[int]string{1: "ok a; ok b; ok c; exit 0"}, "")
	assert.Equal(t, 0, r.code, r.out)
	assert.Equal(t, []string{"run 1"}, r.events)
}

// TestRetryDropsOnlyDatabasesOfTheRunner: only a name that the runner makes
// (test_<random>) is dropped. Another name, for example of a test with its
// own `Database:` line in the output, is not.
func TestRetryDropsOnlyDatabasesOfTheRunner(t *testing.T) {
	r := runRetriesWith(t, map[int]string{
		1: "ok a; fail b; db default; db system; db 'test_x; DROP'; db test_ok1; echo ' Database: test_indented'; ok c; exit 1",
		2: "ok b; exit 0",
	}, "")
	assert.Equal(t, 0, r.code, r.out)
	assert.Equal(t, []string{"run 1", "drop test_ok1", "run 2"}, r.events)
}

// TestRetryWithoutDatabaseLinesDropsNothing: a failed test with no
// `Database:` line (the output has none) has nothing to drop.
func TestRetryWithoutDatabaseLinesDropsNothing(t *testing.T) {
	r := runRetriesWith(t, map[int]string{
		1: "ok a; fail b; ok c; exit 1",
		2: "ok b; exit 0",
	}, "")
	assert.Equal(t, 0, r.code, r.out)
	assert.Equal(t, []string{"run 1", "run 2"}, r.events)
}

// TestRetryFailedDropStillRetries: a failed drop is a warning. The retry
// runs, and its result decides.
func TestRetryFailedDropStillRetries(t *testing.T) {
	r := runRetriesWith(t, map[int]string{
		1: "ok a; fail b; db test_b1; ok c; exit 1",
		2: "ok b; exit 0",
	}, "exit 1")
	assert.Equal(t, 0, r.code, r.out)
	assert.Equal(t, []string{"run 1", "drop test_b1", "run 2"}, r.events)
	assert.Contains(t, r.out, "could not drop")
}

// TestRetryFailedDropIsTriedAgain: the first drop fails, so the second drop
// has its databases and the databases of the second attempt. The run still
// goes on after the failed drop.
func TestRetryFailedDropIsTriedAgain(t *testing.T) {
	r := runRetriesWith(t, map[int]string{
		1: "ok a; fail b; db test_b1; ok c; exit 1",
		2: "fail b; db test_b2; exit 1",
		3: "ok b; exit 0",
	}, `if [[ ! -e "${FAKE_DIR}/failed-once" ]]; then touch "${FAKE_DIR}/failed-once"; exit 1; fi`)
	assert.Equal(t, 0, r.code, r.out)
	assert.Equal(t, []string{"run 1", "drop test_b1", "run 2", "drop test_b1 test_b2", "run 3"}, r.events)
}

// TestRetryIncompleteRunDropsNothing: an attempt that did not complete is
// not retried, so nothing is dropped, and the databases stay for a look.
func TestRetryIncompleteRunDropsNothing(t *testing.T) {
	r := runRetriesWith(t, map[int]string{
		1: "fail a; db test_a1; exit 137",
		2: "ok a; exit 0",
	}, "")
	assert.Equal(t, 137, r.code, r.out)
	assert.Equal(t, []string{"run 1"}, r.events)
}

// TestRetryDefaultDropCommandUsesTheServer: with no fake, run_with_retries
// lists and drops the databases over HTTP at server_url, before the retry.
func TestRetryDefaultDropCommandUsesTheServer(t *testing.T) {
	r := runRetriesWith(t, map[int]string{
		1: "ok a; fail b; db test_b1c2; ok c; exit 1",
		2: "ok b; exit 0",
	}, defaultDrop)
	assert.Equal(t, 0, r.code, r.out)
	assert.Equal(t, []string{
		"run 1",
		"curl http://server:8123/ SELECT encodeURLComponent(name) FROM system.databases WHERE name = 'test_b1c2' OR startsWith(name, 'test_b1c2_') ORDER BY name FORMAT TSVRaw",
		"curl http://server:8123/?param_n=test_b1c2_1 DROP DATABASE IF EXISTS {n:Identifier} SYNC",
		"run 2",
	}, r.events)
}

// TestRetryDropsNothingWhenTheRunnerKeepsDatabases: with --database, the
// databases are the user's, and with --no-drop and --no-drop-if-fail the user
// wants to look at them.
func TestRetryDropsNothingWhenTheRunnerKeepsDatabases(t *testing.T) {
	// The argument parser of the runner also takes a prefix of a long option.
	for _, args := range [][]string{
		{"--database=test_mine"}, {"--databas=test_mine"}, {"--da=test_mine"}, {"--database", "test_mine"},
		{"--datab", "test_mine"}, {"--no-drop"}, {"--no-drop-if-fail"}, {"--no-drop-i"}, {"--no-drop-if"},
	} {
		r := runRetriesWith(t, map[int]string{
			1: "ok a; fail b; db test_mine; ok c; exit 1",
			2: "ok b; exit 0",
		}, "", args...)
		assert.Equal(t, 0, r.code, strings.Join(args, " ")+"\n"+r.out)
		assert.Equal(t, []string{"run 1", "run 2"}, r.events, strings.Join(args, " "))
	}
}

// TestRetryDropsWithOtherRunnerArguments: an argument that is not about the
// databases does not stop the drop, also when it starts like one or is empty.
func TestRetryDropsWithOtherRunnerArguments(t *testing.T) {
	for _, args := range [][]string{
		{"--no-random-settings", "-j", "4"},
		{"--no-stateful"},
		{"--dont_retry_failures", "--hide-db-name"},
		{"-d"},
		{""},
		{"-"},
	} {
		r := runRetriesWith(t, map[int]string{
			1: "ok a; fail b; db test_b1c2; ok c; exit 1",
			2: "ok b; exit 0",
		}, "", args...)
		assert.Equal(t, []string{"run 1", "drop test_b1c2", "run 2"}, r.events, strings.Join(args, " "))
	}
}

// runDrop runs drop_leftover_databases for the databases with a fake curl.
// listings is the answer of the fake to the listing of each database (one
// name in each line). The fake fails each request that has failOn in its URL
// or SQL (when failOn is not empty). It returns the exit code, the output
// and the requests that curl got (the URL and the SQL, one request each,
// also a failed one).
func runDrop(t *testing.T, listings map[string]string, failOn string, databases ...string) (int, string, []string) {
	t.Helper()
	dir := fakeDir(t)
	requests := filepath.Join(dir, "requests")
	listDir := filepath.Join(dir, "listings")
	require.NoError(t, os.Mkdir(listDir, 0o755))
	for db, names := range listings {
		require.NoError(t, os.WriteFile(filepath.Join(listDir, db), []byte(names), 0o644))
	}
	failFile := filepath.Join(dir, "fail-on")
	require.NoError(t, os.WriteFile(failFile, []byte(failOn), 0o644))
	fakeCurl := fakeCurlPrologue + `echo "${url} ${data}" >> "${FAKE_REQUESTS}"
fail_on="$(cat "${FAKE_FAIL_ON}")"
if [[ -n "${fail_on}" && "${url} ${data}" == *"${fail_on}"* ]]; then exit 22; fi
if [[ "${data}" =~ ^SELECT.*\ name\ =\ \'([a-z0-9_]+)\' ]]; then cat "${FAKE_LISTINGS}/${BASH_REMATCH[1]}" 2>/dev/null || true; fi
`
	bin := filepath.Join(dir, "bin")
	require.NoError(t, os.Mkdir(bin, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "curl"), []byte(fakeCurl), 0o755))

	scripts, err := filepath.Abs("scripts")
	require.NoError(t, err)
	code, out := runBash(t, []string{
		"PATH=" + bin + ":" + os.Getenv("PATH"),
		"FAKE_REQUESTS=" + requests,
		"FAKE_LISTINGS=" + listDir,
		"FAKE_FAIL_ON=" + failFile,
	}, `set -euo pipefail
scripts="$1"
shift
source "${scripts}/retry.sh"
server_url=http://server:8123/
status=0
drop_leftover_databases "$@" || status=$?
exit "${status}"`, append([]string{scripts}, databases...)...)
	return code, out, readLines(t, requests)
}

// selectOf is the SQL of the listing of the databases of db.
func selectOf(db string) string {
	return "http://server:8123/ SELECT encodeURLComponent(name) FROM system.databases WHERE name = '" + db +
		"' OR startsWith(name, '" + db + "_') ORDER BY name FORMAT TSVRaw"
}

// dropOf is the request that drops the database with the URL-encoded name.
func dropOf(name string) string {
	return "http://server:8123/?param_n=" + name + " DROP DATABASE IF EXISTS {n:Identifier} SYNC"
}

// TestDropLeftoverDatabases: it drops the main database and the databases
// that start with its name and `_`, each one once, and no other database.
func TestDropLeftoverDatabases(t *testing.T) {
	code, out, reqs := runDrop(t, map[string]string{"test_a1b2": "test_a1b2\ntest_a1b2_1\ntest_a1b2_2\n"}, "", "test_a1b2")
	assert.Equal(t, 0, code, out)
	assert.Equal(t, []string{
		selectOf("test_a1b2"),
		dropOf("test_a1b2"),
		dropOf("test_a1b2_1"),
		dropOf("test_a1b2_2"),
	}, reqs)
	assert.Contains(t, out, "Dropped the databases that the failed tests left: test_a1b2 test_a1b2_1 test_a1b2_2")
}

// TestDropLeftoverDatabasesNothingLeft: a database that is gone already (the
// normal case of the main database) needs no drop and no message.
func TestDropLeftoverDatabasesNothingLeft(t *testing.T) {
	code, out, reqs := runDrop(t, nil, "", "test_a1b2")
	assert.Equal(t, 0, code, out)
	assert.Equal(t, []string{selectOf("test_a1b2")}, reqs)
	assert.NotContains(t, out, "Dropped")
}

// TestDropLeftoverDatabasesOfEveryName: it lists and drops for each name,
// with the answer of that name.
func TestDropLeftoverDatabasesOfEveryName(t *testing.T) {
	code, out, reqs := runDrop(t, map[string]string{"test_x1": "test_x1_1\n", "test_y2": "test_y2_7\n"}, "", "test_x1", "test_y2")
	assert.Equal(t, 0, code, out)
	assert.Equal(t, []string{
		selectOf("test_x1"),
		dropOf("test_x1_1"),
		selectOf("test_y2"),
		dropOf("test_y2_7"),
	}, reqs)
}

// TestDropLeftoverDatabasesOddNames: a name with a character other than
// letters, digits and `_` is dropped too. The server gives it URL-encoded, and
// the drop passes it as the parameter of an identifier, so it is never put
// into a statement.
func TestDropLeftoverDatabasesOddNames(t *testing.T) {
	code, out, reqs := runDrop(t, map[string]string{"test_a1b2": "test_a1b2_archive-1\ntest_a1b2_a%20b\ntest_a1b2_q%60t\n"}, "", "test_a1b2")
	assert.Equal(t, 0, code, out)
	assert.Equal(t, []string{
		selectOf("test_a1b2"),
		dropOf("test_a1b2_archive-1"),
		dropOf("test_a1b2_a%20b"),
		dropOf("test_a1b2_q%60t"),
	}, reqs)
}

// TestDropLeftoverDatabasesServerError: a failed request is an error of the
// function, not a stop of the script.
func TestDropLeftoverDatabasesServerError(t *testing.T) {
	code, out, reqs := runDrop(t, nil, "SELECT", "test_a1b2")
	assert.Equal(t, 1, code, out)
	assert.Len(t, reqs, 1)
	assert.Contains(t, out, "could not list the databases of 'test_a1b2'")
}

// TestDropLeftoverDatabasesFailedListingGoesOn: when the listing of one
// database fails, the next database is still dropped.
func TestDropLeftoverDatabasesFailedListingGoesOn(t *testing.T) {
	code, out, reqs := runDrop(t, map[string]string{"test_y2": "test_y2_1\n"}, "name = 'test_x1'", "test_x1", "test_y2")
	assert.Equal(t, 1, code, out)
	assert.Equal(t, []string{selectOf("test_x1"), selectOf("test_y2"), dropOf("test_y2_1")}, reqs)
	assert.Contains(t, out, "Dropped the databases that the failed tests left: test_y2_1")
}

// TestDropLeftoverDatabasesFailedDropGoesOn: when one drop fails, the others
// are still dropped, and the message names only the databases that were
// dropped.
func TestDropLeftoverDatabasesFailedDropGoesOn(t *testing.T) {
	code, out, reqs := runDrop(t, map[string]string{"test_a1b2": "test_a1b2_1\ntest_a1b2_2\n"}, "param_n=test_a1b2_1 ", "test_a1b2")
	assert.Equal(t, 1, code, out)
	assert.Equal(t, []string{selectOf("test_a1b2"), dropOf("test_a1b2_1"), dropOf("test_a1b2_2")}, reqs)
	assert.Contains(t, out, "could not drop the database 'test_a1b2_1'")
	assert.Contains(t, out, "Dropped the databases that the failed tests left: test_a1b2_2\n")
}
