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
// then exit 0) or --max-time (a hung server would hang the job).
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
if [[ "${flags}" != "-fsS" || -z "${timeout}" ]]; then
  echo "fake curl: needs -fsS and --max-time" >&2
  exit 99
fi
`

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
// request to the events as "curl <SQL>".
const defaultDrop = "default drop command"

// runRetriesWith is runRetries with a fake drop command, in place of the
// command that drops the databases over HTTP. dropBody is its bash body
// (its arguments are the names of the databases); empty means success.
// runnerArgs are the arguments of the runner (default: -j 4).
// In the body of a fake runner, `db <name>` prints the `Database: <name>`
// line that the runner prints after a failed test.
func runRetriesWith(t *testing.T, calls map[int]string, dropBody string, runnerArgs ...string) retryRun {
	t.Helper()
	dir := t.TempDir()
	counter := filepath.Join(dir, "calls")
	events := filepath.Join(dir, "events")
	var body strings.Builder
	body.WriteString("#!/usr/bin/env bash\n")
	body.WriteString("n=$(( $(cat " + counter + " 2>/dev/null || echo 0) + 1 )); echo $n > " + counter + "\n")
	body.WriteString("echo \"run $n\" >> " + events + "\n")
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
	drop := "#!/usr/bin/env bash\necho \"drop $*\" >> " + events + "\n" + dropBody + "\n"
	require.NoError(t, os.WriteFile(fakeDrop, []byte(drop), 0o755))
	if dropBody == defaultDrop {
		fakeDrop = ""
	}
	// A fake curl, so that the real drop command never reaches a server. For
	// the listing of the databases of <db>, it answers <db>_1.
	bin := filepath.Join(dir, "bin")
	require.NoError(t, os.Mkdir(bin, 0o755))
	fakeCurl := fakeCurlPrologue + `echo "curl ${url} ${data}" >> ` + events + `
if [[ "${data}" =~ startsWith\(name,\ \'([a-z0-9_]+)_\'\) ]]; then echo "${BASH_REMATCH[1]}_1"; fi
`
	require.NoError(t, os.WriteFile(filepath.Join(bin, "curl"), []byte(fakeCurl), 0o755))
	if len(runnerArgs) == 0 {
		runnerArgs = []string{"-j", "4"}
	}

	scripts, err := filepath.Abs("scripts")
	require.NoError(t, err)
	cmd := exec.Command("bash", append([]string{"-c", `set -euo pipefail
source "$1/selectors.sh"
source "$1/retry.sh"
runner=("$2")
if [[ -n "$3" ]]; then drop_command=("$3"); fi
server_url=http://server:8123/
tests=(a b c)
status=0
shift 3
run_with_retries 2 "$@" || status=$?
exit "${status}"`, "bash", scripts, fake, fakeDrop}, runnerArgs...)...)
	cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"))
	out, err := cmd.CombinedOutput()
	code := 0
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		code = exitErr.ExitCode()
	} else {
		require.NoError(t, err)
	}
	n := 0
	if b, err := os.ReadFile(counter); err == nil {
		n, err = strconv.Atoi(strings.TrimSpace(string(b)))
		require.NoError(t, err)
	}
	var evs []string
	if b, err := os.ReadFile(events); err == nil {
		evs = strings.Split(strings.TrimSpace(string(b)), "\n")
	}
	return retryRun{code: code, out: string(out), calls: n, events: evs}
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

// runDrop runs drop_leftover_databases for the databases with a fake curl
// that answers the listing of the databases with listing, and fails each
// request whose SQL has failOn (when it is not empty). It returns the exit
// code, the output and the requests that curl got (the URL and the SQL, one
// request each, also a failed one).
func runDrop(t *testing.T, listing, failOn string, databases ...string) (int, string, []string) {
	t.Helper()
	dir := t.TempDir()
	requests := filepath.Join(dir, "requests")
	listFile := filepath.Join(dir, "listing")
	require.NoError(t, os.WriteFile(listFile, []byte(listing), 0o644))
	failFile := filepath.Join(dir, "fail-on")
	require.NoError(t, os.WriteFile(failFile, []byte(failOn), 0o644))
	fakeCurl := fakeCurlPrologue + `echo "${url} ${data}" >> ` + requests + `
fail_on="$(cat ` + failFile + `)"
if [[ -n "${fail_on}" && "${data}" == *"${fail_on}"* ]]; then exit 22; fi
case "${data}" in
  SELECT*) cat ` + listFile + ` ;;
esac
`
	bin := filepath.Join(dir, "bin")
	require.NoError(t, os.Mkdir(bin, 0o755))
	require.NoError(t, os.WriteFile(filepath.Join(bin, "curl"), []byte(fakeCurl), 0o755))

	scripts, err := filepath.Abs("scripts")
	require.NoError(t, err)
	cmd := exec.Command("bash", append([]string{"-c", `set -euo pipefail
scripts="$1"
shift
source "${scripts}/retry.sh"
server_url=http://server:8123/
status=0
drop_leftover_databases "$@" || status=$?
exit "${status}"`, "bash", scripts}, databases...)...)
	cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"))
	out, err := cmd.CombinedOutput()
	code := 0
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		code = exitErr.ExitCode()
	} else {
		require.NoError(t, err)
	}
	var reqs []string
	if b, err := os.ReadFile(requests); err == nil {
		reqs = strings.Split(strings.TrimSpace(string(b)), "\n")
	}
	return code, string(out), reqs
}

// TestDropLeftoverDatabases: it drops the main database and the databases
// that start with its name and `_`, each one once, and no other database.
func TestDropLeftoverDatabases(t *testing.T) {
	code, out, reqs := runDrop(t, "test_a1b2\ntest_a1b2_1\ntest_a1b2_2\n", "", "test_a1b2")
	assert.Equal(t, 0, code, out)
	assert.Equal(t, []string{
		"http://server:8123/ SELECT name FROM system.databases WHERE name = 'test_a1b2' OR startsWith(name, 'test_a1b2_') ORDER BY name",
		"http://server:8123/ DROP DATABASE IF EXISTS `test_a1b2` SYNC",
		"http://server:8123/ DROP DATABASE IF EXISTS `test_a1b2_1` SYNC",
		"http://server:8123/ DROP DATABASE IF EXISTS `test_a1b2_2` SYNC",
	}, reqs)
	assert.Contains(t, out, "Dropped the databases that the failed tests left: test_a1b2 test_a1b2_1 test_a1b2_2")
}

// TestDropLeftoverDatabasesNothingLeft: a database that is gone already (the
// normal case of the main database) needs no drop and no message.
func TestDropLeftoverDatabasesNothingLeft(t *testing.T) {
	code, out, reqs := runDrop(t, "", "", "test_a1b2")
	assert.Equal(t, 0, code, out)
	assert.Len(t, reqs, 1)
	assert.NotContains(t, out, "Dropped")
}

// TestDropLeftoverDatabasesOfEveryName: it lists and drops for each name.
func TestDropLeftoverDatabasesOfEveryName(t *testing.T) {
	code, out, reqs := runDrop(t, "test_x1_1\n", "", "test_x1", "test_y2")
	assert.Equal(t, 0, code, out)
	require.Len(t, reqs, 4)
	assert.Contains(t, reqs[0], "'test_x1'")
	assert.Contains(t, reqs[2], "'test_y2'")
}

// TestDropLeftoverDatabasesSkipsOddNames: a name with other characters than
// letters, digits and `_` is not put into a statement.
func TestDropLeftoverDatabasesSkipsOddNames(t *testing.T) {
	code, out, reqs := runDrop(t, "test_a1b2_1\ntest_a1b2_`x\n", "", "test_a1b2")
	assert.Equal(t, 1, code, out)
	assert.Len(t, reqs, 2)
	assert.Contains(t, out, "not dropping the database 'test_a1b2_`x'")
}

// TestDropLeftoverDatabasesServerError: a failed request is an error of the
// function, not a stop of the script.
func TestDropLeftoverDatabasesServerError(t *testing.T) {
	code, out, reqs := runDrop(t, "", "SELECT", "test_a1b2")
	assert.Equal(t, 1, code, out)
	assert.Len(t, reqs, 1)
	assert.Contains(t, out, "could not list the databases of 'test_a1b2'")
}

// TestDropLeftoverDatabasesFailedListingGoesOn: when the listing of one
// database fails, the next database is still dropped.
func TestDropLeftoverDatabasesFailedListingGoesOn(t *testing.T) {
	code, out, reqs := runDrop(t, "test_y2_1\n", "name = 'test_x1'", "test_x1", "test_y2")
	assert.Equal(t, 1, code, out)
	require.Len(t, reqs, 3)
	assert.Contains(t, reqs[1], "'test_y2'")
	assert.Contains(t, reqs[2], "DROP DATABASE IF EXISTS `test_y2_1` SYNC")
	assert.Contains(t, out, "Dropped the databases that the failed tests left: test_y2_1")
}

// TestDropLeftoverDatabasesFailedDropGoesOn: when one drop fails, the others
// are still dropped, and the message names only the databases that were
// dropped.
func TestDropLeftoverDatabasesFailedDropGoesOn(t *testing.T) {
	code, out, reqs := runDrop(t, "test_a1b2_1\ntest_a1b2_2\n", "`test_a1b2_1`", "test_a1b2")
	assert.Equal(t, 1, code, out)
	require.Len(t, reqs, 3)
	assert.Contains(t, reqs[2], "`test_a1b2_2`")
	assert.Contains(t, out, "could not drop the database 'test_a1b2_1'")
	assert.Contains(t, out, "Dropped the databases that the failed tests left: test_a1b2_2\n")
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
		"curl http://server:8123/ SELECT name FROM system.databases WHERE name = 'test_b1c2' OR startsWith(name, 'test_b1c2_') ORDER BY name",
		"curl http://server:8123/ DROP DATABASE IF EXISTS `test_b1c2_1` SYNC",
		"run 2",
	}, r.events)
}

// TestRetryDropsNothingWhenTheRunnerKeepsDatabases: with --database, the
// databases are the user's, and with --no-drop and --no-drop-if-fail the user
// wants to look at them.
func TestRetryDropsNothingWhenTheRunnerKeepsDatabases(t *testing.T) {
	// The argument parser of the runner also takes a prefix of a long option.
	for _, arg := range []string{"--database=test_mine", "--databas=test_mine", "--da=test_mine", "--no-drop", "--no-drop-if-fail", "--no-drop-i", "--no-drop-if"} {
		r := runRetriesWith(t, map[int]string{
			1: "ok a; fail b; db test_mine; ok c; exit 1",
			2: "ok b; exit 0",
		}, "", "-j", "4", arg)
		assert.Equal(t, 0, r.code, arg+"\n"+r.out)
		assert.Equal(t, []string{"run 1", "run 2"}, r.events, arg)
	}
	r := runRetriesWith(t, map[int]string{
		1: "ok a; fail b; db test_mine; ok c; exit 1",
		2: "ok b; exit 0",
	}, "", "--database", "test_mine")
	assert.Equal(t, []string{"run 1", "run 2"}, r.events, "--database test_mine")
	r = runRetriesWith(t, map[int]string{
		1: "ok a; fail b; db test_mine; ok c; exit 1",
		2: "ok b; exit 0",
	}, "", "--datab", "test_mine")
	assert.Equal(t, []string{"run 1", "run 2"}, r.events, "--datab test_mine")
}

// TestRetryDropsWithOtherRunnerArguments: an argument that is not about the
// databases does not stop the drop, also when it starts like one.
func TestRetryDropsWithOtherRunnerArguments(t *testing.T) {
	for _, args := range [][]string{
		{"--no-random-settings", "-j", "4"},
		{"--no-stateful"},
		{"--dont_retry_failures", "--hide-db-name"},
		{"-d"},
	} {
		r := runRetriesWith(t, map[int]string{
			1: "ok a; fail b; db test_b1c2; ok c; exit 1",
			2: "ok b; exit 0",
		}, "", args...)
		assert.Equal(t, []string{"run 1", "drop test_b1c2", "run 2"}, r.events, strings.Join(args, " "))
	}
}
