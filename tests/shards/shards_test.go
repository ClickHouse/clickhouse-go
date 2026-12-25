// Package shards tests go-test-shards.sh, which the Cloud workflow uses to run the tests of the
// slowest packages in several go test processes at the same time.
package shards

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// module is a small Go module. Package a has 7 tests that the source search finds, and 4 that it
// does not find: a test on one line, a signature on two lines, an example, and a test of the
// external test package with the same name as a test of package a. Package b is not split.
var module = map[string]string{
	"go.mod": "module example.com/shards\n\ngo 1.21\n",
	"a/a_test.go": `package a

import "testing"

func TestA1(t *testing.T) {
}

func TestA2(t *testing.T) {
}

func TestA3(t *testing.T) {
}

func TestA4(t *testing.T) {
}

func TestA5(t *testing.T) {
}

func TestA6(t *testing.T) {
}

func TestSame(t *testing.T) {
}

func TestOneLine(t *testing.T) { t.Log("one line") }

func TestTwoLines(
	t *testing.T,
) {
}

func Example() {
	// Output:
}
`,
	"a/x_test.go": `package a_test

import "testing"

func TestSame(t *testing.T) {
}
`,
	"b/b_test.go": `package b

import "testing"

func TestB(t *testing.T) {
}
`,
}

// writeModule writes the module and the changed files to a new directory.
func writeModule(t *testing.T, changed map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for _, files := range []map[string]string{module, changed} {
		for name, content := range files {
			path := filepath.Join(dir, name)
			require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
			require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
		}
	}
	return dir
}

// runShards runs the script in dir and returns its exit code and output.
func runShards(t *testing.T, dir string, args ...string) (int, string) {
	t.Helper()
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("bash is not available")
	}
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("go is not on the PATH")
	}
	script, err := filepath.Abs("go-test-shards.sh")
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, bash, append([]string{script}, args...)...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOFLAGS=", "GOWORK=off", "GOTOOLCHAIN=local", "GOPROXY=off")
	// At the deadline, stop the script with SIGTERM, so that it stops its groups too.
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 10 * time.Second
	out, err := cmd.CombinedOutput()
	require.NoError(t, ctx.Err(), "the script did not stop:\n%s", out)
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return exitErr.ExitCode(), string(out)
	}
	require.NoError(t, err, string(out))
	return 0, string(out)
}

var resultLine = regexp.MustCompile(`(?m)^--- (PASS|FAIL): (\S+) `)

// results counts the top-level results of each test.
func results(output string) map[string]int {
	counts := map[string]int{}
	for _, m := range resultLine.FindAllStringSubmatch(output, -1) {
		counts[m[1]+" "+m[2]]++
	}
	return counts
}

// group returns the output of one group: from its header to the next line of the script.
func group(t *testing.T, output, header string) string {
	t.Helper()
	start := strings.Index(output, "go-test-shards: ok    "+header)
	require.GreaterOrEqual(t, start, 0, "no passed group %q in:\n%s", header, output)
	rest := output[start+1:]
	if end := strings.Index(rest, "\ngo-test-shards: "); end >= 0 {
		rest = rest[:end]
	}
	return rest
}

func TestEachTestRunsOnce(t *testing.T) {
	dir := writeModule(t, nil)
	code, output := runShards(t, dir, "./a=3", "--", "-count=1", "-v")
	require.Equal(t, 0, code, output)

	assert.Equal(t, map[string]int{
		"PASS TestA1": 1, "PASS TestA2": 1, "PASS TestA3": 1, "PASS TestA4": 1, "PASS TestA5": 1,
		"PASS TestA6": 1, "PASS TestSame": 2, "PASS TestOneLine": 1, "PASS TestTwoLines": 1,
		"PASS Example": 1, "PASS TestB": 1,
	}, results(output), output)

	// The names go to the groups in turn, in source order.
	assert.Equal(t, map[string]int{"PASS TestA1": 1, "PASS TestA4": 1, "PASS TestSame": 2},
		results(group(t, output, "./a group 1/3 (tests: 3)")))
	assert.Equal(t, map[string]int{"PASS TestA2": 1, "PASS TestA5": 1},
		results(group(t, output, "./a group 2/3 (tests: 2)")))
	// The last group also runs the tests that the source search does not find.
	assert.Equal(t, map[string]int{
		"PASS TestA3": 1, "PASS TestA6": 1, "PASS TestOneLine": 1, "PASS TestTwoLines": 1, "PASS Example": 1,
	}, results(group(t, output, "./a group 3/3 (tests: 2, and each test that the source search did not find)")))
}

func TestFailures(t *testing.T) {
	tests := []struct {
		name    string
		changed map[string]string
		result  string
	}{
		{
			name:    "test of a group",
			changed: map[string]string{"a/fail_test.go": "package a\n\nimport \"testing\"\n\nfunc TestFail(t *testing.T) {\n\tt.Fatal(\"fail\")\n}\n"},
			result:  "  FAIL  exit status 1, ./a group 2/3 (tests: 3)",
		},
		{
			name:    "test of the other packages",
			changed: map[string]string{"b/fail_test.go": "package b\n\nimport \"testing\"\n\nfunc TestFail(t *testing.T) {\n\tt.Fatal(\"fail\")\n}\n"},
			result:  "  FAIL  other packages: exit status 1",
		},
		{
			name:    "package that does not load",
			changed: map[string]string{"c/c_test.go": "package c\n", "c/d_test.go": "package d\n"},
			result:  "  FAIL  other packages: exit status 1",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := writeModule(t, tt.changed)
			code, output := runShards(t, dir, "./a=3", "--", "-count=1", "-v")
			assert.Equal(t, 1, code, output)
			assert.Contains(t, output, "\n"+tt.result+"\n")
			// The other tests still run.
			assert.Equal(t, 1, results(output)["PASS TestB"], output)
			assert.Equal(t, 1, results(output)["PASS TestA1"], output)
		})
	}
}

func TestInvalidList(t *testing.T) {
	dir := writeModule(t, nil)
	for _, spec := range []string{"./a", "./a=0", "./a=x", "./a=2 example.com/shards/a=2"} {
		t.Run(spec, func(t *testing.T) {
			code, output := runShards(t, dir, spec, "--", "-count=1")
			assert.Equal(t, 2, code, output)
			assert.NotContains(t, output, "--- PASS", output)
		})
	}
}

func TestBuildFlags(t *testing.T) {
	// Package e has only files for the build tag, so `go list` finds it only with the tag.
	dir := writeModule(t, map[string]string{
		"a/tag_test.go": "//go:build shardtag\n\npackage a\n\nimport \"testing\"\n\nfunc TestTag(t *testing.T) {\n}\n",
		"e/e_test.go":   "//go:build shardtag\n\npackage e\n\nimport \"testing\"\n\nfunc TestE(t *testing.T) {\n}\n",
	})
	code, output := runShards(t, dir, "./a=3", "-tags=shardtag", "--", "-count=1", "-v")
	require.Equal(t, 0, code, output)
	assert.Equal(t, 1, results(output)["PASS TestE"], output)
	assert.Equal(t, 1, results(output)["PASS TestTag"], output)
	// The tagged file is in the source search: 8 names, so group 2 has TestTag.
	assert.Equal(t, map[string]int{"PASS TestA2": 1, "PASS TestA5": 1, "PASS TestTag": 1},
		results(group(t, output, "./a group 2/3 (tests: 3)")))
}

func TestNamePrefix(t *testing.T) {
	// TestA10 goes to group 2, and group 1 has TestA1: the filter of group 1 must not match TestA10.
	dir := writeModule(t, map[string]string{
		"a/z_test.go": "package a\n\nimport \"testing\"\n\nfunc TestA10(t *testing.T) {\n}\n",
	})
	code, output := runShards(t, dir, "./a=3", "--", "-count=1", "-v")
	require.Equal(t, 0, code, output)
	assert.Equal(t, 1, results(output)["PASS TestA10"], output)
	assert.Equal(t, 1, results(output)["PASS TestA1"], output)
}
