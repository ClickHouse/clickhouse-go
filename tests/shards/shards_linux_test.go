//go:build linux

package shards

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// blockingTest writes the PID of its test binary and then blocks.
const blockingTest = `
func TestBlock%[1]d(t *testing.T) {
	pid := []byte(strconv.Itoa(os.Getpid()))
	if err := os.WriteFile(filepath.Join(os.Getenv("SHARDS_PIDS"), "%[1]d"), pid, 0o644); err != nil {
		t.Fatal(err)
	}
	time.Sleep(time.Hour)
}
`

func TestStopOnSignal(t *testing.T) {
	src := "package a\n\nimport (\n\t\"os\"\n\t\"path/filepath\"\n\t\"strconv\"\n\t\"testing\"\n\t\"time\"\n)\n"
	for i := 1; i <= 3; i++ {
		src += fmt.Sprintf(blockingTest, i)
	}
	dir := writeModule(t, map[string]string{"a/a_test.go": src, "a/x_test.go": "package a_test\n"})
	pids := t.TempDir()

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
	cmd := exec.CommandContext(ctx, bash, script, "./a=3", "--", "-count=1", "-v")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOFLAGS=", "GOWORK=off", "GOTOOLCHAIN=local", "GOPROXY=off", "SHARDS_PIDS="+pids)
	// When the test stops early, the deferred cancel stops the script, and the script its groups.
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 10 * time.Second
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	require.NoError(t, cmd.Start())

	// The three groups run at the same time: each test blocks, so the PIDs of all three tests are
	// there only when the groups run at the same time.
	var testPIDs []int
	require.Eventually(t, func() bool {
		testPIDs = nil
		for i := 1; i <= 3; i++ {
			b, err := os.ReadFile(filepath.Join(pids, strconv.Itoa(i)))
			if err != nil {
				return false
			}
			pid, err := strconv.Atoi(string(b))
			if err != nil {
				return false
			}
			testPIDs = append(testPIDs, pid)
		}
		return true
	}, time.Minute, 50*time.Millisecond, "the groups did not run at the same time")

	require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
	err = cmd.Wait()
	require.Error(t, err, output.String())
	require.NoError(t, ctx.Err(), "the script did not stop:\n%s", output.String())

	// The script prints what each group wrote, and no test binary is left.
	for i := 1; i <= 3; i++ {
		assert.Contains(t, output.String(), fmt.Sprintf("go-test-shards: stopped (exit status 143): ./a group %d/3 (tests: 1", i))
		assert.Contains(t, output.String(), fmt.Sprintf("=== RUN   TestBlock%d\n", i))
	}
	for _, pid := range testPIDs {
		assert.Eventually(t, func() bool { return !running(pid) }, 10*time.Second, 50*time.Millisecond,
			"test binary %d still runs", pid)
	}
}

// running reports whether the process runs: it exists and is not a zombie.
func running(pid int) bool {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return false
	}
	// The state follows the command name in parentheses.
	fields := strings.Fields(string(b[bytes.LastIndexByte(b, ')')+1:]))
	return len(fields) > 0 && fields[0] != "Z"
}
