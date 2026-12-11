package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

func TestMain(m *testing.M) {
	if os.Getenv("RELEASE_FAKE_GH") == "1" {
		os.Exit(fakeGHMain(os.Args[1:]))
	}
	os.Exit(m.Run())
}

type fakePR struct {
	Number int    `json:"number"`
	Base   string `json:"base"`
	Head   string `json:"head"`
	Title  string `json:"title"`
	Body   string `json:"body"`
	State  string `json:"state"`
}

type fakeRelease struct {
	ID              int    `json:"id"`
	URL             string `json:"url"`
	TagName         string `json:"tag_name"`
	Draft           bool   `json:"draft"`
	TargetCommitish string `json:"target_commitish"`
}

type fakeGHState struct {
	PRs      []fakePR      `json:"prs"`
	Releases []fakeRelease `json:"releases"`
	Calls    []string      `json:"calls"`
}

func fakeGHMain(args []string) int {
	statePath := os.Getenv("RELEASE_FAKE_GH_STATE")
	if statePath == "" {
		fmt.Fprintln(os.Stderr, "RELEASE_FAKE_GH_STATE is not set")
		return 1
	}

	raw, err := os.ReadFile(statePath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read state: %v\n", err)
		return 1
	}
	var state fakeGHState
	if err := json.Unmarshal(raw, &state); err != nil {
		fmt.Fprintf(os.Stderr, "unmarshal state: %v\n", err)
		return 1
	}
	state.Calls = append(state.Calls, strings.Join(args, " "))

	save := func() int {
		out, err := json.MarshalIndent(state, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "marshal state: %v\n", err)
			return 1
		}
		if err := os.WriteFile(statePath, out, 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write state: %v\n", err)
			return 1
		}
		return 0
	}

	if len(args) == 0 {
		fmt.Fprintln(os.Stderr, "missing gh subcommand")
		return 1
	}

	switch args[0] {
	case "pr":
		if len(args) < 2 {
			fmt.Fprintln(os.Stderr, "missing gh pr subcommand")
			return 1
		}
		switch args[1] {
		case "list":
			var head, stateFilter string
			for i := 2; i < len(args); i++ {
				switch args[i] {
				case "--head":
					i++
					head = args[i]
				case "--state":
					i++
					stateFilter = args[i]
				case "--repo", "--json", "--jq":
					i++
				}
			}
			for _, pr := range state.PRs {
				if pr.Head == head && (stateFilter == "" || pr.State == stateFilter) {
					fmt.Println(pr.Number)
					return save()
				}
			}
			return save()

		case "create":
			var base, head, title, body string
			for i := 2; i < len(args); i++ {
				switch args[i] {
				case "--base":
					i++
					base = args[i]
				case "--head":
					i++
					head = args[i]
				case "--title":
					i++
					title = args[i]
				case "--body":
					i++
					body = args[i]
				case "--repo":
					i++
				}
			}
			state.PRs = append(state.PRs, fakePR{
				Number: len(state.PRs) + 1,
				Base:   base,
				Head:   head,
				Title:  title,
				Body:   body,
				State:  "open",
			})
			return save()

		case "edit":
			if len(args) < 3 {
				fmt.Fprintln(os.Stderr, "missing PR number")
				return 1
			}
			num, err := strconv.Atoi(args[2])
			if err != nil {
				fmt.Fprintf(os.Stderr, "invalid PR number %q: %v\n", args[2], err)
				return 1
			}
			var title, body string
			for i := 3; i < len(args); i++ {
				switch args[i] {
				case "--title":
					i++
					title = args[i]
				case "--body":
					i++
					body = args[i]
				case "--repo":
					i++
				}
			}
			for i := range state.PRs {
				if state.PRs[i].Number == num {
					state.PRs[i].Title = title
					state.PRs[i].Body = body
					return save()
				}
			}
			fmt.Fprintf(os.Stderr, "PR #%d not found\n", num)
			return 1
		}

	case "api":
		method := "GET"
		var target, jqExpr string
		fields := map[string]string{}
		for i := 1; i < len(args); i++ {
			switch args[i] {
			case "--method":
				i++
				method = args[i]
			case "--jq":
				i++
				jqExpr = args[i]
			case "-f", "-F":
				i++
				k, v, ok := strings.Cut(args[i], "=")
				if !ok {
					fmt.Fprintf(os.Stderr, "invalid field %q\n", args[i])
					return 1
				}
				fields[k] = v
			default:
				if !strings.HasPrefix(args[i], "-") && target == "" {
					target = args[i]
				}
			}
		}

		if method == "PATCH" {
			idStr := target[strings.LastIndex(target, "/")+1:]
			id, err := strconv.Atoi(idStr)
			if err != nil {
				fmt.Fprintf(os.Stderr, "invalid release id %q: %v\n", idStr, err)
				return 1
			}
			for i := range state.Releases {
				if state.Releases[i].ID == id {
					if sha, ok := fields["target_commitish"]; ok {
						state.Releases[i].TargetCommitish = sha
					}
					if draft, ok := fields["draft"]; ok {
						state.Releases[i].Draft = draft == "true"
					}
					return save()
				}
			}
			fmt.Fprintf(os.Stderr, "release %d not found\n", id)
			return 1
		}

		if strings.Contains(target, "/releases/tags/") {
			tag := target[strings.LastIndex(target, "/")+1:]
			for _, rel := range state.Releases {
				if !rel.Draft && rel.TagName == tag {
					_ = save()
					enc, _ := json.Marshal(rel)
					fmt.Println(string(enc))
					return 0
				}
			}
			_ = save()
			fmt.Fprintf(os.Stderr, "release for tag %q not found\n", tag)
			return 1
		}

		if strings.Contains(target, "/releases?") {
			reTag := regexp.MustCompile(`tag_name == "([^"]+)"`)
			match := reTag.FindStringSubmatch(jqExpr)
			if len(match) != 2 {
				fmt.Fprintf(os.Stderr, "unexpected jq filter %q\n", jqExpr)
				return 1
			}
			for _, rel := range state.Releases {
				if rel.Draft && rel.TagName == match[1] {
					fmt.Println(rel.ID)
					return save()
				}
			}
			return save()
		}

		if strings.Contains(target, "/releases/") {
			idStr := target[strings.LastIndex(target, "/")+1:]
			id, err := strconv.Atoi(idStr)
			if err != nil {
				fmt.Fprintf(os.Stderr, "invalid release id %q: %v\n", idStr, err)
				return 1
			}
			for _, rel := range state.Releases {
				if rel.ID == id || rel.URL == target {
					if strings.Contains(jqExpr, ".tag_name") {
						fmt.Println(rel.TagName)
					}
					return save()
				}
			}
			fmt.Fprintf(os.Stderr, "release %q not found\n", target)
			return 1
		}
	}

	fmt.Fprintf(os.Stderr, "unsupported fake gh command: %v\n", args)
	return 1
}

type parsedWorkflow struct {
	Raw  string
	Jobs map[string]parsedJob
}

type parsedJob struct {
	If    string
	Steps map[string]string
}

func loadReleaseWorkflow(t *testing.T) parsedWorkflow {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	root := wd
	for {
		candidate := filepath.Join(root, ".github", "workflows", "release.yml")
		if data, err := os.ReadFile(candidate); err == nil {
			return parseWorkflow(t, string(data))
		}
		parent := filepath.Dir(root)
		if parent == root {
			t.Fatalf("could not find .github/workflows/release.yml from %s", wd)
		}
		root = parent
	}
}

func parseWorkflow(t *testing.T, content string) parsedWorkflow {
	t.Helper()
	wf := parsedWorkflow{
		Raw:  content,
		Jobs: make(map[string]parsedJob),
	}
	lines := strings.Split(strings.ReplaceAll(content, "\r\n", "\n"), "\n")

	inJobs := false
	currentJob := ""
	currentStep := ""
	for i := 0; i < len(lines); i++ {
		line := lines[i]
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		indent := len(line) - len(strings.TrimLeft(line, " "))
		if indent == 0 {
			inJobs = trimmed == "jobs:"
			currentJob = ""
			currentStep = ""
			continue
		}
		if !inJobs {
			continue
		}
		if indent == 2 && strings.HasSuffix(trimmed, ":") {
			currentJob = strings.TrimSuffix(trimmed, ":")
			wf.Jobs[currentJob] = parsedJob{Steps: make(map[string]string)}
			currentStep = ""
			continue
		}
		if currentJob == "" {
			continue
		}
		job := wf.Jobs[currentJob]
		if indent == 4 && strings.HasPrefix(trimmed, "if:") {
			val := strings.TrimSpace(strings.TrimPrefix(trimmed, "if:"))
			if val == ">-" || val == ">" {
				var parts []string
				for i+1 < len(lines) {
					next := lines[i+1]
					nextTrim := strings.TrimSpace(next)
					nextIndent := len(next) - len(strings.TrimLeft(next, " "))
					if nextTrim == "" {
						i++
						continue
					}
					if nextIndent <= 4 {
						break
					}
					parts = append(parts, nextTrim)
					i++
				}
				val = strings.Join(parts, " ")
			}
			job.If = val
			wf.Jobs[currentJob] = job
			continue
		}
		if indent == 6 && strings.HasPrefix(trimmed, "- name:") {
			currentStep = strings.TrimSpace(strings.TrimPrefix(trimmed, "- name:"))
			continue
		}
		if indent == 8 && currentStep != "" && strings.HasPrefix(trimmed, "run:") {
			val := strings.TrimSpace(strings.TrimPrefix(trimmed, "run:"))
			if val == "|" || val == "|-" {
				var scriptLines []string
				blockIndent := -1
				for i+1 < len(lines) {
					next := lines[i+1]
					if strings.TrimSpace(next) == "" {
						scriptLines = append(scriptLines, "")
						i++
						continue
					}
					nextIndent := len(next) - len(strings.TrimLeft(next, " "))
					if nextIndent <= 8 {
						break
					}
					if blockIndent == -1 {
						blockIndent = nextIndent
					}
					if len(next) >= blockIndent {
						scriptLines = append(scriptLines, next[blockIndent:])
					} else {
						scriptLines = append(scriptLines, strings.TrimSpace(next))
					}
					i++
				}
				job.Steps[currentStep] = strings.Join(scriptLines, "\n")
				wf.Jobs[currentJob] = job
			}
		}
	}
	return wf
}

type workflowEventContext struct {
	EventName  string
	Repository string
	Merged     bool
	HeadRepo   string
	HeadRef    string
}

func evalWorkflowIf(t *testing.T, expr string, ctx workflowEventContext) bool {
	t.Helper()
	lookup := func(token string) string {
		token = strings.TrimSpace(token)
		if strings.HasPrefix(token, "'") && strings.HasSuffix(token, "'") {
			return strings.TrimSuffix(strings.TrimPrefix(token, "'"), "'")
		}
		switch token {
		case "github.event_name":
			return ctx.EventName
		case "github.repository":
			return ctx.Repository
		case "github.event.pull_request.merged":
			return strconv.FormatBool(ctx.Merged)
		case "github.event.pull_request.head.repo.full_name":
			return ctx.HeadRepo
		case "github.event.pull_request.head.ref":
			return ctx.HeadRef
		case "true", "false":
			return token
		default:
			t.Fatalf("unsupported expression token %q in %q", token, expr)
			return ""
		}
	}

	clauses := strings.Split(expr, "&&")
	for _, clause := range clauses {
		clause = strings.TrimSpace(clause)
		if strings.HasPrefix(clause, "startsWith(") && strings.HasSuffix(clause, ")") {
			inner := strings.TrimSuffix(strings.TrimPrefix(clause, "startsWith("), ")")
			left, right, ok := strings.Cut(inner, ",")
			if !ok {
				t.Fatalf("invalid startsWith clause %q", clause)
			}
			if !strings.HasPrefix(lookup(left), lookup(right)) {
				return false
			}
			continue
		}
		if left, right, ok := strings.Cut(clause, "=="); ok {
			if lookup(left) != lookup(right) {
				return false
			}
			continue
		}
		t.Fatalf("unsupported workflow condition clause %q", clause)
	}
	return true
}

func setupFakeGH(t *testing.T, state fakeGHState) (binDir, statePath string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}
	dir := t.TempDir()
	binDir = filepath.Join(dir, "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatalf("mkdir bin: %v", err)
	}
	ghPath := filepath.Join(binDir, "gh")
	wrapper := fmt.Sprintf("#!/bin/sh\nexec %q \"$@\"\n", exe)
	if err := os.WriteFile(ghPath, []byte(wrapper), 0o755); err != nil {
		t.Fatalf("write fake gh: %v", err)
	}

	statePath = filepath.Join(dir, "gh-state.json")
	raw, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		t.Fatalf("marshal state: %v", err)
	}
	if err := os.WriteFile(statePath, raw, 0o644); err != nil {
		t.Fatalf("write state: %v", err)
	}
	return binDir, statePath
}

func readFakeGHState(t *testing.T, statePath string) fakeGHState {
	t.Helper()
	raw, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatalf("read gh state: %v", err)
	}
	var state fakeGHState
	if err := json.Unmarshal(raw, &state); err != nil {
		t.Fatalf("unmarshal gh state: %v", err)
	}
	return state
}

func setupGitRepo(t *testing.T) (originDir, workDir, initialMainSHA string) {
	t.Helper()
	root := t.TempDir()
	originDir = filepath.Join(root, "origin.git")
	workDir = filepath.Join(root, "work")

	runGit := func(dir string, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}

	runGit(root, "init", "--bare", "--initial-branch=main", originDir)
	runGit(root, "clone", originDir, workDir)
	runGit(workDir, "config", "user.email", "test@example.com")
	runGit(workDir, "config", "user.name", "Test")
	runGit(workDir, "checkout", "-B", "main")

	if err := os.WriteFile(filepath.Join(workDir, "CHANGELOG.md"), []byte("# v2.51.0\n"), 0o644); err != nil {
		t.Fatalf("write changelog: %v", err)
	}
	if err := os.WriteFile(filepath.Join(workDir, "client_info.go"), []byte("package clickhouse\nconst ClientVersionMinor = 51\n"), 0o644); err != nil {
		t.Fatalf("write client_info.go: %v", err)
	}
	runGit(workDir, "add", ".")
	runGit(workDir, "commit", "-m", "initial")
	runGit(workDir, "push", "-u", "origin", "main")
	initialMainSHA = runGit(workDir, "rev-parse", "HEAD")
	return originDir, workDir, initialMainSHA
}

func runWorkflowScript(t *testing.T, workDir, binDir, statePath, script string, extraEnv map[string]string) (string, error) {
	t.Helper()
	cmd := exec.Command("bash", "-c", script)
	cmd.Dir = workDir
	env := append(os.Environ(),
		"PATH="+binDir+string(os.PathListSeparator)+os.Getenv("PATH"),
		"RELEASE_FAKE_GH=1",
		"RELEASE_FAKE_GH_STATE="+statePath,
		"GH_TOKEN=test-token",
		"REPO=ClickHouse/clickhouse-go",
	)
	for k, v := range extraEnv {
		env = append(env, k+"="+v)
	}
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func TestWorkflowDispatchCreatesAndRefreshesPR(t *testing.T) {
	wf := loadReleaseWorkflow(t)
	prepareJob, ok := wf.Jobs["prepare"]
	if !ok {
		t.Fatal("missing prepare job in release.yml")
	}
	script, ok := prepareJob.Steps["Create Pull Request"]
	if !ok {
		t.Fatal("missing Create Pull Request step in prepare job")
	}

	if !evalWorkflowIf(t, prepareJob.If, workflowEventContext{EventName: "workflow_dispatch"}) {
		t.Fatal("expected prepare job to run on workflow_dispatch")
	}
	if evalWorkflowIf(t, prepareJob.If, workflowEventContext{EventName: "pull_request_target"}) {
		t.Fatal("expected prepare job not to run on pull_request_target")
	}

	originDir, workDir, initialMainSHA := setupGitRepo(t)
	binDir, statePath := setupFakeGH(t, fakeGHState{
		Releases: []fakeRelease{
			{
				ID:      101,
				URL:     "https://api.github.com/repos/ClickHouse/clickhouse-go/releases/101",
				TagName: "v2.52.0",
				Draft:   true,
			},
		},
	})

	// Simulate release preparation modifying CHANGELOG.md and client_info.go.
	if err := os.WriteFile(filepath.Join(workDir, "CHANGELOG.md"), []byte("# v2.52.0\n* change 1\n# v2.51.0\n"), 0o644); err != nil {
		t.Fatalf("write changelog: %v", err)
	}
	if err := os.WriteFile(filepath.Join(workDir, "client_info.go"), []byte("package clickhouse\nconst ClientVersionMinor = 52\n"), 0o644); err != nil {
		t.Fatalf("write client_info.go: %v", err)
	}

	out, err := runWorkflowScript(t, workDir, binDir, statePath, script, map[string]string{
		"VERSION":         "v2.52.0",
		"RELEASE_API_URL": "https://api.github.com/repos/ClickHouse/clickhouse-go/releases/101",
	})
	if err != nil {
		t.Fatalf("first dispatch failed: %v\n%s", err, out)
	}

	state := readFakeGHState(t, statePath)
	if len(state.PRs) != 1 {
		t.Fatalf("expected 1 PR after first dispatch, got %d (%+v)", len(state.PRs), state.PRs)
	}
	pr := state.PRs[0]
	if pr.Base != "main" || pr.Head != "release/v2.52.0" || pr.Title != "Release v2.52.0" {
		t.Fatalf("unexpected PR metadata: %+v", pr)
	}

	gitOut := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Dir = originDir
		b, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\n%s", args, err, b)
		}
		return strings.TrimSpace(string(b))
	}
	if gotMain := gitOut("rev-parse", "refs/heads/main"); gotMain != initialMainSHA {
		t.Fatalf("main branch was modified: got %s, want %s", gotMain, initialMainSHA)
	}
	firstBranchSHA := gitOut("rev-parse", "refs/heads/release/v2.52.0")
	if firstBranchSHA == initialMainSHA {
		t.Fatal("release/v2.52.0 was not advanced beyond main")
	}

	// Second dispatch: check out main again, modify release notes, and test RELEASE_TAG empty fallback via RELEASE_API_URL.
	cmdReset := exec.Command("git", "checkout", "main")
	cmdReset.Dir = workDir
	if b, err := cmdReset.CombinedOutput(); err != nil {
		t.Fatalf("git checkout main: %v\n%s", err, b)
	}
	if err := os.WriteFile(filepath.Join(workDir, "CHANGELOG.md"), []byte("# v2.52.0\n* change 1\n* change 2\n# v2.51.0\n"), 0o644); err != nil {
		t.Fatalf("update changelog: %v", err)
	}
	if err := os.WriteFile(filepath.Join(workDir, "client_info.go"), []byte("package clickhouse\nconst ClientVersionMinor = 52\n"), 0o644); err != nil {
		t.Fatalf("update client_info.go: %v", err)
	}

	out, err = runWorkflowScript(t, workDir, binDir, statePath, script, map[string]string{
		"VERSION":         "",
		"RELEASE_API_URL": "https://api.github.com/repos/ClickHouse/clickhouse-go/releases/101",
	})
	if err != nil {
		t.Fatalf("second dispatch failed: %v\n%s", err, out)
	}

	state = readFakeGHState(t, statePath)
	if len(state.PRs) != 1 {
		t.Fatalf("expected second dispatch to refresh existing PR instead of creating a new one, got %d PRs", len(state.PRs))
	}
	secondBranchSHA := gitOut("rev-parse", "refs/heads/release/v2.52.0")
	if secondBranchSHA == firstBranchSHA {
		t.Fatal("expected release/v2.52.0 branch to be force-updated on second dispatch")
	}
	if gotMain := gitOut("rev-parse", "refs/heads/main"); gotMain != initialMainSHA {
		t.Fatalf("main branch was modified on second dispatch: got %s, want %s", gotMain, initialMainSHA)
	}
	if !strings.Contains(strings.Join(state.Calls, "\n"), "pr edit 1") {
		t.Fatalf("expected gh pr edit 1 on refresh, calls: %v", state.Calls)
	}

	// Empty version and empty RELEASE_API_URL must fail before creating a branch.
	if out, err := runWorkflowScript(t, workDir, binDir, statePath, script, map[string]string{
		"VERSION":         "",
		"RELEASE_API_URL": "",
	}); err == nil {
		t.Fatalf("expected failure for empty version, got success:\n%s", out)
	}
}

func TestWorkflowPublishOnMergeAndRejectedEvents(t *testing.T) {
	wf := loadReleaseWorkflow(t)
	if !strings.Contains(wf.Raw, "pull_request_target:") || !strings.Contains(wf.Raw, "types: [closed]") {
		t.Fatal("expected release.yml to trigger on pull_request_target closed")
	}

	publishJob, ok := wf.Jobs["publish"]
	if !ok {
		t.Fatal("missing publish job in release.yml")
	}
	script, ok := publishJob.Steps["Publish Draft Release"]
	if !ok {
		t.Fatal("missing Publish Draft Release step in publish job")
	}

	t.Run("same-repo merge publishes matching draft at merge SHA", func(t *testing.T) {
		ctx := workflowEventContext{
			EventName:  "pull_request_target",
			Repository: "ClickHouse/clickhouse-go",
			Merged:     true,
			HeadRepo:   "ClickHouse/clickhouse-go",
			HeadRef:    "release/v2.52.0",
		}
		if !evalWorkflowIf(t, publishJob.If, ctx) {
			t.Fatalf("expected publish condition to allow same-repo release merge")
		}

		binDir, statePath := setupFakeGH(t, fakeGHState{
			Releases: []fakeRelease{
				{ID: 101, TagName: "v2.52.0", Draft: true, TargetCommitish: "main"},
				{ID: 102, TagName: "v2.53.0", Draft: true, TargetCommitish: "main"},
			},
		})

		mergeSHA := "deadbeef1234567890"
		out, err := runWorkflowScript(t, t.TempDir(), binDir, statePath, script, map[string]string{
			"HEAD_REF":  ctx.HeadRef,
			"MERGE_SHA": mergeSHA,
		})
		if err != nil {
			t.Fatalf("publish failed: %v\n%s", err, out)
		}

		state := readFakeGHState(t, statePath)
		if state.Releases[0].Draft {
			t.Fatal("expected matching draft v2.52.0 to be published")
		}
		if state.Releases[0].TargetCommitish != mergeSHA {
			t.Fatalf("expected target_commitish %q, got %q", mergeSHA, state.Releases[0].TargetCommitish)
		}
		if !state.Releases[1].Draft {
			t.Fatal("expected non-matching draft v2.53.0 to remain draft")
		}
	})

	t.Run("already published release exits zero without patching", func(t *testing.T) {
		binDir, statePath := setupFakeGH(t, fakeGHState{
			Releases: []fakeRelease{
				{ID: 101, TagName: "v2.52.0", Draft: false, TargetCommitish: "deadbeef1234567890"},
			},
		})

		out, err := runWorkflowScript(t, t.TempDir(), binDir, statePath, script, map[string]string{
			"HEAD_REF":  "release/v2.52.0",
			"MERGE_SHA": "deadbeef1234567890",
		})
		if err != nil {
			t.Fatalf("expected idempotent exit 0, got %v\n%s", err, out)
		}
		state := readFakeGHState(t, statePath)
		for _, call := range state.Calls {
			if strings.Contains(call, "PATCH") {
				t.Fatalf("unexpected PATCH call when already published: %s", call)
			}
		}
	})

	t.Run("missing draft and no published release fails", func(t *testing.T) {
		binDir, statePath := setupFakeGH(t, fakeGHState{
			Releases: []fakeRelease{
				{ID: 102, TagName: "v2.53.0", Draft: true, TargetCommitish: "main"},
			},
		})

		out, err := runWorkflowScript(t, t.TempDir(), binDir, statePath, script, map[string]string{
			"HEAD_REF":  "release/v2.52.0",
			"MERGE_SHA": "deadbeef1234567890",
		})
		if err == nil {
			t.Fatalf("expected error when neither draft nor published release exists, got success:\n%s", out)
		}
	})

	rejectedCases := []struct {
		name string
		ctx  workflowEventContext
	}{
		{
			name: "closed without merge",
			ctx: workflowEventContext{
				EventName:  "pull_request_target",
				Repository: "ClickHouse/clickhouse-go",
				Merged:     false,
				HeadRepo:   "ClickHouse/clickhouse-go",
				HeadRef:    "release/v2.52.0",
			},
		},
		{
			name: "fork PR merged",
			ctx: workflowEventContext{
				EventName:  "pull_request_target",
				Repository: "ClickHouse/clickhouse-go",
				Merged:     true,
				HeadRepo:   "someone-else/clickhouse-go",
				HeadRef:    "release/v2.52.0",
			},
		},
		{
			name: "non-release branch merged",
			ctx: workflowEventContext{
				EventName:  "pull_request_target",
				Repository: "ClickHouse/clickhouse-go",
				Merged:     true,
				HeadRepo:   "ClickHouse/clickhouse-go",
				HeadRef:    "feature/not-a-release",
			},
		},
		{
			name: "workflow_dispatch event",
			ctx: workflowEventContext{
				EventName:  "workflow_dispatch",
				Repository: "ClickHouse/clickhouse-go",
			},
		},
	}

	for _, tc := range rejectedCases {
		t.Run("rejected_"+tc.name, func(t *testing.T) {
			if evalWorkflowIf(t, publishJob.If, tc.ctx) {
				t.Fatalf("expected publish job condition to reject %s", tc.name)
			}
		})
	}

	t.Run("rejected_non_semver_release_branch", func(t *testing.T) {
		binDir, statePath := setupFakeGH(t, fakeGHState{
			Releases: []fakeRelease{
				{ID: 101, TagName: "v2.52.0", Draft: true, TargetCommitish: "main"},
			},
		})
		out, err := runWorkflowScript(t, t.TempDir(), binDir, statePath, script, map[string]string{
			"HEAD_REF":  "release/not-a-version",
			"MERGE_SHA": "deadbeef1234567890",
		})
		if err != nil {
			t.Fatalf("expected clean skip for non-semver release/* branch, got %v\n%s", err, out)
		}
		state := readFakeGHState(t, statePath)
		if !state.Releases[0].Draft {
			t.Fatal("expected draft release to remain unpublished")
		}
		if len(state.Calls) != 0 {
			t.Fatalf("expected no gh calls for non-semver branch, got %v", state.Calls)
		}
	})
}

func TestGitHubOutputIfAvailable(t *testing.T) {
	outputPath := filepath.Join(t.TempDir(), "github_output")
	t.Setenv("GITHUB_OUTPUT", outputPath)

	url := "https://api.github.com/repos/ClickHouse/clickhouse-go/releases/12345"
	tag := "v2.52.0"
	if err := gitHubOutputIfAvailable(url, tag); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	got, err := os.ReadFile(outputPath)
	if err != nil {
		t.Fatalf("read output file: %v", err)
	}

	want := "RELEASE_URL=" + url + "\nRELEASE_TAG=" + tag + "\n"
	if string(got) != want {
		t.Fatalf("got %q, want %q", string(got), want)
	}
}

func TestParseSemVer(t *testing.T) {
	major, minor, patch, err := parseSemVer("v2.52.0")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if major != 2 || minor != 52 || patch != 0 {
		t.Fatalf("got %d.%d.%d, want 2.52.0", major, minor, patch)
	}
}
