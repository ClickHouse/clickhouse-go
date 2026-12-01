package main

import (
	"os"
	"path/filepath"
	"testing"
)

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
