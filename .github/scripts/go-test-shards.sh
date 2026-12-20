#!/usr/bin/env bash
# Runs the tests of all packages of the module, as `go test ./...` does, but splits the top-level
# tests of some packages into groups. Each group runs in its own `go test` process, and all
# processes run at the same time.
#
# Usage: go-test-shards.sh '<package>=<groups> ...' [go test flags]
# Example: go-test-shards.sh './tests=3 ./tests/issues=2' -race -count=1 -v
# The script sets -run and -skip of the groups, so do not give these flags.
#
# Each process of an integration test package creates its own run database (tests/utils.go), so
# two groups of one package do not share tables. Tests that use the same fixed name outside the
# run database can meet when their groups run at the same time.
#
# The groups come from the test functions in the source of the package: the names in source
# order, given to the groups in turn. A new test needs no list. `go test -list` is not used,
# because it runs the TestMain of the package, which connects to the server and creates a run
# database. The last group of a package runs all tests that the other groups do not run
# (`-skip`), so a test that the source search does not find still runs once.
#
# The output of the other packages goes to stdout, as with `go test ./...`. The output of each
# group goes to a file, which is printed when the group and all groups before it have ended. The
# script exits with status 1 when a process fails.
set -euo pipefail

if [ $# -lt 1 ]; then
  echo "usage: $0 '<package>=<groups> ...' [go test flags]" >&2
  exit 2
fi
spec=$1
shift

export LC_ALL=C
out=$(mktemp -d)
# On an early exit, stop the groups that run in the background.
trap 'kill $(jobs -p) 2>/dev/null || true; rm -rf "${out}"' EXIT

echo "go-test-shards: $(getconf _NPROCESSORS_ONLN) CPUs"

# Prints the test functions of a package, one name in each line, in source order.
test_names() {
  local dir file
  dir=$(go list -f '{{.Dir}}' "$1")
  for file in $(go list -f '{{range .TestGoFiles}}{{.}} {{end}}{{range .XTestGoFiles}}{{.}} {{end}}' "$1"); do
    sed -nE 's/^func (Test[A-Za-z0-9_]*)\([A-Za-z0-9_]* *\*testing\.T\) \{$/\1/p' "${dir}/${file}"
  done
}

# Prints the names on stdin that go to group g (1 to n) or, with "not", to the other groups.
group_names() {
  awk -v n="$1" -v g="$2" -v not="${3:-}" '((NR - 1) % n == g - 1) != (not == "not")'
}

: >"${out}/split"
labels=()
pids=()
for item in ${spec}; do
  pkg=${item%=*}
  n=${item#*=}
  if [ "${pkg}" = "${item}" ] || ! [[ "${n}" =~ ^[1-9][0-9]*$ ]]; then
    echo "go-test-shards: '${item}' is not <package>=<groups>" >&2
    exit 2
  fi
  go list "${pkg}" >>"${out}/split"
  names=$(test_names "${pkg}")
  for ((g = 1; g <= n; g++)); do
    count=$(group_names "${n}" "${g}" <<<"${names}" | grep -c . || true)
    if ((g < n)); then
      [ "${count}" -gt 0 ] || continue
      filter=(-run "^($(group_names "${n}" "${g}" <<<"${names}" | paste -sd '|' -))\$")
      label="${pkg} group ${g}/${n} (tests: ${count})"
    else
      # All tests that the groups before this one do not run.
      skip=$(group_names "${n}" "${g}" not <<<"${names}" | paste -sd '|' -)
      filter=()
      [ -z "${skip}" ] || filter=(-skip "^(${skip})\$")
      label="${pkg} group ${g}/${n} (tests: ${count}, and each test that the source search did not find)"
    fi
    go test "$@" ${filter[@]+"${filter[@]}"} "${pkg}" >"${out}/${#pids[@]}.log" 2>&1 &
    pids+=($!)
    labels+=("${label}")
  done
done

status=0
results=()
others=$(go list ./... | grep -vxF -f "${out}/split" || true)
if [ -n "${others}" ]; then
  # shellcheck disable=SC2086 # One import path in each word.
  if go test "$@" ${others}; then
    results+=("ok    other packages")
  else
    results+=("FAIL  other packages: exit status $?")
    status=1
  fi
fi

for ((i = 0; i < ${#pids[@]}; i++)); do
  if wait "${pids[${i}]}"; then
    result="ok    ${labels[${i}]}"
  else
    result="FAIL  ${labels[${i}]}: exit status $?"
    status=1
  fi
  echo "go-test-shards: ${result}"
  cat "${out}/${i}.log"
  results+=("${result}")
done

echo "go-test-shards: results"
if [ ${#results[@]} -gt 0 ]; then
  printf '  %s\n' "${results[@]}"
fi
exit "${status}"
