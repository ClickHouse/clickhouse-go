#!/usr/bin/env bash
# Runs the tests of all packages of the module, as `go test ./...` does, but splits the top-level
# tests of some packages into groups. Each group runs in its own `go test` process, and all
# processes run at the same time.
#
# Usage: go-test-shards.sh '<package>=<groups> ...' [build flags] [-- test flags]
# Example: go-test-shards.sh './tests=3 ./tests/issues=2' -race -- -count=1 -v
# The build flags go to `go list` and `go test`, so that the script finds the same packages and
# files as the build. The test flags go only to `go test`. The script sets -run and -skip of the
# groups, so do not give these flags.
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
# script exits with status 1 when a process fails. When the script stops early (an error, or the
# job is cancelled), it stops all groups and prints the output that they have written.
#
# shards_test.go tests this script.
set -euo pipefail

usage() {
  echo "usage: $0 '<package>=<groups> ...' [build flags] [-- test flags]" >&2
  exit 2
}

[ $# -ge 1 ] || usage
spec=$1
shift
build=()
while [ $# -gt 0 ] && [ "$1" != "--" ]; do
  build+=("$1")
  shift
done
[ $# -eq 0 ] || shift
# "$@" holds the test flags from here.

out=$(mktemp -d)
labels=()
pids=()
others_pid=""
printed=0

# Prints the header and the output of group $1.
print_group() {
  echo "go-test-shards: $2 ${labels[$1]}"
  cat "${out}/$1.log"
}

# Stops the processes that still run, with their test binaries (each process has a process group
# of its own), and prints the output that the groups have written.
cleanup() {
  local i code
  if [ -n "${others_pid}" ]; then
    kill -TERM -- "-${others_pid}" 2>/dev/null || true
  fi
  for ((i = printed; i < ${#pids[@]}; i++)); do
    kill -TERM -- "-${pids[${i}]}" 2>/dev/null || true
  done
  for ((i = printed; i < ${#pids[@]}; i++)); do
    code=0
    wait "${pids[${i}]}" 2>/dev/null || code=$?
    print_group "${i}" "stopped (exit status ${code}):"
  done
  wait 2>/dev/null || true
  rm -rf "${out}"
}
trap cleanup EXIT

echo "go-test-shards: $(getconf _NPROCESSORS_ONLN) CPUs"

# Prints the test functions of a package, one name in each line, in source order.
test_names() {
  local dir file
  dir=$(go list ${build[@]+"${build[@]}"} -f '{{.Dir}}' "$1")
  for file in $(go list ${build[@]+"${build[@]}"} -f '{{range .TestGoFiles}}{{.}} {{end}}{{range .XTestGoFiles}}{{.}} {{end}}' "$1"); do
    LC_ALL=C sed -nE 's/^func (Test[A-Za-z0-9_]*)\([A-Za-z0-9_]* *\*testing\.T\) \{$/\1/p' "${dir}/${file}"
  done | awk '!seen[$0]++' # The internal and the external test package can use the same name.
}

# Prints the names on stdin that go to group g (1 to n) or, with "not", to the other groups.
group_names() {
  awk -v n="$1" -v g="$2" -v not="${3:-}" '((NR - 1) % n == g - 1) != (not == "not")'
}

# Read the list first, so that an error stops the script before a process starts.
: >"${out}/split"
group_pkg=()
group_filter=()
for item in ${spec}; do
  pkg=${item%=*}
  n=${item#*=}
  if [ "${pkg}" = "${item}" ] || ! [[ "${n}" =~ ^[1-9][0-9]*$ ]]; then
    echo "go-test-shards: '${item}' is not <package>=<groups>" >&2
    exit 2
  fi
  path=$(go list ${build[@]+"${build[@]}"} "${pkg}")
  if grep -qxF "${path}" "${out}/split"; then
    echo "go-test-shards: ${path} is in the list more than once" >&2
    exit 2
  fi
  echo "${path}" >>"${out}/split"
  names=$(test_names "${pkg}")
  for ((g = 1; g <= n; g++)); do
    count=$(group_names "${n}" "${g}" <<<"${names}" | grep -c . || true)
    if ((g < n)); then
      [ "${count}" -gt 0 ] || continue
      group_filter+=("-run=^($(group_names "${n}" "${g}" <<<"${names}" | paste -sd '|' -))\$")
      labels+=("${pkg} group ${g}/${n} (tests: ${count})")
    else
      # All tests that the groups before this one do not run.
      skip=$(group_names "${n}" "${g}" not <<<"${names}" | paste -sd '|' -)
      if [ -n "${skip}" ]; then
        group_filter+=("-skip=^(${skip})\$")
      else
        group_filter+=("-skip=")
      fi
      labels+=("${pkg} group ${g}/${n} (tests: ${count}, and each test that the source search did not find)")
    fi
    group_pkg+=("${pkg}")
  done
done
# With -e, a package with an error is in the list, and its go test reports the error, as with
# `go test ./...`.
go list -e ${build[@]+"${build[@]}"} ./... >"${out}/all"
others=$(grep -vxF -f "${out}/split" "${out}/all" || true)

for ((i = 0; i < ${#group_pkg[@]}; i++)); do
  set -m # A process group of its own, so that cleanup can stop the test binary too.
  go test ${build[@]+"${build[@]}"} "$@" "${group_filter[${i}]}" "${group_pkg[${i}]}" >"${out}/${i}.log" 2>&1 &
  pids+=($!)
  set +m
done

status=0
results=()
if [ -n "${others}" ]; then
  set -m
  # shellcheck disable=SC2086 # One import path in each word.
  go test ${build[@]+"${build[@]}"} "$@" ${others} &
  others_pid=$!
  set +m
  if wait "${others_pid}"; then
    results+=("ok    other packages")
  else
    results+=("FAIL  other packages: exit status $?")
    status=1
  fi
  others_pid=""
fi

for ((i = 0; i < ${#pids[@]}; i++)); do
  if wait "${pids[${i}]}"; then
    result="ok   "
  else
    result="FAIL  exit status $?,"
    status=1
  fi
  print_group "${i}" "${result}"
  printed=$((i + 1))
  results+=("${result} ${labels[${i}]}")
done

echo "go-test-shards: results"
if [ ${#results[@]} -gt 0 ]; then
  printf '  %s\n' "${results[@]}"
fi
exit "${status}"
