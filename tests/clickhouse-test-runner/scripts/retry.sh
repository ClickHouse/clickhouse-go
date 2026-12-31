# Sourced by run-upstream-tests.sh. retry_test.go tests it with fake runners.
#
# run_with_retries <retries> <runner arguments>... runs the tests in the
# array `tests` with the command in the array `runner`, then runs the failed
# tests again, at most <retries> times. It needs build_selectors from
# selectors.sh. It returns the exit code of the last attempt.
#
# A known client bug, [native-pool-race-new-connection] in allowlist.txt,
# makes about 40 random tests with SET fail per native run. A test that
# passes on a retry is reported as a warning; a test that fails on every
# attempt fails the run.
#
# A retry can only replace an attempt that completed: every test of the
# attempt has a result line, and the runner exited with 0 (all passed) or
# 1 (tests failed). Otherwise (the runner was killed, or it stopped early)
# the tests without a result never ran, so the run fails at once.
#
# Before each retry, the databases that the failed tests left on the server
# are dropped: tests/clickhouse-test drops only the main database of a failed
# test, and a retry uses new names. See the README.

# drop_command <database>... is called before each retry with the main
# databases of the tests that failed in the attempt. retry_test.go replaces
# it with a fake.
drop_command=(drop_leftover_databases)

# drop_leftover_databases <database>... drops each database and each database
# whose name starts with <database>_, over the HTTP interface of the server
# (server_url, from run-upstream-tests.sh). It never drops another database:
# a server can be shared. It returns 1 when a request fails.
#
# The server lists the names URL-encoded, and each drop passes a name as the
# parameter of {n:Identifier}, so a name with any character is safe.
drop_leftover_databases() {
  local db name names dropped=() status=0
  for db in "$@"; do
    if ! names="$(curl -fsS --max-time 60 --data-binary \
      "SELECT encodeURLComponent(name) FROM system.databases WHERE name = '${db}' OR startsWith(name, '${db}_') ORDER BY name FORMAT TSVRaw" \
      "${server_url}")"; then
      echo "Warning: could not list the databases of '${db}'." >&2
      status=1
      continue
    fi
    while IFS= read -r name; do
      [[ -z "${name}" ]] && continue
      if curl -fsS --max-time 60 --data-binary 'DROP DATABASE IF EXISTS {n:Identifier} SYNC' "${server_url}?param_n=${name}" > /dev/null; then
        dropped+=("${name}")
      else
        echo "Warning: could not drop the database '${name}'." >&2
        status=1
      fi
    done <<< "${names}"
  done
  if [[ ${#dropped[@]} -gt 0 ]]; then
    echo "Dropped the databases that the failed tests left: ${dropped[*]}" >&2
  fi
  return "${status}"
}

# drop_allowed <runner arguments>... returns 1 when an argument makes the
# runner use or keep the databases: --database <name> (a database of the
# user, which can have the name test_...), --no-drop, --no-drop-if-fail. The
# argument parser of the runner also accepts a prefix of a long option (for
# example --datab), so this function does too.
drop_allowed() {
  local arg opt
  for arg in "$@"; do
    opt="${arg%%=*}"
    [[ "${opt}" == --* ]] || continue
    if [[ "--database" == "${opt}"* || "--no-drop-if-fail" == "${opt}"* ]]; then
      return 1
    fi
  done
  return 0
}

# run_attempt <log> <runner arguments>... runs the runner on the current
# selectors and sets attempt_status, attempt_failed, attempt_passed,
# attempt_databases (the main database of each failed test, from the
# `Database: <name>` line that the runner prints after a failure) and
# attempt_missing (the expected tests without a result line).
run_attempt() {
  local log="$1" t
  shift
  set +e
  "${runner[@]}" --max-failures-chain 1000000 "$@" -- "${selectors[@]}" 2>&1 | tee "${log}"
  attempt_status=${PIPESTATUS[0]}
  set -e
  attempt_failed=()
  while IFS= read -r t; do
    attempt_failed+=("${t}")
  done < <(sed -nE 's/^\[[ 0-9]+\/[ 0-9]+\] ([^ :]+): +\[ FAIL \].*/\1/p' "${log}" | sort -u)
  attempt_passed="$(sed -nE 's/^\[[ 0-9]+\/[ 0-9]+\] ([^ :]+): +\[ OK \].*/\1/p' "${log}" | sort -u | tr '\n' ' ')"
  # Only the names that tests/clickhouse-test makes (test_<random>): never
  # default or system.
  attempt_databases=()
  while IFS= read -r t; do
    attempt_databases+=("${t}")
  done < <(sed -nE 's/^Database: (test_[a-z0-9]+)$/\1/p' "${log}" | sort -u)
  local seen
  seen="$(sed -nE 's/^\[[ 0-9]+\/[ 0-9]+\] ([^ :]+): +\[ [A-Z ]+ \].*/\1/p' "${log}" | sort -u)"
  attempt_missing=()
  for t in "${attempt_tests[@]}"; do
    if ! grep -qxF -- "${t}" <<< "${seen}"; then
      attempt_missing+=("${t}")
    fi
  done
}

# attempt_complete reports an incomplete attempt and returns 1 for it.
attempt_complete() {
  if [[ ${attempt_status} -ne 0 && ${attempt_status} -ne 1 ]]; then
    echo "Error: the runner exited with code ${attempt_status}, so the run did not complete. No retry." >&2
    return 1
  fi
  if [[ ${#attempt_missing[@]} -gt 0 ]]; then
    echo "Error: ${#attempt_missing[@]} test(s) have no result, so the run did not complete. No retry. Without a result: ${attempt_missing[*]}" >&2
    return 1
  fi
  return 0
}

run_with_retries() {
  local retries="$1" log attempt=0 passed_on_retry="" status to_drop=()
  shift
  log="$(mktemp)"
  attempt_tests=("${tests[@]}")
  build_selectors "${attempt_tests[@]}"
  run_attempt "${log}" "$@"
  while (( attempt_status != 0 )); do
    if ! attempt_complete; then
      status=${attempt_status}
      rm -f "${log}"
      return $(( status == 0 ? 1 : status ))
    fi
    if [[ ${#attempt_failed[@]} -eq 0 ]]; then
      echo "Error: the run failed (exit code ${attempt_status}), but no test failed. See the output above." >&2
      rm -f "${log}"
      return "${attempt_status}"
    fi
    if (( attempt >= retries )); then
      break
    fi
    attempt=$(( attempt + 1 ))
    echo "Retry ${attempt}/${retries}: ${#attempt_failed[@]} failed test(s): ${attempt_failed[*]}" >&2
    # The output of the failed attempt is printed already. A failed drop is
    # a warning only: the retry runs, and the next drop tries these
    # databases again.
    if [[ ${#attempt_databases[@]} -gt 0 ]]; then
      to_drop+=("${attempt_databases[@]}")
    fi
    if [[ ${#to_drop[@]} -gt 0 ]] && drop_allowed "$@"; then
      if "${drop_command[@]}" "${to_drop[@]}"; then
        to_drop=()
      else
        echo "Warning: could not drop all the databases of the failed tests. The retry runs anyway." >&2
      fi
    fi
    attempt_tests=("${attempt_failed[@]}")
    build_selectors "${attempt_tests[@]}"
    run_attempt "${log}" "$@"
    passed_on_retry="${passed_on_retry}${attempt_passed}"
  done
  # The last attempt must have completed too.
  if (( attempt_status == 0 )) && ! attempt_complete; then
    rm -f "${log}"
    return 1
  fi
  rm -f "${log}"

  if [[ -n "${passed_on_retry}" ]]; then
    local msg="These tests failed and then passed on a retry (the known pool race, [native-pool-race-new-connection] in allowlist.txt): ${passed_on_retry}"
    if [[ -n "${GITHUB_ACTIONS:-}" ]]; then echo "::warning::${msg}"; else echo "Warning: ${msg}" >&2; fi
  fi
  return "${attempt_status}"
}
