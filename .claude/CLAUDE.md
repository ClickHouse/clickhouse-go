# Communication style

* Follow ASD-STE100

# clickhouse-go — Agent Instructions

`github.com/ClickHouse/clickhouse-go/v2` is the official Go client for ClickHouse. It exposes two surfaces:
- **Native API** (`clickhouse.Open`) — full-featured, direct `driver.Conn` interface.
- **Standard library** (`database/sql`) — compatibility shim via `clickhouse_std.go`.

For build, test, and local setup instructions see `CONTRIBUTING.md` and `README.md`.

---

## Interfaces at a Glance

All user-facing types are in `lib/driver/driver.go`.

| Interface    | Obtained from               | Key responsibility |
|--------------|-----------------------------|--------------------|
| `Conn`       | `clickhouse.Open()`         | Query, batch, exec, ping |
| `Rows`       | `Conn.Query()`              | Iterate result set |
| `Row`        | `Conn.QueryRow()`           | Single-row result  |
| `Batch`      | `Conn.PrepareBatch()`       | Bulk insert lifecycle |

`Conn` is the only entry point. Do not add package-level globals or alternative constructors without a clear reason.

---

## Go Idioms Enforced Here

Follow [Go Code Review Comments](https://go.dev/wiki/CodeReviewComments) in full. The rules below are the ones that matter most in this codebase.

**Errors**
- Never discard errors with `_`. Return, handle, or wrap — never swallow.
- Error strings: lowercase, no trailing punctuation — `"clickhouse: connection closed"`.
- Wrap with `fmt.Errorf("context: %w", err)` to preserve the chain; sentinel errors live in `clickhouse.go`.
- Do not `panic` in library code. Panics belong only in `init()` for invariants that can never recover.
- Error message returned to the end-user should be actionable as possible.

**Context**
- Every network call takes `context.Context` as its first parameter — no exceptions.
- Never store a `Context` in a struct field.
- Deadlines and timeouts are the caller's responsibility, not the library's.

**Interfaces**
- Define interfaces at the point of *consumption*, not *implementation* (`lib/driver` is consumed by both the root package and by users).
- Do not introduce an interface solely to enable test mocking. Write integration tests against a real ClickHouse instance.
- Prefer small, focused interfaces. If a new interface needs more than ~5 methods, reconsider the design.

**Naming**
- Receiver names: short abbreviation of the type (`c` for `conn`, `b` for `batch`). Never `self` or `this`.
- Acronyms keep their case: `URL`, `HTTP`, `DSN`, `ID` — not `Url`, `Http`, `Dsn`, `Id`.
- Unexported constants: `mixedCaps`, never `ALL_CAPS`.
- Avoid meaningless package names: `util`, `common`, `helpers`, `misc`.

**Structs & ownership**
- `batch` holds a mutex — never copy it by value; always use a pointer.
- Column implementations in `lib/column/` use pointer receivers throughout; stay consistent.

**Goroutines**
- Always document when a goroutine exits and how it is stopped.
- Prefer synchronous APIs. If an API needs an async variant, make it opt-in through context, not the default path.

**Imports**
- Three groups separated by blank lines: stdlib → external → internal (`github.com/ClickHouse/clickhouse-go`).
- Do not rename imports except to resolve collisions.

---

## Design Principle

**Make the API easy to use correctly and hard to use incorrectly.**

Every API decision in this driver reflects this principle:

- `Batch.Send()` marks the batch as sent; all subsequent calls return `ErrBatchAlreadySent`. You cannot accidentally double-send.
- `Rows` must be explicitly closed. Leaving it open holds a connection. `Stats()` exposes pool pressure so leaks are visible.
- Parameter binding (`args ...any`) prevents SQL injection. Never interpolate user input into query strings.
- `context.Context` is required on every call — callers cannot accidentally fire a query without a cancellation path.
- `OpError` carries the operation name and column name — callers get structured error information without string parsing.
- Deprecated APIs (`AsyncInsert`) remain available alongside their replacements — callers are never broken silently.

When proposing a new API surface, ask: *can a caller use this incorrectly without the compiler or runtime catching it?* If yes, redesign.

---

## Issue triage

To set, check, or explain the Priority of an issue, follow [`.claude/skills/issue-priority/SKILL.md`](/.claude/skills/issue-priority/SKILL.md). It is the single source of truth for the priority rules.

To classify an issue (its impacts, its area, and its native classes), follow [`.claude/skills/issue-classification/SKILL.md`](/.claude/skills/issue-classification/SKILL.md).

A vulnerability that is not public yet goes into a private security report (**Security** → **Report a vulnerability**), never into an issue or a pull request. The classification skill defines such a vulnerability, and the priority skill says how to handle the public issue.

---

## Workflow

- Do not commit directly to `main`. All changes go through a pull request.
- Do not rebase or amend commits on a shared branch — add new commits instead.
- Do not force-push to `main`.
- Regression tests for bug fixes go in `tests/issues/` named after the issue number: `issue_1234_test.go`.
- Version-gate integration tests that require a server feature with `CheckMinServerServerVersion(t, conn, major, minor, patch)` (`CheckMinServerVersion(t, conn, major, minor, patch)` in `tests/std`) so they **skip** — rather than fail with a parse/unsupported error — on older servers (e.g. server-side query parameters need 22.8+). Apply the same guard to the `database/sql` variant of a test, not only the native one.
- Register `t.Cleanup(func() { conn.Close() })` for every connection a test opens — both a native `driver.Conn` and a `database/sql` `*sql.DB` — so subtests don't leak connections across the native/HTTP runs.
- Integration tests also run on ClickHouse Cloud, where the service has more than one replica and each new connection can go to a different replica. Do not use the `Memory` engine for a table that a test writes and then reads: its data stays on the replica that got the `INSERT`, so another replica reads an empty table and the test is flaky. Use `MergeTree ORDER BY tuple()` (or a real sorting key). A `TEMPORARY TABLE` in a session is the only exception. For the same reason, read `system.*` log tables with `clusterAllReplicas('default', ...)` and flush them with `SYSTEM FLUSH LOGS ON CLUSTER 'default'` when `clickhouse_tests.CloudClickHouse` is true.
- ClickHouse Cloud has constraints on some settings. If a test changes one of these settings, the server returns `SETTING_CONSTRAINT_VIOLATION` (code 452) and the test fails. Example: `allow_suspicious_low_cardinality_types`, which `LowCardinality` of numeric, `Date` or `DateTime` types needs. First, try to write the test without the setting (for example, `LowCardinality(String)` does not need it). If the test cannot work without the setting, skip it with `t.Skip` when `clickhouse_tests.CloudClickHouse` is true. Apply the same skip to the `database/sql` variant of the test.
- New ClickHouse type support requires: a column implementation in `lib/column/`, a round-trip test in `tests/`, and an example in `examples/clickhouse_api/`.
- Before you change the upstream SQL test allowlist, or examine a failure of the `Upstream SQL tests` workflow, read `tests/clickhouse-test-runner/AGENTS.md`.
- When referencing ClickHouse SQL types, functions, or log messages in text, wrap them in backticks: `` `DateTime64` ``, `` `MergeTree` ``.
