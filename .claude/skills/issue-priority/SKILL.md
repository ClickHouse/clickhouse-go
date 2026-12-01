---
name: issue-priority
description: >
  Decide the priority of a `ClickHouse/clickhouse-go` issue: `Urgent`, `High`,
  `Medium`, or `Low`, for the org issue field **Priority**. Use this skill
  when the task is to "prioritize", "set the priority of", "rate", or "triage"
  an issue, or to explain why an issue has a given priority. It defines the
  reach tiers of the public API, the severity rows, the base-level matrix, the
  modifiers, and the confidence.
---

# Issue priority

This skill is the single source of truth for the **Priority** of
`ClickHouse/clickhouse-go` issues. People and automated triage use the same
rules. Apply them in the same way to every reporter: a report of a workload, a
trace, or a reproduction with the public API is evidence, whoever sends it.

The value goes into the org issue field **Priority** (`Urgent`, `High`,
`Medium`, `Low`). The field is visible to org members only. An automated tool
sets the value once, never changes a value that is already set, and keeps the
level and its reason out of public comments.

## When to set no priority

Set no priority when one of these is true:

- A maintainer can close the issue with no further action: it is already fixed
  on `main`, a duplicate, works as intended, already supported, answered, or
  obsolete.
- Only a deprecated public API reaches the defect (a `Deprecated:` paragraph in
  the Go doc comment, or docs that call the API deprecated; for example
  `Conn.AsyncInsert`, `WithAsync`, `WithStdAsync`, and the `Debug` and `Debugf`
  options). Fixes to deprecated code are not released.
- The issue is a question, or it is about CI, the release process, or a
  discussion.

## Vulnerabilities that are not public yet

A security issue must not stay public with a description of how to reproduce
it. This section applies when a reproduction or code inspection confirms a
vulnerability that is not public yet, as the classification skill of this
repository defines it
([`../issue-classification/SKILL.md`](../issue-classification/SKILL.md), "A
vulnerability that is not public yet").

- Report it in a private GitHub vulnerability report for this repository
  (**Security** → **Report a vulnerability**), never in a public issue,
  comment, or pull request. If a public issue reports it, copy the title, the
  text, and the comments of the issue into the report first.
- Set no Priority on the public issue, and do not comment on it, close it, or
  lock it. A maintainer decides whether to close or lock it, or to ask a
  repository administrator to delete it: closing does not hide the text of the
  issue.
- Rate the vulnerability with the rules below, and put the level and its reason
  into the private report as the proposed severity.

A vulnerability that is already public (a published CVE or GHSA, for example in
a dependency), and an authentication method that does not work or is missing,
get a Priority on the issue as usual.

## 1. Reach

**Reach** tells how many applications can hit the defect. It comes from the
public API that leads to the code with the defect: an API that almost every
application calls has a high reach, an API that few applications use has a low
reach. There are four tiers, highest first:

- **Core:** almost every application calls this API.
- **Common:** many applications use it, but not all.
- **Narrow:** few applications use it (rare types, experimental APIs, special
  setups).
- **Satellite:** applications do not import it (examples, tests, docs, tools).

To find the tier, find the most-used public API that reaches the defect, and
look it up in the table below. Use the API, not the file that contains the
defect: a defect in a helper that only `QueryFormat` calls is Narrow, and a
defect in the same helper that `Rows.Scan` also calls is Core.

**Then look at the trigger**: the input, the type, the option, or the setup
that the defect needs. A common method or type alone says little. Rate the
trigger of the defect, not the trigger of the reproduction in the issue: a
short reproduction often uses a rare value for a defect that common values also
show.

- When the defect needs a trigger that few applications have, use **Narrow**,
  also when the API is Core or Common. Examples: an input that few applications
  send (control characters in an `Enum` name), an option that is not the
  default and that no common setup sets, a rare server setting.
- A trigger that is not the default can still be common, for example a setting
  that a proxy, a common tool, or a framework sets, or SQL that a common tool
  generates. Then keep the tier of the API.
- Count a trigger once: when the tier table already gives a tier to the option
  (for example the HTTP protocol, which is Common), the option does not lower
  the tier again.
- When you cannot tell how common the trigger is, keep the tier of the API.
- The trigger never gives Satellite, and never raises the tier.

The native interface (`clickhouse.Open`) and the `database/sql` driver use the same connection and
column code, so a `lib/column/` defect that `Rows.Scan` reaches through either
interface has the tier of that column type. Both interfaces use the native
protocol by default: a defect that only the HTTP protocol shows is Common. The
column codecs and the compression come from ch-go
(`github.com/ClickHouse/ch-go/proto`, `github.com/ClickHouse/ch-go/compress`):
a ch-go defect has the tier of the clickhouse-go path that reaches it.

| Tier      | Public paths |
| --------- | ------------ |
| Core      | the native interface (`clickhouse.Open`, `driver.Conn`: `Query`, `QueryRow`, `Select`, `Exec`, `PrepareBatch` with `Batch.Append` and `Batch.Send`, `Ping`) and the `database/sql` driver (`sql.Open("clickhouse", dsn)`, `clickhouse.OpenDB`, batches with `Begin`, `Prepare`, `Exec`, `Commit`) over the native protocol; the connection layer (dial, connection pool, `DialTimeout`, `ReadTimeout`, context cancellation); username and password authentication, and TLS; `Options` and DSN parsing (`ParseDSN`); error handling (`*clickhouse.Exception`, `*OpError`); query parameters and binding (`bind.go`, `query_parameters.go`, `clickhouse.Named`, `WithParameters`); struct mapping (`Select`, `ScanStruct`, `AppendStruct`); `Rows.Scan` and these column types (`lib/column/`): integers up to 64 bits, `Float32`, `Float64`, `Bool`, `String`, `FixedString`, `Date`, `Date32`, `DateTime`, `DateTime64`, `Decimal`, `UUID`, `Enum8`, `Enum16`, `Nullable`, `LowCardinality`, `Array`, `Map`, `Tuple` |
| Common    | the HTTP protocol (`Protocol: clickhouse.HTTP`, `http://` and `https://` DSNs, `HttpHeaders`); compression (`Compression`: LZ4, LZ4HC, ZSTD, and GZIP, Deflate, Brotli over HTTP); column-wise append (`Batch.Column`); failover and load balancing (more than one address, `ConnOpenStrategy`); the context options `WithSettings`, `WithQueryID`, `WithQuotaKey`, `WithProgress`, `WithLogs`, `WithProfileInfo`, `WithProfileEvents`; async insert through `WithSettings`; the logger (`Logger`); `Conn.Stats`; the column types `JSON`, `IPv4`, `IPv6`, `Int128`, `Int256`, `UInt128`, `UInt256`, `Nested`, `SimpleAggregateFunction` |
| Narrow    | the other column types: Geo (`Point`, `Ring`, `LineString`, `MultiLineString`, `Polygon`, `MultiPolygon`), `Variant`, `Dynamic`, `Time`, `Time64`, `BFloat16`, `QBit`, `Interval`, `Nothing`; external data (`ext`, `WithExternalTable`); raw input and output formats (`QueryFormat`, `InsertFormat`; experimental, HTTP protocol only); JWT authentication (`GetJWT`, `WithJWT`); OpenTelemetry (`WithSpan`); custom dialers (`DialContext`, `DialStrategy`); the HTTP proxy (`HTTPProxyURL`); `ClientInfo`, `WithColumnNamesAndTypes`, `WithBlockBufferSize`, `WithUserLocation` |
| Satellite | `examples/`, `benchmark/`, the test helpers in `tests/`, `docs/`, `README.md`, `TYPES.md`, the agent skills and agents in `.claude/` |

## 2. Severity

**Check the contract first.** Compare the reported behavior with the docs, the
tests, and the earlier decisions of the maintainers. A request to change a
behavior that the docs or the tests define is a proposal: rate it as a feature
request (last row), not as a defect.

Then name the **impacts** of the issue with the classification skill of this
repository
([`../issue-classification/SKILL.md`](../issue-classification/SKILL.md)): none,
one, or more of Security (part vulnerability or part authentication), Data
integrity, Stability, and Performance. Most issues have none.

Then use the first severity row that fits. With more than one impact, the
highest row applies:

| Severity                | Use when |
| ----------------------- | -------- |
| Wrong data or security  | impact **Data integrity**: the client returns or stores wrong or incomplete data with no error, or reports success for a query that failed, or keeps a write although it reported an error; or impact **Security** with a vulnerability (for a vulnerability in a dependency: only when the client calls the vulnerable code) |
| Broken, no workaround   | the feature fails (an error, a hang, a panic, a leak that ends in a crash or in exhausted connections), and the caller has no reasonable workaround; also an error of the wrong type or code, when the error handler that the docs describe does not catch it (an error message that is only wrong or not clear is in the last row). The impact **Stability** (a hang, a panic, such a leak) uses this row when the caller has no reasonable workaround; also impact **Performance** when a supported workload can no longer finish within its time or memory budget |
| Workaround exists       | the feature fails, but the caller can avoid the failure with a small change in their own code (name the workaround in the reason); also impact **Performance** of a defect: a correct result with a measured slowdown or memory use that materially delays a workload, and a Performance defect with no measurement yet (a request to make an operation faster is a feature request: last row) |
| Cosmetic, docs, feature | wrong log or message text (also an error message that is wrong, not clear, or incomplete when the type and the code of the error are correct, for example for an input that is not valid and that the client rejects with an awkward message), documentation, a feature request; also a request to make an operation faster, and a dependency update (also one for a vulnerability in a dependency, in code that the client does not call); also impact **Performance** of a defect with a small measured effect on the workload (for example 5% slower) |

**A reasonable workaround** keeps the result that the caller asked for, in the
caller's setup, with a small and safe change (name it in the reason). These are
not reasonable workarounds: a change to another protocol or transport, skipping
a required authentication or TLS check, and a check of every returned row or
value. When the only workaround is one of these, use the row "Broken, no
workaround".

An issue that has the impact Security with no vulnerability (an authentication
method that does not work or is missing) does not use the first row. Rate an
authentication method that does not work by its failure ("Broken, no
workaround" or "Workaround exists"), and a request for a missing method as a
feature request.

## 3. Base level

| Severity ↓ / Reach →    | Core   | Common | Narrow | Satellite |
| ----------------------- | ------ | ------ | ------ | --------- |
| Wrong data or security  | Urgent | Urgent | High   | Medium    |
| Broken, no workaround   | High   | High   | Medium | Low       |
| Workaround exists       | Medium | Medium | Low    | Low       |
| Cosmetic, docs, feature | Low    | Low    | Low    | Low       |

## 4. Modifiers

Apply them in this order:

1. **Security with a shown path from untrusted input.** The issue or a
   reproduction shows how a value that an application takes from its users
   reaches the defect: `Urgent` at any reach. Skip the other modifiers. A
   defect that puts a caller-supplied value into SQL without quoting or
   escaping (for example in the client-side binding, `bind.go`) is a candidate:
   look for such a path. If none is shown, rate the defect by the failure that
   it shows. A vulnerability that is not public yet goes to a private
   vulnerability report, not to a public issue (see "Vulnerabilities that are
   not public yet").
2. **Panic.** The library panics: a Go `panic` in clickhouse-go or ch-go code,
   not in the caller's code, and not in `examples/`, `benchmark/`, or the
   tests. The level is at least `High`, at any reach. Library code must not
   panic (`AGENTS.md`), and a panic stops the whole process unless the caller
   recovers it.
3. **Ingestion.** The defect is on the insert path (`PrepareBatch`,
   `Batch.Append`, `Batch.AppendStruct`, `Batch.Column`, `INSERT` through
   `database/sql`, async insert), and the client stores data that is lost,
   corrupted, or different from the given value, with no error. This includes
   a missing field, and a column that gets a default value in place of the
   given value, or does not get its `DEFAULT` when the value is not given: up
   one level. This can give `Urgent`. Wrong data in a table stays wrong after
   the fix; a defect on the read path does not change the stored data.
4. **Regression in the latest published release:** up one level. This can give
   `Urgent`. It is a regression only when the latest release shows the problem
   and the release before it does not. The tags are `vX.Y.Z` (for example
   `v2.51.0`).
5. **Customer request in Linear.** The issue links (`linear.app`) a Linear
   issue for a customer request: up one level, but never to `Urgent` (`High`
   stays `High`).

A defect on the query path (`Query`, `QueryRow`, `Select`, `Rows.Scan`) that
does not panic gets neither of rules 2 and 3. So at the same reach and
severity, a query defect ranks below a panic and below an ingestion defect.

## 5. Confidence

A missing reproduction lowers the confidence, not the level. Record the
confidence with the value when the tool that sets it supports it:

| Confidence | Use when |
| ---------- | -------- |
| `HIGH`     | a run shows the problem (or, for a feature, code inspection confirms its absence on `main`) |
| `MEDIUM`   | code inspection shows a defect, but no reproduction was run (for example, it needs ClickHouse Cloud) |
| `LOW`      | the report lacks what a reproduction needs, or a run did not show the problem |

## 6. Reason

Write one line with the value:

`<tier> (<path>) · <impacts, or "no impact"> · <severity> · <modifiers, or "no modifier"> → <level>.`

Name the workaround when the severity is "Workaround exists". When the trigger
sets the tier, name it after the path, for example
`Narrow (Rows.Scan of Enum8; trigger: control characters in an Enum name)`.
For the impact Performance, give the measurements before and after, and the
limit that the workload hits. When the confidence is `LOW`, say what is
missing.

## 7. Root cause in ch-go

When the root cause is in ch-go (a ch-go-only program shows the problem, or the
defect is in ch-go code), the fix goes into `ClickHouse/ch-go`. It reaches
clickhouse-go users only after a ch-go release and a dependency update in
`go.mod`, so the issue stays open until that update is merged. The priority
stays as the table gives it for the clickhouse-go path.
