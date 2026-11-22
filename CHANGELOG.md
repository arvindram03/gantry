# Changelog

Notable changes. Dates are release dates; the format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## 0.9.4 — 2026-11-21

### Added

- **`never`, a third redaction mode.** A `never` column is not there for the
  agent: `SELECT *` leaves it out, a statement that names it anywhere is
  refused with the column named, and a write may not set it or find rows by
  it. On MongoDB the field is removed with `$unset` ahead of the agent's
  pipeline, and `$unset` is now an allowed read stage.

## 0.9.3 — 2026-11-20

### Changed

- **Hashed tokens are HMAC-SHA256.** Redaction's `hash` was the first 16 hex
  digits of MD5 over the key and the value; it is now HMAC-SHA256 under the
  key, built in the database from its own SHA-256 (PostgreSQL `sha256`,
  MySQL `SHA2`), so nothing has to be installed. Tokens change once. The
  values derived from the key are scrubbed from errors like the key.
- **Views are read only once reviewed.** With redaction on, a statement that
  reads a database view is refused unless the view is named in
  `Redaction(views=...)`: a view can show a redacted column under a name no
  pattern matches.

## 0.9.2 — 2026-11-20

### Added

- **Redaction for MongoDB.** `NoSQLConnection.query(redaction=...)` masks the
  fields it names, nested ones by dotted path, with a `$set` the engine puts
  in front of the agent's pipeline and of every `$lookup` into a redacted
  collection, so no stage the agent writes can see a value. `hide` and `hash`
  (MongoDB 7.0+). A materialization from a collection with redacted fields is
  refused. `$set` and `$addFields` are now allowed read stages.
- **`NoSQLConnection.describe_fields(collection)`** lists the fields a sample
  of documents holds, nested ones as dotted paths.

## 0.9.1 — 2026-11-20

### Changed

- **A write finds rows by a redacted column's token.** `UPDATE ... WHERE
  email = 'h_3f9a...'` now matches the rows a query showed under that token,
  in the same call or a later one, instead of being refused: the write's
  WHERE and ON are rewritten with the column's mask, as a query's are.
  Copying a redacted value (a SET value, an `INSERT ... SELECT`, an explicit
  `RETURNING`) and matching on a hidden column are still refused.

## 0.9.0 — 2026-11-20

### Added

- **Column redaction.** `db.query(redaction=Redaction({...}, key=...))` masks
  the columns it names at their source: each statement is rewritten before it
  runs, every column resolved to its table through `*`, aliases, CTEs, joins
  and subqueries, and each redacted one replaced by `[redacted]` (`hide`) or
  a keyed token (`hash`) that still joins and counts. A statement the rewrite
  cannot follow is refused: a whole-row reference, an unlisted table, a
  function it does not model. Writes may set a redacted column but not read
  one, and return it masked; a materialization that reads one is refused. The
  key is never recorded. Needs the new `redaction` extra. See
  [Redaction](docs/redaction.md).
- **Stats only.** `db.query(stats_only=StatsOnly(min_group_size=10))` answers
  the agent's own SQL, joins and subqueries included, only when everything it
  returns is a group key or an aggregate (`count`, `sum`, `avg`, `stddev`,
  `variance` of plain columns). Each group is counted in distinct records of
  every table it reads, by primary key across a join, and the whole answer is
  refused if any group came from fewer than the minimum. See
  [Stats only](docs/stats-only.md).

## 0.8.2 — 2026-11-20

### Fixed

- **`describe()` reads primary keys** on PostgreSQL and MySQL, in key order.
  `Table.primary_key` was always empty there, and so was `primary_key` in
  `describe_schema`.
- **A SELECT's own CTEs are not tables.** A name the top-level `WITH` defines
  was counted among what the statement reads, so a policy refused
  `WITH x AS (...) SELECT ... WHERE id IN (SELECT ... FROM x)` for reading
  `x`. Writes already left them out; reads now do too. What the CTE itself
  reads is still checked, and a schema-qualified name is always the table.

## 0.8.1 — 2026-11-17

0.8.0 was tagged but never published: its release stopped on a type check in
a test. Everything it was to carry ships here.

### Added

- **Read a whole schema.** `SQLConnection.snapshot(schemas)` returns every
  object in the schemas named (extensions, enums, sequences and the column that
  owns each, tables with their columns, defaults, identity and generated
  columns, constraints, indexes, views, materialized views, functions, triggers,
  and row-level security with its policies), each with the engine's own
  definition. Structure only, never rows. On PostgreSQL a schema read and built
  again in an empty database reads back the same.
- **Governed schema changes.** `SQLConnection.schema_change(schemas=[...])`
  applies one `SchemaStep` at a time, decided on the object it names as the new
  `OperationKind.SCHEMA`, with `gantry.allow.schema(...)` and
  `gantry.deny.schema(...)`. The statement must be one schema statement whose
  every named table lies within the schemas allowed; extensions must be allowed
  by name. Each step is a run, validated by running it in a transaction that is
  rolled back, then applied in its own. A rule that asks for confirmation
  refuses a step, as a plan cannot wait half built.
- The `schema_snapshot` and `schema_changes` SQL capabilities, declared by
  PostgreSQL and MySQL. MySQL's schema changes are not transactional: each step
  is checked first by preparing it, then applied.

- **Insert rows you already have, as parameters.** `SQLWrite.insert_rows(table,
  columns, rows)` puts rows a program holds (copied from another database, say)
  into a table without the values ever becoming SQL: the adapter binds them as
  parameters, so no value can change what the statement does. It is governed as
  the `INSERT` it is (statements, destinations, denied tables, the policy), runs
  in one transaction with at most `max_rows_affected` rows, and records the
  statement with `?` for the values and their digest, `values_sha256`, in the
  evidence. Table and column names must be plain identifiers and are quoted by
  the adapter, so reserved words work. A rule that asks for confirmation refuses
  it, since rows passed in cannot wait for a person. PostgreSQL takes another engine's
  values where nothing is lost: a `0` or `1` into a `boolean`, and a timestamp
  with no zone into a `timestamptz`, read as UTC.
- The `row_loads` SQL capability, declared by PostgreSQL, MySQL and DuckDB, and
  `gantry.sql.load` with `RowLoad` and the `ROW_LOAD` context key for adapters.

## 0.7.1 — 2026-11-14

### Fixed

- **A refused SQL run no longer reads as running.** A query or write the
  adapter refused at validation — a read-only query given a write, a statement
  the engine would not plan — was stored as `POLICY_REJECTED` but with an
  execution `RUNNING` since its submission and never started or finished. It
  never reached the engine, so it now has no execution at all, as a run the
  policy refused before submission already had.
- **A run refused after it ran has a finished execution.** A query,
  materialization or Flink job whose check could not be evaluated
  (`VERIFICATION_UNSUPPORTED`) or contradicted another
  (`VERIFICATION_CONFLICT`) once the engine had answered was left with its
  execution `RUNNING` and no finish time. The work did run, so its execution
  is now closed as `SUCCEEDED` with its finish time; a stream's stays running,
  as it does when accepted.

## 0.7.0 — 2026-11-13

### Added

- **A dry run can show the rows a write would change.** `SQLWrite.dry_run(sql,
  preview=n)` returns up to `n` of the changed rows as `columns` and `rows`,
  beside the count — what a person deciding on a held write wants to look at.
  Where the engine supports `RETURNING` (PostgreSQL, DuckDB), a statement
  without one is run with `RETURNING *` added, so the rows are as the write
  would leave them; the transaction is rolled back as before, so nothing
  persists. MySQL has no `RETURNING`, and answers with the count and
  `previewed: false`.
- The `returning` SQL capability, and `DRY_RUN_PREVIEW` for adapters that
  implement the preview.

### Changed

- The release check passes without the optional database drivers installed.

## 0.6.0 — 2026-11-12

### Security

- **A read could reach tables its policy did not allow.** The classifier named
  one table per `FROM`, so the second table of a comma-separated list was never
  checked: under a policy allowing only `analytics.*`,
  `SELECT c.* FROM analytics.orders o, private.contacts c` was admitted and
  returned `private.contacts`. The same was true of the first table inside a
  parenthesised join, `FROM (private.contacts CROSS JOIN analytics.orders)`.
  Both are measured against PostgreSQL 16, and both applied to the operation's
  own `schemas=`/`tables=` bounds as well as to a reusable `Policy`. The
  classifier now follows the whole list — every comma, every join, into
  parenthesised joins, past `ONLY` and `LATERAL` — and reads structure from the
  statement with string literals blanked, so a parenthesis inside a string
  cannot move the depth of what follows it. The new scan is joined to the old
  pattern rather than substituted for it: it can only name more tables than
  before, never fewer.
- **A read could return a table through a function, with no `FROM` to check.**
  `SELECT table_to_xml('private.contacts', ...)` and
  `SELECT query_to_xml('select ...', ...)` were admitted for the same reason:
  nothing in the statement named the table, and the string handed to
  `query_to_xml` can be assembled with `||`. A statement that calls one of the
  `*_to_xml` family or `dblink` is now refused as unclassifiable, however the
  function name is quoted or qualified, and the refusal says which call it was.
  `dblink_exec` moves with them, so it is now refused outright rather than
  classified as a `SELECT` that writes. This is a floor: a user-defined
  function can do the same and no classifier can see inside one. The database
  role remains the boundary.
- **A rule that asked for confirmation did not ask about a write that read
  nothing.** `allow.write(sources=[...], destinations=[...],
  require_confirmation=True)` granted `DELETE FROM t WHERE ...` and
  `INSERT INTO t VALUES (...)` and ran them without parking: a rule naming
  sources was held not to describe a request that touched none of them, though
  the same rule had just authorized it. The same applied to a materialization
  or a MongoDB `$out` with no source collection. With nothing read, a rule is
  now judged on its destinations.
- A write's target was the first table the statement named, which is not always
  the one it changes. `WITH src AS (SELECT * FROM a) UPDATE b ...` reported `a`
  — the table being read — as written, and a data-modifying CTE reported only
  one of the two tables PostgreSQL would change. `write_targets` now lists every
  table a statement changes.

### Fixed

- **MongoDB materializations were recorded as failed after they had run.**
  `submit` returned a handle with the proposal hash and the agent's checks
  added to it, and `wait` handed that handle back to the control plane, which
  only accepts the one it stored. Every `$out` and `$merge` the database
  performed came back `EXECUTION_FAILED` with "no persisted execution record
  matches the handle". The live tests that would have shown it were skipped
  in CI for want of a server; CI now runs a MongoDB.
- A run that failed in the engine lost its reason when it was stored. Every
  caller attached the failure to the run it returned and none saved it, so a
  timeout, a run-time error or a write over its row limit read back as
  `EXECUTION_FAILED` with nothing to say why. `RunRecorder.execution_failed`
  now takes the failure and stores it with the run.

### Added

- **Governed writes.** `db.write(destinations=[...])` runs one `INSERT`,
  `UPDATE` or `DELETE` against tables the application named and returns a `Run`
  with `rows_affected`. `max_rows_affected` is enforced by the adapter running
  the statement in a transaction and rolling it back if it changed more, so a
  write over its limit changes nothing and says how much it would have changed
  (`FailureKind.ROW_LIMIT_EXCEEDED`). An `UPDATE` or `DELETE` with no `WHERE` is
  refused before it runs; what a statement reads besides its own table has to
  be named in `sources`; `denied_tables` wins over both; `merge` has to be
  asked for. `write.tool()` is the agent form, and `write.check(sql)` says
  whether a statement would be admitted without running it — `check_tool(...,
  write=...)` uses it, so a row write is answered as the write it would be sent
  as rather than as a query that happens to write. PostgreSQL, Neon, Supabase, MySQL and DuckDB declare the new
  `affected_row_limit` capability; BigQuery and Snowflake do not yet, so a
  write there is refused rather than run unbounded.
- **A parked run can be confirmed after the process that parked it is gone.**
  `gantry.runs.confirm(run_id, resume=operation.resume)` continues a run from
  the store when its continuation is not in this process — a restart, or
  another instance. `SQLWrite`, `SQLQuery` and `SQLMaterializer` each have a
  `resume(run)`. The run keeps its id, its admission and its confirmation; the
  operation's own bounds are applied again as they stand, so a destination
  removed while a write waited refuses it; the reusable policy is not asked
  again. Still single-shot: the compare-and-set that releases a run is what
  lets exactly one confirmer through. A run that kept only its proposal's
  hash, or carries checks the agent supplied, cannot be resumed this way and
  says so.
- `write.dry_run(sql)`: how many rows a statement would change, found by
  running it in a transaction that is always rolled back. Reported even when
  over the limit — the question is how many, not whether. It does run, so
  locks are taken and a sequence it advances stays advanced; that is why it is
  a call a host makes on purpose rather than something `check` does.
- `OperationKind.WRITE`, with `gantry.allow.write(...)` and
  `gantry.deny.write(...)`, and a `max_rows_affected` constraint. A write is its
  own operation, so a rule that allows queries does not allow it.
- `SQLClassification.filtered` and `.returning`: whether an `UPDATE` or `DELETE`
  carries a `WHERE` of its own, and whether a write hands rows back.
- `Run.rows_affected`, stored on the run's result reference and included in
  `as_tool_result()`. `None` for an operation that is not a write, which is not
  the same as a write that matched no rows.
- A statement refused as unclassifiable now says why when there is a reason to
  give.

### Changed

- **Governed operations return a `Run`.** `db.query(...)`,
  `db.materialize(...)`, MongoDB's equivalents and a Flink `job(...)` all
  return the durable record of the work — its id,
  status, actor, proposal, inputs, outputs, admission, execution, verification
  and evidence — rather than a provider-shaped result. A query's rows are on
  `run.rows`, MongoDB's documents on `run.documents`; `run.ok` still means
  executed *and* verified. This is a breaking change to the return type;
  `submit()` and the provider `wait()` methods are unchanged.
- `RunStatus` separates outcomes that were previously one. A proposal Gantry
  refused (`POLICY_REJECTED`), work the engine could not do
  (`EXECUTION_FAILED`), a check that could not be evaluated
  (`VERIFICATION_UNSUPPORTED`), a contract that contradicted itself
  (`VERIFICATION_CONFLICT`) and a measured result that was not acceptable
  (`REJECTED`) are five different events with five different remedies.

### Added

- **Durable runs.** Every governed operation records a run before anything
  reaches the engine, and updates it as the work progresses. If that first
  write fails, nothing is submitted — an engine job that exists without a
  record of why it was allowed to is the outcome the ordering prevents.
  `gantry.runs.get(run_id)` reads one back in another process;
  `run.render()` lays it out for a person.
- `gantry.actor` — `ActorRef`, `gantry.actor.actor(...)` and a
  `gantry.actor.context(...)` block that attributes every run inside it. The
  identity comes from the application, never from the proposal: an agent that
  could name itself could name someone else. Unattributed runs record
  `unknown` rather than guessing.
- Proposal retention is configurable. The digest is always kept; the body is
  kept by default and can be reduced to `ProposalStorage.HASH` for callers who
  would rather agent-written SQL — which routinely carries values out of the
  data it filters — did not accumulate in a durable file.
- `Run.native` carries what has no place in the common model — Flink's
  `StreamingHealth` and metrics live under `run.native["health"]` and
  `run.native["metrics"]`. One generic field rather than a field per engine,
  so `Run` does not become the union of everything any provider returns. What
  a decision rested on is in `run.verification` either way.

- **Trusted plus agent-proposed verification.** Configure immutable trusted
  checks with `checks=` and add task-specific commitments with call-time
  `verify=`. SQL and MongoDB query/materialization, Flink batch, and Flink
  stream operations merge them additively, label every result `trusted` or
  `agent`, and reject statically impossible count bounds before starting the
  engine.
- Tool schemas now expose a provider-filtered declarative `verify` vocabulary.
  Unknown, executable, provenance-spoofing, and unsupported checks fail closed;
  agent commitments survive reconnect in the execution handle and are stored
  with observations and the final decision. Governed operations record their
  evidence automatically in the configured run store.
- `not_empty`, `document_count`, and `required_fields` verification
  constructors, plus `CheckSource`/`VerificationSource` provenance.

- **Verification evidence.** Every governed run now carries a serializable
  record of what Gantry observed while deciding: `result.evidence`. Three
  sources kept apart because they are trusted differently — the engine's
  account of its own execution, measurements Gantry took at the destination,
  and what the control plane was configured to require. `EvidenceBundle`,
  `Observation` and `ObservationSource` are on the top-level namespace.
- **Durable run records.** Governed operations persist `result.evidence` in the
  configured store; `gantry.runs.get(run_id)` reads it back in another process, and
  `run.render()` lays it out for a person. SQLite-backed by default, in memory
  until a caller configures a store, because writing a file into someone's
  working directory on import is not a default worth having.
- **`db.query(checks=...)` takes the same trusted checks as `db.materialize(...)`.** The
  `gantry.verify` library is evaluated against the rows a query returned,
  described as a table, so `row_count` means one thing on both paths. Query
  results carry `evidence` in the same shape too. Two checks cannot mean the
  same thing and say so instead of guessing: `destination_exists` on a query,
  and any count-based check on a result truncated by `max_rows`, both report
  `UNSUPPORTED_VERIFICATION`.
- `gantry.verify.null_rate(column=..., max=...)`, measured at the destination
  by the provider. This is the check `row_count` cannot stand in for: a query
  that runs, produces the expected number of rows, and joins wrongly, so the
  column everything downstream keys on is null in most of them.
- `CheckResult.source` and `CheckResult.supported`, so a check says whether its
  requirement came from trusted configuration or the agent and whether it
  could be evaluated at all. Observation origin remains in evidence metadata.

### Changed

- A check the provider cannot evaluate now fails as
  `FailureKind.UNSUPPORTED_VERIFICATION` rather than an ordinary verification
  failure. Both reject — an unmeasured bound is not a bound — but "I could not
  measure this" is a gap in the provider and "I measured it and it was wrong"
  is a problem with the data, and they call for different fixes.
- `VerificationResult` exposes `failed_checks` and `unsupported_checks`.

- **Materialization for PostgreSQL, Neon and Supabase.** `db.materialize(...)`
  was refused on those providers with "adapter does not support CREATE TABLE
  AS" — not because PostgreSQL lacked anything, but because the adapter never
  declared the capabilities or implemented `inspect_table`. It does both now,
  for tables and views.

  `CREATE TABLE AS` is validated with `EXPLAIN`, which does not execute it.
  `EXPLAIN CREATE VIEW` is a syntax error, so a view is validated by running
  its definition in a transaction and rolling back — every name resolves, and
  nothing is left behind. PostgreSQL's `statement_timeout` already covers
  writes, unlike MySQL's, and its DDL is transactional, so a timed-out
  materialization leaves no half-built destination.
- **MySQL as a SQL provider** (#13): `gantry.sql.connect("mysql", url=...)`, with
  `query` and `materialize` behind the same contract as every other provider.
  `pip install "data-gantry[mysql]"`.

  Three things are MySQL rather than PostgreSQL-with-different-spelling, and
  each was measured against MySQL 8.4 rather than assumed. `max_execution_time`
  bounds `SELECT` and nothing else — a `CREATE TABLE ... AS SELECT` ran to
  completion under a 200ms limit — so the timeout is enforced by the server
  variable for reads and by a deadline plus `KILL QUERY` for everything else;
  a timed-out materialization leaves no half-built destination. `EXPLAIN`
  cannot describe DDL, so native validation uses `PREPARE`/`DEALLOCATE`, which
  resolves a statement without running it. And a schema is a database, with
  `table_catalog` always the literal `def`, so Gantry reports no catalog rather
  than inventing one.
- `gantry.sql.MySQLDialect`, because MySQL's lexing differs where it matters:
  backslashes escape inside ordinary strings, so `'a\'; SELECT 2'` is one
  statement there and two under PostgreSQL's rules, and there is no
  dollar-quoting. `ConservativeDialect` now takes those two rules as options.
- `examples/mysql_customers.py` and `examples/mysql/docker-compose.yml`: an
  agent with two tools against MySQL, four of whose six statements are refused.
- CI runs a real MySQL alongside the real PostgreSQL, so
  `tests/test_mysql_live.py` executes rather than skipping.
- An API reference for the public surface, published to GitHub Pages from
  `mkdocs.yml` and the pages under `docs/api/`. Signatures and types are
  generated from the source by `mkdocstrings`, so the reference cannot drift
  from the code; `mkdocs build --strict` fails on a dead link or an
  unresolvable reference, and runs on every pull request.
- Docstrings for every symbol in `gantry.__all__` and `gantry.sql.__all__`,
  which the reference renders. A docstring inherited from `Exception` or
  `Protocol`, or generated by `dataclass` from the signature, does not count:
  both render as prose that tells a reader nothing.
- `tests/test_api_reference.py` guards the reference against the two gaps a
  docs build cannot see — a symbol on no page, and a symbol whose only
  documentation is its own signature. The first published version of the
  reference had both: `submit`, `wait` and `run` were on no page at all, and
  42 of 75 exported symbols rendered without prose.
- The capability matrix in the reference is generated from each adapter's
  declared `SQLCapabilities` by `scripts/capability_matrix.py`. Capabilities
  that depend on how a connection was opened are rendered as the condition
  ("read-only conn" / "writable conn") rather than as a flat yes or no.

### Changed

- The coverage floor is enforced in CI rather than only measured: `pytest`
  fails below 77%.
- CI runs the type check and test suite against both supported interpreters,
  3.12 and 3.13, rather than one unpinned one. `mypy`'s `python_version` pin is
  removed so each leg checks under its own interpreter's semantics.

### Security

- `SELECT ... INTO new_table` is no longer classified as a read. It creates a
  table — PostgreSQL refuses it in a read-only transaction — and a read-only
  policy admitted it (#9).
- `SELECT ... FOR UPDATE`, `FOR NO KEY UPDATE`, `FOR SHARE` and `FOR KEY SHARE`
  are no longer classified as reads. The locks are writes as far as the engine
  is concerned.
- `SELECT nextval(...)`, `setval(...)` and `dblink_exec(...)` are no longer
  classified as reads. The list is a floor and not a boundary — a function's
  body is not in the text — but the gap is narrower than it looks: a read-only
  session cannot create the function it would need, and an ordinary in-database
  write is refused inside the read-only transaction even from a
  `SECURITY DEFINER` function. What escapes is an effect that lands outside the
  transaction, which is why `dblink_exec` is on the list: writing to another
  server is permitted by the read-only transaction, and the row survives the
  rollback.
- Comments are blanked before the keyword scan, so `SELECT ... FOR /* x */
  UPDATE` is recognised as the locking clause it is. The words inside a comment
  no longer reach classification either way, so a comment can neither hide a
  keyword nor invent a table reference. Found by the new property tests.

### Added

- An adversarial corpus for SQL classification (#9): `tests/test_sql_corpus.py`
  asserts `(operation, read_only, statement_count)` over comment obfuscation,
  writing CTEs, quoting, unicode and procedural forms, with one rule — a write
  must never classify as `read_only=True`.
- `tests/test_sql_properties.py` generates the cases nobody thought of with
  Hypothesis: obfuscation never turns a write into a read, a write beside a
  read is never a read, and arbitrary text never crashes the classifier.
- `tests/test_sql_corpus_live.py` measures the corpus's ground truth against a
  real PostgreSQL rather than trusting it. A read-only transaction is the
  engine's own answer to "does this write", and it corrected two entries that
  were wrong by inspection. It also asserts that Gantry *refuses* each write at
  admission — `REJECTED`, before submission — rather than that the statement
  merely failed, which the read-only transaction would satisfy on its own.
- `SQLClassification.read_only_reason` says why a `SELECT` is not a read, so a
  refusal reports the `FOR UPDATE` clause or the writing function instead of
  "SELECT is not allowed by read-only policy".

### Fixed

- The statement splitter treats PostgreSQL dollar-quoted strings as opaque, so
  a `;` inside a `$$...$$` or `$tag$...$tag$` body no longer splits one
  statement into several and gets it refused as a batch (#7). Dollar-quoting is
  recognised only where a token can begin: `my$tab$le` is a single legal
  identifier in PostgreSQL, so `SELECT * FROM my$tab$le; DROP TABLE victim`
  stays two statements rather than reading as one read-only `SELECT`.
- The statement splitter honours backslash escapes inside PostgreSQL `E''`
  strings, so `E'O\'Brien; x'` is one statement rather than two. Backslashes
  stay literal in ordinary strings, matching `standard_conforming_strings`, and
  an `E` at the end of an identifier is not treated as a string prefix.
- Ship `gantry/py.typed`. Without it PEP 561 requires type checkers to ignore
  the installed package, so every Gantry symbol resolved to `Any` downstream
  and the `Typing :: Typed` classifier was a claim the wheel did not honour.

## 0.5.0 — 2026-09-09

First release published to PyPI, as `data-gantry`.

### Changed

- **The distribution is now `data-gantry`.** The import stays `gantry`. The name
  `gantry` on PyPI belongs to an unrelated project, so `pip install gantry`
  installs someone else's library.

### Added

- `gantry.batch` and `gantry.stream` as intent-named entry points for Flink SQL
  jobs; `gantry.flink` is now an implementation detail.
- Seven runnable examples in `examples/`, indexed by task, with a Docker stack
  (`examples/stack/docker-compose.yml`) that brings up PostgreSQL, Flink, and
  the catalog they read through.
- Live test suites against real PostgreSQL and a real Flink SQL Gateway. They
  skip when no engine is reachable, so a clone without one still passes.
- A release workflow that publishes to PyPI on a version tag through trusted
  publishing, and refuses to publish when the tag disagrees with the packaged
  version.
- `SECURITY.md`, stating that Gantry is an admission boundary rather than a
  replacement for database permissions.

### Fixed

- Every statement carried an `executionTimeout` that Flink's SQL Gateway
  rejects outright, so validation, submission and execution all failed against
  a real gateway.
- Health checks read metrics from an object the adapter never populates, so any
  check needing a restart count or watermark lag could not pass.
- Query results were read one page deep and positionally, so `COUNT(*)`
  returned `1` for any non-empty table.
- Identifier normalisation split on dots inside quotes and was applied to a
  job's output but not its inputs, making every table outside `public`
  unusable.
- `PostgresAdapter.describe()` selected `table_type` from
  `information_schema.columns`, where that column does not exist.
- Waiting for a streaming job decided its health contract before Flink had
  registered the job's metrics, and did not treat `SUCCEEDED` as terminal.
