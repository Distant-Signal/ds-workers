# Notifier grant checks

The notifier's Postgres role (`distant_signal_notifier`) holds column-level
grants on some tables (`train_subscriptions`: `service_date` is INSERT-only,
for example), and Postgres reports a missing column privilege as
`permission denied for table <table>`. A query that names an ungranted column
therefore fails in production only (DS-970: every train push stopped), because
the DB suite runs the notifier's role with `--observe`, a test-only table-wide
grant, and seeds fixtures through the same pool as the code under test.

Three checks cover this, each seeing what the others cannot.

| Check | Sees | Misses |
|---|---|---|
| `scripts/check-notifier-grants.py` (the `scripts` job) | every relation named in non-test SQL has a grant | columns; SQL built elsewhere |
| `queries::tests::the_train_query_runs_as_the_narrowed_notifier_role` (narrow pass) | the train query, by column, as the real role | every other query |
| `scripts/check-notifier-column-grants.py` (per-service pass) | every statement the notifier's tests ran, table and column privileges | statements no test runs |

## How the column replay works

1. `log-on` (per-service job, before the `--observe` run) sets
   `log_statement = 'all'` on the Postgres service, with bind values off and a
   `%u@%d` line prefix.
2. The `--observe` run executes the notifier's whole DB suite. `capture` then
   saves the service container's log (`docker logs` of the container publishing
   the database port) to `$NOTIFIER_STATEMENT_LOG`.
3. The `--narrow` run's last `narrow` step (`scripts/db-tests.py`, skipped
   when the variable is unset) runs `replay` as `DATABASE_URL_NOTIFIER`, the role
   holding exactly the pinned ds-core's grants. Each distinct statement of the
   notifier's role goes through `EXPLAIN (GENERIC_PLAN)`, which plans it and
   starts its executor without running it: Postgres checks table and column
   privileges there. SQLSTATE `42501` fails the job.

`log-off` then resets the three settings, so the later passes' output is not
logged (the log is about 3 MB a job otherwise).

### Fixtures versus the notifier's code

The tests seed through the same role and pool as the code, so the role, the
session and the `application_name` cannot tell them apart, and the fixtures'
owner-only writes (INSERT `train_subscriptions` with `resolution_status`, DELETEs,
UPDATEs of `journeys`, `users`, `pinned_lines`) would all be refused. The
statement text can: each logged statement is compared, whitespace and quotes
removed, for equality with a SQL string literal of `crates/notifier/src`, or
with a `format!` template whose `{...}` holes are filled. It is never matched
as a part of the source, so a prefix of a fixture is not a fixture. A statement
equal only to test-code SQL is a fixture and is skipped; one equal to non-test
code, or to neither, is replayed. An unrecognised statement is therefore checked, never skipped. The
non-test split is `check-notifier-grants.py`'s `strip_test_code`.

### Limits

- Only SQL a DB test runs is seen. Code no test reaches is covered by the
  relation check only.
- A production statement that no non-test literal or template matches (SQL
  assembled from pieces at runtime) but that a looser test template matches is
  skipped as a fixture. Keep production SQL in one literal or one `format!`.
- A parameter type Postgres cannot infer fails before the privilege check. The
  statement is retried with typed parameters (`PREPARE` with each combination of
  a few types, `EXPLAIN EXECUTE` with NULLs, at most 500 tries, so with five or
  more parameters only the last ones vary). One that still ends in an inference
  error (`INFERENCE_STATES`: 42P18, 42883, 42804, 22P02, 42725, 42P08) is a
  `::warning::`, and at most 5 are allowed. Any other statement that cannot be
  planned fails the job: a syntax error (a log line cut short by an interleaved
  write: seven statements are over 4 KB), a missing relation, a lost
  connection, or a statement with an inner `;`, which is not sent because one
  simple query would run more than the EXPLAIN.
- `EXPLAIN` checks the privileges of the statement itself, not those used
  inside invoker-rights PL/pgSQL functions or triggers it would fire, nor row
  security `WITH CHECK` expressions. Nothing the notifier calls depends on
  either today.
- The replay must run in a `--narrow notifier` pass: it refuses to run
  without `DS_TEST_NARROWED_ROLES` naming the notifier, since an `--observe`d
  role is allowed everything.
- It needs the log of the whole `--observe` run: fewer than 75 distinct
  statements (91 are replayed today) fails the check as a log-capture problem.

To run it locally, with a throwaway Postgres that has `log_statement = 'all'`
and `log_line_prefix = '%m [%p] %u@%d %a '`, run the `--observe` per-service
pass, copy the server log, then:

```sh
uv run --no-sync python "${CORE}/scripts/test-postgres-roles.py" --mode per-service --narrow notifier -- \
  uv run --no-sync scripts/check-notifier-column-grants.py replay --log server.log
```
