# Darwin shadow sampling (`SAMPLE_SOURCE`)

Phase 1 of the Darwin-derived sample layer (distant-signal's
`docs/superpowers/specs/2026-12-04-darwin-sample-layer-design.md`). There is
no cutover: LDBWS decides every line in both modes.

`--sample-source` / `SAMPLE_SOURCE`:

- `ldbws` (default): the LDBWS boards alone. Nothing Darwin-derived is read.
- `shadow`: a second task builds the Darwin station sample
  (`ds_store::darwin_samples`) every `POLL_INTERVAL_SECS` and compares it
  with `station_samples`. It only reads the database, so `line_status`, its
  history, the stats and pushes are unaffected. A cycle that fails or takes
  over 45 s is logged, counted and retried. A panic restarts the task after a
  minute and counts `panic`; either way, a stretch with no `ok` cycle is what
  an alert should watch.

Before enabling it, raise the aggregator's memory limit: it holds a second
set of samples, how much is not yet measured, and a memory kill takes the
live aggregator down with it.

Users' custom lines are user data and are left out of the comparison and the
logs, as are the stations polled only for them.

Lines are compared on the stations whose boards are fresh on both sides.
`aggregator_darwin_shadow_lines_disagreeing` is 0 after a cycle that compared
nothing (`stale_feed`, `error`, `timeout`, `panic`): it is not a sign of
agreement without `ok` cycles beside it.

Needs ds-core's index `darwin_calls_tiploc_ssd_ptd` (the schema gate waits
for its migration). Rollback: set `ldbws`.

## Metrics

All `distant_signal_`, registered at 0, without a line or station label.

| Metric | Type | Meaning |
|---|---|---|
| `aggregator_sample_source{mode}` | gauge | 1 for the running mode. |
| `aggregator_darwin_shadow_cycles_total{result}` | counter | `ok`, `error`, `timeout`, `panic`, `stale_feed` (no Darwin data from the last 3 minutes: nothing compared). |
| `aggregator_darwin_sample_query_seconds` | histogram | Reading and building the Darwin sample. |
| `aggregator_darwin_unmapped_sample_stations` | gauge | Sample stations with no TIPLOC (listed in the log when they change). |
| `aggregator_darwin_unresolved_destinations_total` | counter | Darwin rows whose destination has no CRS. |
| `aggregator_darwin_shadow_line_cycles_total` | counter | Lines compared, per cycle. |
| `aggregator_darwin_shadow_relevant_departures_total{source}` | counter | Departures the live filter rule keeps. |
| `aggregator_darwin_shadow_usable_cycles_total{source}` | counter | Line cycles with `min_sample_size` of them. |
| `aggregator_darwin_shadow_severity_disagreements_total{direction}` | counter | Line cycles whose inferred severity ranks differ: `darwin_worse` or `darwin_better` where both sides have `min_sample_size` departures, else `unusable`. |
| `aggregator_darwin_shadow_lines_disagreeing{direction}` | gauge | The same, last cycle. |
| `aggregator_darwin_shadow_suppressed_total{source,severity}` | counter | Reports `MIN_AFFECTED_TRAINS` holds back under each source. |
| `aggregator_darwin_shadow_affected_trains_delta` | histogram | Difference in affected trains per line. |
| `aggregator_darwin_station_rows_total{result}` | counter | Board rows `matched`, `ldbws_only`, `darwin_only`, `ldbws_departed` (unmatched, and due from 5 minutes ago to 1 minute ahead, so probably gone between the two readings), `ldbws_overdue` (unmatched and due longer ago than that) and `no_operator` (one side has no operator code). |
| `aggregator_darwin_suppressed_rows_total{result}` | counter | The `matched` and `darwin_only` rows whose Darwin location is suppressed from public display. Darwin still builds them; this decides whether it should. |
| `aggregator_darwin_deactivated_delayed_rows_total{result}` | counter | The `matched` and `darwin_only` "Delayed" rows of services Darwin has deactivated, which may be stale. |
| `aggregator_darwin_shadow_row_checks_total{check,result}` | counter | Matched rows: `cancelled` and `delayed` (`both`, `ldbws_only`, `darwin_only`, `neither`), `forecast` within 1 minute, `destination` and later `calls` (`agree`, `differ`), `platform`. |

Row counts compare each LDBWS board once, within 90 s of its poll. A board
with 10 rows (buses counted), or one the poller shortened (`truncated_to`),
says nothing about trains after its last row; the same for a full Darwin
board. Any other board holds its whole two hours. Beside a board shortened to
5, 2 or 1 rows the Darwin one is cut to match, for lines too. Delayed
means "Delayed" or 5 minutes or more. Disagreeing lines are logged when they
start and stop, and up to three differing rows a cycle.

## Not in the comparison

- Incidents, TRUST full coverage and the daily stats.
- Delay and cancellation reason text (Darwin gives a code at most).
- Darwin's destination is the timetabled one, also when the train is
  cancelled short of it. That LDBWS does the same is still to be confirmed
  on a captured row.
- A service's false destination and joins or splits: loops, run-ons and
  joined trains can show a different destination or calling list.
