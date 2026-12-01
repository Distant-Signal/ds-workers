# Line sample filtering (`SAMPLE_FILTER_MODE`)

The aggregator infers a line's live status from the LDBWS departure boards
of its `sample_stations` (`station_samples`). Which departures on those
boards count for the line is decided in `crates/aggregator/src/aggregation.rs`
(`belongs_under`) and `crates/aggregator/src/sample_filter.rs`. The same
set feeds the line's sample availability, its LDBWS-inferred severity and
its daily and half-hourly sample stats. Schedule membership (ds-core's
`line_membership`) never reads it, so no mode changes a line's population
or scopes.

## The rules

- **legacy** (today's rule): the departure's operator is one of the line's
  `operators` and, if the line has a `destination_crs_filter`, its final
  destination is in the filter. 12 lines can never show a live non-good
  status this way, and filtered lines keep a median 44% of their own trains.
- **touches**: everything legacy keeps, plus any departure of one of the
  line's operators whose known pattern touches one of the line's
  distinguishing stations. The known pattern is the board station, the
  destination and the later calling points on the board. The board has no
  origin yet. `headcode_prefixes` narrowing applies as before. It only ever
  adds departures.

A line's **distinguishing stations** are its exclusive stations plus the
exclusive stations of each line in its `trunk_for`. A station is exclusive
when no other line that shares one of the line's operators holds it,
counting `crs_aliases` on both sides. Operator-wide lines and the line's own
`trunk_for` lines are left out of that comparison. The sets are computed at
startup from the catalogue the aggregator loaded
(`sample_filter::distinguishing_stations`).

The touches rule applies only to catalogue lines that have a filter, are not
operator-wide (`category = "operator"`) and have at least one distinguishing
station. Every other line, and every custom line, keeps the legacy rule in
every mode. On the v0.18.6 catalogue, 6 filtered lines have no
distinguishing station: emr-nottingham-lincoln, gwr-main-line,
northern-yorkshire-coast, tpe-north-scarborough, wcml-north-wales and
wmr-shrewsbury-local.

## Modes

`--sample-filter-mode` / `SAMPLE_FILTER_MODE`:

| value | statuses and stats use | comparison recorded |
|---|---|---|
| `legacy` (default) | legacy | no |
| `shadow` | legacy | yes |
| `touches` | touches | yes |

Any other value fails startup. Each step is a config change, so it can be
reverted without a release.

## Bus and ferry rows

A board row with a `mode` (`StationDeparture.mode`: `bus`, `ferry`, or
`other` for a mode this build does not know) is a replacement bus or a
ferry, not a train. A train row carries no `mode`, and neither does any row
stored before the field existed. The line statistics are about trains: a
cancelled rail replacement bus, or a stream of on-time buses, would
otherwise move a line's delay and cancellation rates, its sample
availability, its inferred severity and its daily and half-hourly stats.

So the aggregator drops those rows from its in-memory copy of
`station_samples` right after loading it and dropping stale rows
(`aggregation::drop_non_train_departures`, called in `main.rs`). Every
reader of the samples (the status inference and the dedup rollup) is fed
from that one map, in every `SAMPLE_FILTER_MODE`, so legacy, shadow and
touches all see the same train-only boards, and with no moded rows nothing
changes. Nothing is deleted: the rows stay in `station_samples` for the api
to show, only the line statistics ignore them. A board with only bus or
ferry rows still counts as a polled row (sample availability
below threshold, not no coverage).

`distant_signal_aggregator_non_train_rows_excluded_total{mode}` (counter,
`mode` = `bus`, `ferry` or `other`, registered at 0 at startup) counts the
rows dropped. A row is counted every cycle it is on a board, so it is rows
seen per cycle, not distinct services.

## Minimum affected trains (`MIN_AFFECTED_TRAINS`)

On a line with only three to five trains on its boards, one late or
cancelled train moves the rates past a threshold (1 of 3 delayed is 33%).
`classify` works on rates, with `min_sample_size` (3) as the only size
guard, so a single train could read as Minor Delays, Severe Delays or
Reduced Service. A line's board-inferred status now also needs at least
`MIN_AFFECTED_TRAINS` affected trains (default 2). With fewer, the status
stays Good Service: with one affected train that is all the rest of the
sample supports. `1` restores the rate-only rule.

An affected train is a cancelled one, or a delayed one (at or past the
severity delay threshold), or one skipping a stop on the line, as the rates
count them. Cancelled trains are never also delayed or skipping; a late
train that also skips a stop is one train, so the count is cancelled plus
the larger of delayed and skipping (the fewest trains the stats can
mean).

It applies to the board-inferred path only (`infer_from_samples`, and the
live stats that may escalate an incident's status), identically under
`legacy`, `shadow` and `touches`: the rule sees the rows left after the
mode's filter, and the shadow comparison's `rule_outcome` for both rules
goes through the same gate. Incident, Knowledgebase and TRUST based
statuses (including full-coverage stats) are unchanged. A suppressed report
still attaches its sample stats.

`distant_signal_aggregator_single_train_reports_suppressed_total{severity}`
(counter, `severity` = `part_suspended`, `reduced_service`, `severe_delays`
or `minor_delays`, registered at 0 at startup) counts the reports the rule
held back: the severity the rates alone would have given. It counts line
evaluations per cycle, like the other counters here. The startup log line
`sample filter` carries `min_affected_trains`.

Deploy: the aggregator reads the env var `MIN_AFFECTED_TRAINS`. The
ds-deploy chart needs an `aggregator.minAffectedTrains` value (integer,
default 2) rendered into that env var in the aggregator Deployment; until
it is added the binary's default of 2 applies.

## Metrics

The comparison covers only the lines the touches rule applies to (on every
other line the two rules are the same). All series carry the
`distant_signal_` prefix and are registered at 0 at startup. None is
labelled by line.

| metric | type | meaning |
|---|---|---|
| `aggregator_sample_filter_mode{mode}` | gauge | 1 for the running mode (`legacy`, `shadow`, `touches`), 0 for the others. |
| `aggregator_sample_filter_touch_lines` | gauge | Lines the touches rule applies to. |
| `aggregator_sample_filter_line_cycles_total` | counter | Line evaluations compared: one per covered line per cycle. |
| `aggregator_sample_filter_relevant_departures_total{rule}` | counter | Relevant departures pooled over the sample stations, summed over the covered lines, under `rule` = `legacy` or `touches`. |
| `aggregator_sample_filter_usable_cycles_total{rule}` | counter | Line evaluations whose relevant departures reach `min_sample_size` (sample availability `available`), under each rule. |
| `aggregator_sample_filter_severity_disagreements_total{direction}` | counter | Line evaluations whose LDBWS-inferred severity differs between the rules: `new_worse` (touches worse than legacy) or `new_better`. Compared by `severity_rank`. |
| `aggregator_sample_filter_lines_disagreeing{direction}` | gauge | Lines disagreeing in the last cycle, by direction. |

The inferred severity compared is what the line would show with no
incident (`infer_from_samples`). A line that has an incident in effect shows
the incident's status, which the live stats can only escalate.

The aggregator also logs, at info, when a line's inferred severities start
to differ (`sample filter: the touches rule's inferred severity differs
from the legacy rule's`, with `line`, `direction`, both severities and both
relevant counts) and when they agree again. That is how to find which
lines a counter moved for.

## Reading a week of shadow data

Run `shadow` for 7 days, including a weekend and a disruption day.

- Coverage gain:
  `increase(distant_signal_aggregator_sample_filter_usable_cycles_total[7d])`
  by `rule`, divided by `increase(..._line_cycles_total[7d])`. That is the
  share of line-minutes with usable inference under each rule. The
  research's simulation (Wed 25 Nov) predicts the touches rule well above
  legacy (mean usable share on filtered lines 0.61 to about 0.75).
- Volume: the ratio of `relevant_departures_total{rule="touches"}` to
  `{rule="legacy"}`. The research measured a median of 2.25x on changed
  lines. A ratio below 1 is a bug: the rule only adds.
- Disagreements: `increase(..._severity_disagreements_total[7d])` by
  `direction`. `new_worse` is expected (lines that showed "Good service" by
  construction start showing delays). Take the line ids from the log lines
  and spot-check them against Knowledgebase incidents and the TRUST-inferred
  status for the same time. `new_better` should be rare. It means extra
  on-time trains diluted a legacy-inferred disruption: check those lines
  especially.
- Then switch to `touches`. The comparison keeps running, so the same
  queries keep working after the switch.
