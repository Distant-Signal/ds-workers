//! `SAMPLE_SOURCE=shadow` (docs/darwin-shadow.md): the Darwin-derived
//! station sample (`ds_store::darwin_samples`) built beside the LDBWS one
//! and compared with it. It only reads the database and records metrics and
//! logs: LDBWS still decides every line, on its own task, so nothing here
//! reaches `line_status`, the stats or a user.
//!
//! Each cycle compares two things:
//!
//! - **Lines**: what each line's board rules infer from the LDBWS sample and
//!   from the Darwin one.
//! - **Rows**: each LDBWS board just polled against the Darwin board built
//!   now, train by train. Only boards polled in the last
//!   [`MAX_BOARD_AGE_SECONDS`] and not compared before, so both feeds are
//!   read at about the same moment.
//!
//! Users' custom lines are user data: they are never loaded here, so they
//! are in neither the comparison nor the logs.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant};

use chrono::{DateTime, Timelike, Utc};
use common::{Defaults, LineDefinition, Severity, StationDeparture, StationSample, severity_rank};
use ds_runtime::metrics::metric_name;
use ds_store::darwin_samples::{
    CrsCanon, DarwinReference, DarwinSampleOpts, darwin_station_samples,
};
use sqlx::PgPool;

use crate::aggregation::{self, RuleDetail};
use crate::sample_filter::{SampleRelevance, SampleRule};

/// `SAMPLE_SOURCE`: where the board-inferred status comes from. `ldbws` is
/// the only source that decides anything.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, clap::ValueEnum)]
pub(crate) enum SampleSource {
    /// The LDBWS departure boards alone.
    #[default]
    Ldbws,
    /// LDBWS decides; the Darwin sample is built and compared.
    Shadow,
}

/// The oldest LDBWS board compared row by row with the Darwin one.
pub(crate) const MAX_BOARD_AGE_SECONDS: i64 = 90;
/// How long one shadow cycle may take.
const CYCLE_TIMEOUT: Duration = Duration::from_secs(45);
/// How often the station and TIPLOC tables are re-read.
const REFERENCE_TTL: Duration = Duration::from_mins(5);
/// Differing rows logged per cycle.
const MAX_LOGGED_DIFFERENCES: usize = 3;
/// An LDBWS board's size (`numRows`): with that many rows it was cut there.
/// The Darwin board's too (`DarwinSampleOpts::rows`).
const BOARD_ROWS: usize = 10;
/// How far ahead of its poll a board reaches.
const BOARD_WINDOW_MINUTES: i64 = 120;
/// A Darwin row this close to the far end of the window is not held against
/// a board polled a little earlier.
const WINDOW_EDGE_MINUTES: i64 = 2;
/// An unmatched LDBWS row expected by this many minutes from now has left
/// between the two readings.
const DEPARTED_WITHIN_MINUTES: i64 = 1;
/// How long ago an unmatched LDBWS row may have been expected and still be
/// taken to have left between the two readings.
const DEPARTED_WITHIN_PAST_MINUTES: i64 = 5;
/// The oldest Darwin feed compared with anything.
const MAX_FEED_AGE_SECONDS: i64 = 180;
/// The pause before a panicked shadow task is started again.
const RESTART_DELAY: Duration = Duration::from_mins(1);
/// Delay minutes from which a row counts as delayed (the comparison's own
/// class, the default `delay_threshold_minutes`).
const DELAYED_MINUTES: i32 = 5;

const ROW_RESULTS: [&str; 6] = [
    "matched",
    "ldbws_only",
    "darwin_only",
    "ldbws_departed",
    "ldbws_overdue",
    "no_operator",
];
/// How a line's two severities differ; `unusable` when either side has too
/// few departures to judge.
const DISAGREEMENTS: [&str; 3] = ["darwin_worse", "darwin_better", "unusable"];
const AGREEMENT: [&str; 2] = ["agree", "differ"];
const CLASSES: [&str; 4] = ["both", "ldbws_only", "darwin_only", "neither"];
const PLATFORM: [&str; 4] = ["agree", "differ", "ldbws_only", "darwin_only"];
const FLAGGED_RESULTS: [&str; 2] = ["matched", "darwin_only"];
/// Every `(check, results)` of `aggregator_darwin_shadow_row_checks_total`.
const CHECKS: [(&str, &[&str]); 6] = [
    ("cancelled", &CLASSES),
    ("delayed", &CLASSES),
    ("forecast", &AGREEMENT),
    ("destination", &AGREEMENT),
    ("calls", &AGREEMENT),
    ("platform", &PLATFORM),
];
const CYCLE_RESULTS: [&str; 5] = ["ok", "error", "timeout", "stale_feed", "panic"];

/// Darwin's `(station, service_id)` rows counted apart as well, for the
/// shadow data to decide whether the builder should keep them.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Flagged<'a> {
    /// Rows at a location suppressed from public display.
    pub suppressed: &'a HashSet<(String, String)>,
    /// "Delayed" rows of deactivated services.
    pub deactivated_delayed: &'a HashSet<(String, String)>,
}

/// Row-by-row counts, summed over the boards compared in one cycle.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct RowTally {
    pub rows: BTreeMap<&'static str, u64>,
    /// The `matched` and `darwin_only` rows whose Darwin location is
    /// suppressed from public display.
    pub suppressed: BTreeMap<&'static str, u64>,
    /// The same for "Delayed" rows of deactivated services (possibly stale).
    pub deactivated_delayed: BTreeMap<&'static str, u64>,
    pub checks: BTreeMap<(&'static str, &'static str), u64>,
    /// The first few rows whose destination or later calls differ, for the
    /// log.
    pub differences: Vec<String>,
}

impl RowTally {
    fn row(&mut self, result: &'static str) {
        *self.rows.entry(result).or_default() += 1;
    }

    fn flagged_row(&mut self, flagged: Flagged<'_>, row: &(String, String), result: &'static str) {
        if flagged.suppressed.contains(row) {
            *self.suppressed.entry(result).or_default() += 1;
        }
        if flagged.deactivated_delayed.contains(row) {
            *self.deactivated_delayed.entry(result).or_default() += 1;
        }
    }

    fn check(&mut self, check: &'static str, result: &'static str) {
        *self.checks.entry((check, result)).or_default() += 1;
    }

    fn differ(&mut self, what: impl FnOnce() -> String) {
        if self.differences.len() < MAX_LOGGED_DIFFERENCES {
            self.differences.push(what());
        }
    }

    fn record_metrics(&self) {
        for result in ROW_RESULTS {
            metrics::counter!(
                metric_name("aggregator_darwin_station_rows_total"),
                "result" => result
            )
            .increment(self.rows.get(result).copied().unwrap_or(0));
        }
        for result in FLAGGED_RESULTS {
            metrics::counter!(
                metric_name("aggregator_darwin_suppressed_rows_total"),
                "result" => result
            )
            .increment(self.suppressed.get(result).copied().unwrap_or(0));
            metrics::counter!(
                metric_name("aggregator_darwin_deactivated_delayed_rows_total"),
                "result" => result
            )
            .increment(self.deactivated_delayed.get(result).copied().unwrap_or(0));
        }
        for (check, results) in CHECKS {
            for &result in results {
                metrics::counter!(
                    metric_name("aggregator_darwin_shadow_row_checks_total"),
                    "check" => check,
                    "result" => result
                )
                .increment(self.checks.get(&(check, result)).copied().unwrap_or(0));
            }
        }
    }
}

fn class(ldbws: bool, darwin: bool) -> &'static str {
    match (ldbws, darwin) {
        (true, true) => "both",
        (true, false) => "ldbws_only",
        (false, true) => "darwin_only",
        (false, false) => "neither",
    }
}

fn agreement(agrees: bool) -> &'static str {
    if agrees { "agree" } else { "differ" }
}

fn clock_minute(hhmm: &str) -> Option<i64> {
    let (h, m) = hhmm.split_once(':')?;
    Some(h.parse::<i64>().ok()? * 60 + m.get(..2)?.parse::<i64>().ok()?)
}

/// `to - from` on the clock, in `-720..720`.
fn clock_diff(from: i64, to: i64) -> i64 {
    (to - from + 720).rem_euclid(1440) - 720
}

/// The expected departure a row gives: its own time, or the booked one when
/// "On time". `None` for "Delayed" and "Cancelled".
fn expected(dep: &StationDeparture) -> Option<i64> {
    if dep.estimated == "On time" {
        clock_minute(&dep.scheduled)
    } else {
        clock_minute(&dep.estimated)
    }
}

fn delayed(dep: &StationDeparture) -> bool {
    dep.estimated == "Delayed" || dep.delay_minutes >= DELAYED_MINUTES
}

fn calls(dep: &StationDeparture, canon: &CrsCanon) -> BTreeSet<String> {
    dep.calling_points
        .iter()
        .map(|c| canon.canonical(&c.crs))
        .collect()
}

fn platform(dep: &StationDeparture) -> Option<&str> {
    dep.platform
        .as_deref()
        .map(str::trim)
        .filter(|p| !p.is_empty())
}

fn compare_pair(
    crs: &str,
    ldbws: &StationDeparture,
    darwin: &StationDeparture,
    canon: &CrsCanon,
    tally: &mut RowTally,
) {
    tally.row("matched");
    tally.check("cancelled", class(ldbws.is_cancelled, darwin.is_cancelled));
    if !ldbws.is_cancelled && !darwin.is_cancelled {
        if let (Some(l), Some(d)) = (expected(ldbws), expected(darwin)) {
            tally.check("forecast", agreement(clock_diff(l, d).abs() <= 1));
        }
        tally.check("delayed", class(delayed(ldbws), delayed(darwin)));
        match (platform(ldbws), platform(darwin)) {
            (Some(l), Some(d)) => {
                tally.check("platform", agreement(l.eq_ignore_ascii_case(d)));
            }
            (Some(_), None) => tally.check("platform", "ldbws_only"),
            (None, Some(_)) => tally.check("platform", "darwin_only"),
            (None, None) => {}
        }
    }
    let (l_dest, d_dest) = (
        canon.canonical(&ldbws.destination_crs),
        canon.canonical(&darwin.destination_crs),
    );
    tally.check("destination", agreement(l_dest == d_dest));
    if l_dest != d_dest {
        tally.differ(|| {
            format!(
                "{crs} {} {}: destination LDBWS {l_dest}, Darwin {d_dest} ({})",
                ldbws.scheduled, ldbws.operator, darwin.service_id
            )
        });
    }
    let (l_calls, d_calls) = (calls(ldbws, canon), calls(darwin, canon));
    if !l_calls.is_empty() && !d_calls.is_empty() {
        tally.check("calls", agreement(l_calls == d_calls));
        if l_calls != d_calls {
            tally.differ(|| {
                format!(
                    "{crs} {} {}: later calls LDBWS only {:?}, Darwin only {:?} ({})",
                    ldbws.scheduled,
                    ldbws.operator,
                    l_calls.difference(&d_calls).collect::<Vec<_>>(),
                    d_calls.difference(&l_calls).collect::<Vec<_>>(),
                    darwin.service_id
                )
            });
        }
    }
}

/// The London minute of the day at `at`.
fn london_minute(at: DateTime<Utc>) -> i64 {
    let at = common::zone::london_naive(at);
    i64::from(at.hour() * 60 + at.minute())
}

/// How many minutes after `from` (a minute of the day) `dep` is booked.
fn booked_after(from: i64, dep: &StationDeparture) -> Option<i64> {
    clock_minute(&dep.scheduled).map(|m| clock_diff(from, m))
}

/// For a board cut at its size, how long after `from` its last row is booked:
/// later trains may be missing from it. `None` for a board holding every
/// departure in its window. Counts every row, buses included.
fn cut_after(board: &StationSample, from: i64) -> Option<i64> {
    if board.truncated_to.is_none() && board.departures.len() < BOARD_ROWS {
        return None;
    }
    board
        .departures
        .iter()
        .filter_map(|dep| booked_after(from, dep))
        .max()
}

/// The result for an unmatched LDBWS row whose time (expected, else booked)
/// is not ahead of `now` (a minute of the day): `ldbws_departed` if it left
/// around the two readings, `ldbws_overdue` if it was due long before. `None`
/// for a later row, and for a "Delayed" one, which has no time to judge by.
fn gone(dep: &StationDeparture, now: i64) -> Option<&'static str> {
    if dep.estimated == "Delayed" {
        return None;
    }
    let at = expected(dep).or_else(|| clock_minute(&dep.scheduled))?;
    let ahead = clock_diff(now, at);
    if ahead > DEPARTED_WITHIN_MINUTES {
        None
    } else if ahead >= -DEPARTED_WITHIN_PAST_MINUTES {
        Some("ldbws_departed")
    } else {
        Some("ldbws_overdue")
    }
}

/// Pairs one station's two boards train by train (booked time and operator,
/// the same destination first, each row once) and adds what differs to
/// `tally`. Both boards as read, buses included; those rows are not compared.
///
/// An unmatched row is not held against the other board when it is booked at
/// or after that board's last row and the board is cut there. A row without
/// an operator code is counted apart, once, and an LDBWS row due by `now` as
/// `ldbws_departed` or `ldbws_overdue` ([`gone`]). `flagged` rows are counted
/// apart too.
pub(crate) fn compare_board(
    ldbws: &StationSample,
    darwin: &StationSample,
    canon: &CrsCanon,
    flagged: Flagged<'_>,
    now: DateTime<Utc>,
    tally: &mut RowTally,
) {
    let polled = london_minute(ldbws.polled_at);
    let ldbws_cut = cut_after(ldbws, polled);
    let darwin_cut = cut_after(darwin, polled);
    let trains = |board: &'_ StationSample| -> Vec<StationDeparture> {
        board
            .departures
            .iter()
            .filter(|dep| dep.mode.is_none())
            .cloned()
            .collect()
    };
    let (ours, theirs) = (trains(ldbws), trains(darwin));
    let mut taken = vec![false; theirs.len()];
    let mut pairs: Vec<Option<usize>> = vec![None; ours.len()];
    // Exact operator and destination, then exact operator, then a row whose
    // operator one side does not know.
    for (same_destination, same_operator) in [(true, true), (false, true), (true, false)] {
        for (row, pair) in ours.iter().zip(&mut pairs) {
            if pair.is_some() {
                continue;
            }
            let found = theirs.iter().enumerate().position(|(i, d)| {
                let operator = if same_operator {
                    d.operator == row.operator
                } else {
                    d.operator.is_empty() || row.operator.is_empty()
                };
                !taken[i]
                    && d.scheduled == row.scheduled
                    && operator
                    && (!same_destination
                        || canon.canonical(&d.destination_crs)
                            == canon.canonical(&row.destination_crs))
            });
            if let Some(i) = found {
                taken[i] = true;
                *pair = Some(i);
            }
        }
    }
    let now = london_minute(now);
    for (row, pair) in ours.iter().zip(&pairs) {
        match pair {
            Some(i) if theirs[*i].operator == row.operator => {
                let found = &theirs[*i];
                let key = (darwin.crs.clone(), found.service_id.clone());
                tally.flagged_row(flagged, &key, "matched");
                compare_pair(&ldbws.crs, row, found, canon, tally);
            }
            Some(_) => tally.row("no_operator"),
            None if row.operator.is_empty() => tally.row("no_operator"),
            None => {
                let beyond = darwin_cut
                    .is_some_and(|cut| booked_after(polled, row).is_some_and(|at| at >= cut));
                if let Some(result) = gone(row, now) {
                    tally.row(result);
                } else if !beyond {
                    tally.row("ldbws_only");
                }
            }
        }
    }
    for (dep, _) in theirs.iter().zip(&taken).filter(|(_, taken)| !**taken) {
        let within = booked_after(polled, dep).is_some_and(|at| match ldbws_cut {
            Some(cut) => at < cut,
            None => at <= BOARD_WINDOW_MINUTES - WINDOW_EDGE_MINUTES,
        });
        if !within {
            continue;
        }
        if dep.operator.is_empty() {
            tally.row("no_operator");
        } else {
            tally.row("darwin_only");
            let key = (darwin.crs.clone(), dep.service_id.clone());
            tally.flagged_row(flagged, &key, "darwin_only");
        }
    }
}

/// Cuts each Darwin board to the size of an LDBWS board the poller had to
/// shorten (`truncated_to`: 5, 2 or 1 rows), so like is compared with like.
fn cut_to_match(
    ldbws: &HashMap<String, StationSample>,
    darwin: &mut HashMap<String, StationSample>,
) {
    for (crs, board) in ldbws {
        if let (Some(rows), Some(other)) = (board.truncated_to, darwin.get_mut(crs)) {
            other.departures.truncate(usize::from(rows));
            other.truncated_to = Some(rows);
        }
    }
}

/// The boards compared row by row: each LDBWS board polled in the last
/// [`MAX_BOARD_AGE_SECONDS`] and not compared before.
fn compare_boards(
    ldbws: &HashMap<String, StationSample>,
    darwin: &HashMap<String, StationSample>,
    compared: &mut HashMap<String, DateTime<Utc>>,
    canon: &CrsCanon,
    flagged: Flagged<'_>,
    now: DateTime<Utc>,
) -> RowTally {
    let mut rows = RowTally::default();
    for (crs, board) in ldbws {
        if (now - board.polled_at).num_seconds() > MAX_BOARD_AGE_SECONDS
            || compared.get(crs) == Some(&board.polled_at)
        {
            continue;
        }
        let Some(other) = darwin.get(crs) else {
            continue;
        };
        compared.insert(crs.clone(), board.polled_at);
        compare_board(board, other, canon, flagged, now, &mut rows);
    }
    rows
}

/// One line whose two sources infer severities of different rank.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SourceDisagreement {
    /// One of [`DISAGREEMENTS`].
    pub direction: &'static str,
    pub ldbws: RuleDetail,
    pub darwin: RuleDetail,
}

/// One cycle's line comparison.
#[derive(Debug, Default)]
pub(crate) struct LineTally {
    pub line_cycles: u64,
    /// `[ldbws, darwin]`.
    pub relevant: [u64; 2],
    pub usable: [u64; 2],
    pub suppressed: BTreeMap<(usize, &'static str), u64>,
    pub affected_deltas: Vec<usize>,
    pub disagreements: BTreeMap<String, SourceDisagreement>,
}

const SOURCES: [&str; 2] = ["ldbws", "darwin"];

/// What the live rule infers for each line from each sample.
pub(crate) fn compare_lines(
    lines: &HashMap<String, LineDefinition>,
    ldbws: &HashMap<String, StationSample>,
    darwin: &HashMap<String, StationSample>,
    defaults: &Defaults,
    rule: SampleRule<'_>,
    min_affected: usize,
) -> LineTally {
    let mut tally = LineTally::default();
    for (id, line) in lines
        .iter()
        .filter(|(_, l)| !l.sample_stations.is_empty() && l.category != "custom")
    {
        let [l, d] = [ldbws, darwin]
            .map(|samples| aggregation::rule_detail(line, samples, defaults, rule, min_affected));
        tally.line_cycles += 1;
        for (source, detail) in [l, d].iter().enumerate() {
            tally.relevant[source] += detail.outcome.relevant as u64;
            tally.usable[source] += u64::from(detail.outcome.usable);
            if let Some(severity) = detail.held_back {
                let label = aggregation::SuppressedReports::label(severity);
                *tally.suppressed.entry((source, label)).or_default() += 1;
            }
        }
        tally.affected_deltas.push(l.affected.abs_diff(d.affected));
        let direction =
            match severity_rank(d.outcome.severity).cmp(&severity_rank(l.outcome.severity)) {
                std::cmp::Ordering::Equal => continue,
                _ if !(l.outcome.usable && d.outcome.usable) => "unusable",
                std::cmp::Ordering::Greater => "darwin_worse",
                std::cmp::Ordering::Less => "darwin_better",
            };
        tally.disagreements.insert(
            id.clone(),
            SourceDisagreement {
                direction,
                ldbws: l,
                darwin: d,
            },
        );
    }
    tally
}

impl LineTally {
    #[expect(
        clippy::cast_precision_loss,
        reason = "line and train counts stay far below 2^52"
    )]
    fn record_metrics(&self) {
        metrics::counter!(metric_name("aggregator_darwin_shadow_line_cycles_total"))
            .increment(self.line_cycles);
        for (source, name) in SOURCES.into_iter().enumerate() {
            metrics::counter!(
                metric_name("aggregator_darwin_shadow_relevant_departures_total"),
                "source" => name
            )
            .increment(self.relevant[source]);
            metrics::counter!(
                metric_name("aggregator_darwin_shadow_usable_cycles_total"),
                "source" => name
            )
            .increment(self.usable[source]);
            for severity in [
                Severity::PartSuspended,
                Severity::ReducedService,
                Severity::SevereDelays,
                Severity::MinorDelays,
            ] {
                let label = aggregation::SuppressedReports::label(severity);
                metrics::counter!(
                    metric_name("aggregator_darwin_shadow_suppressed_total"),
                    "source" => name,
                    "severity" => label
                )
                .increment(self.suppressed.get(&(source, label)).copied().unwrap_or(0));
            }
        }
        let affected = metrics::histogram!(metric_name(
            "aggregator_darwin_shadow_affected_trains_delta"
        ));
        for &delta in &self.affected_deltas {
            affected.record(delta as f64);
        }
        for direction in DISAGREEMENTS {
            let n = self
                .disagreements
                .values()
                .filter(|d| d.direction == direction)
                .count();
            metrics::counter!(
                metric_name("aggregator_darwin_shadow_severity_disagreements_total"),
                "direction" => direction
            )
            .increment(n as u64);
            disagreeing_gauge(direction, n);
        }
    }
}

/// One cycle's comparison of the boards as read: lines on the stations whose
/// boards are fresh on both sides, rows on the newly polled LDBWS boards.
/// `darwin` must be fresh ([`feed_is_fresh`]).
#[expect(
    clippy::too_many_arguments,
    reason = "everything one cycle has read, passed once"
)]
fn compare(
    lines: &HashMap<String, LineDefinition>,
    ldbws: &HashMap<String, StationSample>,
    mut darwin: HashMap<String, StationSample>,
    defaults: &Defaults,
    relevance: &SampleRelevance,
    compared: &mut HashMap<String, DateTime<Utc>>,
    canon: &CrsCanon,
    flagged: Flagged<'_>,
    now: DateTime<Utc>,
) -> (LineTally, RowTally) {
    cut_to_match(ldbws, &mut darwin);
    let rows = compare_boards(ldbws, &darwin, compared, canon, flagged, now);
    let mut live_ldbws = ldbws.clone();
    live_view(&mut live_ldbws, now);
    live_view(&mut darwin, now);
    live_ldbws.retain(|crs, _| darwin.contains_key(crs));
    darwin.retain(|crs, _| live_ldbws.contains_key(crs));
    let tally = compare_lines(
        lines,
        &live_ldbws,
        &darwin,
        defaults,
        relevance.status_rule(),
        relevance.min_affected_trains(),
    );
    (tally, rows)
}

/// What a shadow cycle keeps for the next.
#[derive(Debug, Default)]
struct State {
    reference: Option<(Instant, DarwinReference)>,
    /// Each station's LDBWS `polled_at` last compared row by row.
    compared: HashMap<String, DateTime<Utc>>,
    /// The lines disagreeing last cycle, logged when that starts and ends.
    disagreeing: BTreeMap<String, &'static str>,
    unmapped: Vec<String>,
    /// The sampled stations whose LDBWS board would not parse last cycle.
    unreadable: Vec<String>,
}

impl State {
    fn log_disagreements(&mut self, tally: &LineTally) {
        for (id, d) in &tally.disagreements {
            if self.disagreeing.get(id) != Some(&d.direction) {
                tracing::info!(
                    line = %id,
                    direction = d.direction,
                    ldbws_severity = ?d.ldbws.outcome.severity,
                    darwin_severity = ?d.darwin.outcome.severity,
                    ldbws_relevant = d.ldbws.outcome.relevant,
                    darwin_relevant = d.darwin.outcome.relevant,
                    ldbws_affected = d.ldbws.affected,
                    darwin_affected = d.darwin.affected,
                    "darwin shadow: inferred severity disagrees with LDBWS"
                );
            }
        }
        for id in self.disagreeing.keys() {
            if !tally.disagreements.contains_key(id) {
                tracing::info!(
                    line = %id,
                    "darwin shadow: inferred severity agrees with LDBWS again"
                );
            }
        }
        self.disagreeing = tally
            .disagreements
            .iter()
            .map(|(id, d)| (id.clone(), d.direction))
            .collect();
    }
}

/// Registers every series at 0, so `increase()` sees each first increment.
pub(crate) fn init_metrics(source: SampleSource) {
    for (mode, name) in [
        (SampleSource::Ldbws, "ldbws"),
        (SampleSource::Shadow, "shadow"),
    ] {
        metrics::gauge!(metric_name("aggregator_sample_source"), "mode" => name)
            .set(if mode == source { 1.0 } else { 0.0 });
    }
    if source != SampleSource::Shadow {
        return;
    }
    RowTally::default().record_metrics();
    LineTally::default().record_metrics();
    for result in CYCLE_RESULTS {
        count_cycle(result, 0);
    }
}

fn disagreeing_gauge(direction: &'static str, lines: usize) {
    #[expect(
        clippy::cast_precision_loss,
        reason = "line counts stay far below 2^52"
    )]
    metrics::gauge!(
        metric_name("aggregator_darwin_shadow_lines_disagreeing"),
        "direction" => direction
    )
    .set(lines as f64);
}

/// Counts one finished cycle. A cycle that compared nothing leaves no line
/// disagreeing, rather than the last comparison's figures.
fn finish_cycle(result: &'static str) {
    count_cycle(result, 1);
    if result != "ok" {
        for direction in DISAGREEMENTS {
            disagreeing_gauge(direction, 0);
        }
    }
}

fn count_cycle(result: &'static str, n: u64) {
    metrics::counter!(
        metric_name("aggregator_darwin_shadow_cycles_total"),
        "result" => result
    )
    .increment(n);
}

/// Drops what the live path drops before it reads a sample: stale boards
/// and bus and ferry rows.
fn live_view(samples: &mut HashMap<String, StationSample>, now: DateTime<Utc>) {
    let cutoff = now - chrono::Duration::minutes(aggregation::MAX_SAMPLE_AGE_MINUTES);
    samples.retain(|_, sample| sample.polled_at >= cutoff);
    for sample in samples.values_mut() {
        sample.departures.retain(|dep| dep.mode.is_none());
    }
}

/// The `station_samples` rows of `stations` alone, with `truncated_to`,
/// which the live loader does not read. The table also holds stations polled
/// only for users' custom lines: those are never read. Returns the boards and,
/// sorted, the stations whose row would not parse.
async fn load_boards(
    pool: &PgPool,
    stations: &[String],
) -> anyhow::Result<(HashMap<String, StationSample>, Vec<String>)> {
    let rows: Vec<(String, DateTime<Utc>, serde_json::Value, Option<i16>)> = sqlx::query_as(
        "SELECT crs::text, polled_at, departures, truncated_to FROM station_samples \
         WHERE crs::text = ANY($1)",
    )
    .bind(stations)
    .fetch_all(pool)
    .await?;
    let mut boards = HashMap::new();
    let mut unreadable = Vec::new();
    for (crs, polled_at, departures, truncated_to) in rows {
        let Ok(departures) = serde_json::from_value(departures) else {
            unreadable.push(crs);
            continue;
        };
        let board = StationSample {
            crs: crs.clone(),
            polled_at,
            departures,
            truncated_to: truncated_to.and_then(|n| u16::try_from(n).ok()),
        };
        boards.insert(crs, board);
    }
    unreadable.sort();
    Ok((boards, unreadable))
}

/// Whether the Darwin sample (stamped with its feed's freshness) is recent
/// enough to compare.
fn feed_is_fresh(darwin: &HashMap<String, StationSample>, now: DateTime<Utc>) -> bool {
    darwin
        .values()
        .next()
        .is_some_and(|board| (now - board.polled_at).num_seconds() <= MAX_FEED_AGE_SECONDS)
}

/// One cycle. `None`: the Darwin feed is stale or absent, so nothing was
/// compared. `static_lines` is the catalogue alone (see the module docs).
#[expect(
    clippy::cast_precision_loss,
    reason = "station counts stay far below 2^52"
)]
async fn cycle(
    pool: &PgPool,
    static_lines: &HashMap<String, LineDefinition>,
    defaults: &Defaults,
    relevance: &SampleRelevance,
    state: &mut State,
) -> anyhow::Result<Option<(LineTally, RowTally)>> {
    if state
        .reference
        .as_ref()
        .is_none_or(|(loaded, _)| loaded.elapsed() >= REFERENCE_TTL)
    {
        let aliases = static_lines.values().flat_map(|l| l.crs_aliases.iter());
        let reference = DarwinReference::load(pool, aliases).await?;
        state.reference = Some((Instant::now(), reference));
    }
    let Some((_, reference)) = &state.reference else {
        anyhow::bail!("no Darwin reference");
    };
    let stations = aggregation::sampled_stations(static_lines);
    let (ldbws, unreadable) = load_boards(pool, &stations).await?;
    if unreadable != state.unreadable {
        tracing::warn!(stations = ?unreadable, "darwin shadow: unreadable station samples");
        state.unreadable = unreadable;
    }
    let now = Utc::now();
    let started = Instant::now();
    let built = darwin_station_samples(
        pool,
        reference,
        &stations,
        &DarwinSampleOpts::default(),
        now,
    )
    .await?;
    metrics::histogram!(metric_name("aggregator_darwin_sample_query_seconds"))
        .record(started.elapsed().as_secs_f64());
    metrics::gauge!(metric_name("aggregator_darwin_unmapped_sample_stations"))
        .set(built.unmapped.len() as f64);
    metrics::counter!(metric_name(
        "aggregator_darwin_unresolved_destinations_total"
    ))
    .increment(built.unresolved_destinations);
    if built.unmapped != state.unmapped {
        tracing::info!(stations = ?built.unmapped, "darwin shadow: sample stations with no TIPLOC");
        state.unmapped.clone_from(&built.unmapped);
    }
    if !feed_is_fresh(&built.samples, now) {
        return Ok(None);
    }
    let flagged = Flagged {
        suppressed: &built.suppressed_rows,
        deactivated_delayed: &built.deactivated_delayed_rows,
    };
    let (tally, rows) = compare(
        static_lines,
        &ldbws,
        built.samples,
        defaults,
        relevance,
        &mut state.compared,
        reference.canon(),
        flagged,
        now,
    );
    tally.record_metrics();
    rows.record_metrics();
    for difference in &rows.differences {
        tracing::info!(difference = %difference, "darwin shadow: a row differs");
    }
    state.log_disagreements(&tally);
    Ok(Some((tally, rows)))
}

/// Runs one cycle within `limit` and names how it ended.
async fn timed<T>(
    run: impl Future<Output = anyhow::Result<Option<T>>>,
    limit: Duration,
) -> &'static str {
    match tokio::time::timeout(limit, run).await {
        Ok(Ok(Some(_))) => "ok",
        Ok(Ok(None)) => "stale_feed",
        Ok(Err(err)) => {
            tracing::warn!(error = format!("{err:#}"), "darwin shadow cycle failed");
            "error"
        }
        Err(_) => {
            tracing::warn!(timeout = ?limit, "darwin shadow cycle timed out");
            "timeout"
        }
    }
}

/// Runs `start`'s task, and again [`RESTART_DELAY`] after each time it panics
/// (counted as a `panic` cycle). Returns when the task ends any other way.
async fn supervise<F, Fut>(mut start: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = ()> + Send + 'static,
{
    loop {
        match tokio::spawn(start()).await {
            Err(err) if err.is_panic() => {
                tracing::error!(
                    error = %err,
                    delay = ?RESTART_DELAY,
                    "darwin shadow task panicked; restarting"
                );
                finish_cycle("panic");
                tokio::time::sleep(RESTART_DELAY).await;
            }
            _ => return,
        }
    }
}

/// The shadow task: a cycle every `period`, for the life of the process. A
/// failed or slow cycle is logged, counted and retried next time; a panic
/// restarts the task after [`RESTART_DELAY`].
pub(crate) async fn shadow_loop(
    pool: PgPool,
    static_lines: HashMap<String, LineDefinition>,
    defaults: Defaults,
    relevance: SampleRelevance,
    period: Duration,
) {
    let shared = std::sync::Arc::new((static_lines, defaults, relevance));
    supervise(move || {
        let (pool, shared) = (pool.clone(), shared.clone());
        async move {
            let (static_lines, defaults, relevance) = &*shared;
            let mut interval = tokio::time::interval(period);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            let mut state = State::default();
            loop {
                interval.tick().await;
                let run = cycle(&pool, static_lines, defaults, relevance, &mut state);
                finish_cycle(timed(run, CYCLE_TIMEOUT).await);
            }
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use common::{BoardCallingPoint, Station};

    use super::*;

    fn now() -> DateTime<Utc> {
        // 12:00 London.
        Utc.with_ymd_and_hms(2026, 7, 10, 11, 0, 0)
            .single()
            .expect("valid instant")
    }

    fn dep(id: &str, scheduled: &str, destination: &str) -> StationDeparture {
        StationDeparture {
            mode: None,
            service_id: id.to_string(),
            operator: "XX".to_string(),
            destination_crs: destination.to_string(),
            scheduled: scheduled.to_string(),
            estimated: "On time".to_string(),
            is_cancelled: false,
            delay_minutes: 0,
            cancel_reason: None,
            delay_reason: None,
            headcode: None,
            skipped_stations: vec![],
            platform: None,
            planned_platform: None,
            rsid: None,
            calling_points: vec![],
        }
    }

    fn board(departures: Vec<StationDeparture>) -> StationSample {
        StationSample {
            crs: "AAA".to_string(),
            polled_at: now(),
            departures,
            truncated_to: None,
        }
    }

    fn call(crs: &str) -> BoardCallingPoint {
        BoardCallingPoint {
            crs: crs.to_string(),
            location_name: None,
            st: None,
            et: None,
            at: None,
            is_cancelled: false,
        }
    }

    fn line(id: &str) -> LineDefinition {
        LineDefinition {
            opens: None,
            id: id.to_string(),
            name: id.to_string(),
            mode: "national-rail".to_string(),
            category: "commuter".to_string(),
            operators: vec!["XX".to_string()],
            stations: vec![Station {
                crs: "AAA".to_string(),
                tiploc: None,
                role: "minor".to_string(),
                segment: None,
            }],
            sample_stations: vec!["AAA".to_string()],
            match_keywords: vec![],
            excluded_keywords: vec![],
            severity_overrides: HashMap::new(),
            destination_crs_filter: vec![],
            headcode_prefixes: vec![],
            full_coverage_enabled: false,
            pass_through: Vec::new(),
            crs_aliases: BTreeMap::new(),
            trunk_for: Vec::new(),
        }
    }

    fn canon() -> CrsCanon {
        CrsCanon::new(
            &ds_store::station_groups::StationGroups::default(),
            [("PDX", "PAD")],
        )
    }

    #[test]
    fn rows_pair_once_by_time_operator_and_destination() {
        let mut late = dep("l2", "12:10", "PAD");
        late.estimated = "12:20".to_string();
        late.delay_minutes = 10;
        late.platform = Some("2".to_string());
        late.calling_points = vec![call("BBB"), call("PAD")];
        let mut ldbws = board(vec![
            dep("l1", "12:10", "CCC"),
            late,
            dep("l3", "12:30", "CCC"),
        ]);
        ldbws.truncated_to = Some(3);
        let mut same = dep("d2", "12:10", "PDX");
        same.estimated = "12:21".to_string();
        same.delay_minutes = 11;
        same.calling_points = vec![call("PDX"), call("BBB")];
        let mut cancelled = dep("d1", "12:10", "CCC");
        cancelled.is_cancelled = true;
        let darwin = board(vec![
            same,
            cancelled,
            // Inside the cut board's span, then after its last row.
            dep("d4", "12:20", "CCC"),
            dep("d5", "12:40", "CCC"),
        ]);
        let mut tally = RowTally::default();
        let suppressed = HashSet::from([
            (darwin.crs.clone(), "d2".to_string()),
            (darwin.crs.clone(), "d4".to_string()),
            ("ZZZ".to_string(), "d5".to_string()),
        ]);
        let deactivated = HashSet::from([(darwin.crs.clone(), "d4".to_string())]);
        let flagged = Flagged {
            suppressed: &suppressed,
            deactivated_delayed: &deactivated,
        };
        compare_board(&ldbws, &darwin, &canon(), flagged, now(), &mut tally);
        assert_eq!(
            tally.deactivated_delayed,
            BTreeMap::from([("darwin_only", 1)])
        );
        assert_eq!(
            tally.suppressed,
            BTreeMap::from([("matched", 1), ("darwin_only", 1)])
        );
        assert_eq!(
            tally.rows,
            BTreeMap::from([("matched", 2), ("ldbws_only", 1), ("darwin_only", 1)])
        );
        let count = |check, result| tally.checks.get(&(check, result)).copied().unwrap_or(0);
        assert_eq!(count("cancelled", "darwin_only"), 1);
        assert_eq!(count("cancelled", "neither"), 1);
        assert_eq!(count("destination", "agree"), 2);
        assert_eq!(count("forecast", "agree"), 1);
        assert_eq!(count("delayed", "both"), 1);
        assert_eq!(count("calls", "agree"), 1);
        assert_eq!(count("platform", "ldbws_only"), 1);
        assert_eq!(tally.differences, [""; 0]);
    }

    #[test]
    fn a_different_destination_is_counted_and_logged() {
        let mut tally = RowTally::default();
        compare_board(
            &board(vec![dep("l1", "12:10", "CCC")]),
            &board(vec![dep("d1", "12:10", "DDD")]),
            &canon(),
            Flagged {
                suppressed: &HashSet::new(),
                deactivated_delayed: &HashSet::new(),
            },
            now(),
            &mut tally,
        );
        assert_eq!(tally.checks[&("destination", "differ")], 1);
        assert_eq!(tally.differences.len(), 1);
    }

    #[test]
    fn a_line_disagrees_when_the_two_samples_rank_differently() {
        let lines = HashMap::from([("a".to_string(), line("a"))]);
        let good = vec![
            dep("1", "12:10", "CCC"),
            dep("2", "12:20", "CCC"),
            dep("3", "12:30", "CCC"),
        ];
        let mut bad = good.clone();
        for d in &mut bad {
            d.is_cancelled = true;
        }
        let samples = |d: Vec<StationDeparture>| HashMap::from([("AAA".to_string(), board(d))]);
        let tally = compare_lines(
            &lines,
            &samples(good.clone()),
            &samples(bad),
            &Defaults::default(),
            SampleRule::Legacy,
            2,
        );
        assert_eq!(tally.line_cycles, 1);
        assert_eq!(tally.relevant, [3, 3]);
        assert_eq!(tally.affected_deltas, [3]);
        assert_eq!(tally.disagreements["a"].direction, "darwin_worse");

        let agreeing = compare_lines(
            &lines,
            &samples(good.clone()),
            &samples(good),
            &Defaults::default(),
            SampleRule::Legacy,
            2,
        );
        assert_eq!(agreeing.disagreements, BTreeMap::new());
    }

    fn rows_of(ldbws: &StationSample, darwin: &StationSample) -> BTreeMap<&'static str, u64> {
        let none = HashSet::new();
        let flagged = Flagged {
            suppressed: &none,
            deactivated_delayed: &none,
        };
        let mut tally = RowTally::default();
        compare_board(ldbws, darwin, &canon(), flagged, now(), &mut tally);
        tally.rows
    }

    /// `n` trains booked a minute apart from 12:10.
    fn trains(n: usize) -> Vec<StationDeparture> {
        (0..n)
            .map(|i| dep(&i.to_string(), &format!("12:{:02}", 10 + i), "CCC"))
            .collect()
    }

    fn and(mut deps: Vec<StationDeparture>, last: StationDeparture) -> Vec<StationDeparture> {
        deps.push(last);
        deps
    }

    #[test]
    fn only_a_full_board_hides_the_trains_after_its_last() {
        let later = |n| board(and(trains(n), dep("x", "13:30", "CCC")));
        // Short and empty boards hold their whole window.
        assert_eq!(rows_of(&board(trains(3)), &later(3))["darwin_only"], 1);
        assert_eq!(rows_of(&board(vec![]), &later(0))["darwin_only"], 1);
        // The far edge of the window, polled a moment earlier, is let off.
        let edge = board(vec![dep("e", "13:59", "CCC")]);
        assert_eq!(rows_of(&board(vec![]), &edge), BTreeMap::new());
        // Ten raw rows, a bus among them, are a full board.
        let mut full = trains(10);
        full[0].mode = Some(common::ServiceMode::Bus);
        let mut theirs = trains(10);
        theirs.remove(0);
        theirs.push(dep("x", "13:30", "CCC"));
        assert_eq!(
            rows_of(&board(full), &board(theirs)),
            BTreeMap::from([("matched", 9)])
        );
        // And the same the other way: a full Darwin board.
        assert_eq!(
            rows_of(&later(3), &board(trains(10))).get("ldbws_only"),
            None
        );
        assert_eq!(rows_of(&later(3), &board(trains(3)))["ldbws_only"], 1);
    }

    #[test]
    fn a_shortened_board_is_compared_with_as_many_darwin_rows() {
        let mut ours = board(trains(2));
        ours.truncated_to = Some(2);
        let ldbws = HashMap::from([("AAA".to_string(), ours)]);
        let mut darwin = HashMap::from([("AAA".to_string(), board(trains(10)))]);
        cut_to_match(&ldbws, &mut darwin);
        assert_eq!(darwin["AAA"].departures.len(), 2);
        assert_eq!(
            rows_of(&ldbws["AAA"], &darwin["AAA"]),
            BTreeMap::from([("matched", 2)])
        );
    }

    #[test]
    fn a_train_that_has_left_is_not_a_miss() {
        let mut late = dep("late", "11:40", "CCC");
        late.estimated = "12:30".to_string();
        let mut unknown = dep("unknown", "11:50", "CCC");
        unknown.estimated = "Delayed".to_string();
        let mut cancelled = dep("cancelled", "11:56", "CCC");
        cancelled.estimated = "Cancelled".to_string();
        let ldbws = board(vec![
            late,
            unknown,
            cancelled,
            dep("gone", "12:01", "CCC"),
            dep("next", "12:02", "CCC"),
            dep("just", "11:55", "CCC"),
            dep("long", "11:54", "CCC"),
        ]);
        assert_eq!(
            rows_of(&ldbws, &board(vec![])),
            BTreeMap::from([
                ("ldbws_departed", 3),
                ("ldbws_overdue", 1),
                ("ldbws_only", 3)
            ])
        );
    }

    #[test]
    fn a_missing_operator_code_is_counted_once() {
        let mut nameless = dep("d1", "12:10", "CCC");
        nameless.operator = String::new();
        let mut extra = dep("d2", "12:20", "CCC");
        extra.operator = String::new();
        assert_eq!(
            rows_of(
                &board(vec![dep("l1", "12:10", "CCC")]),
                &board(vec![nameless, extra])
            ),
            BTreeMap::from([("no_operator", 2)])
        );
    }

    #[test]
    fn boards_are_compared_once_and_within_ninety_seconds() {
        let aged = |seconds| {
            let mut b = board(trains(1));
            b.polled_at = now() - chrono::Duration::seconds(seconds);
            HashMap::from([("AAA".to_string(), b)])
        };
        let darwin = aged(0);
        let none = HashSet::new();
        let flagged = Flagged {
            suppressed: &none,
            deactivated_delayed: &none,
        };
        let run = |ldbws: &HashMap<String, StationSample>, compared: &mut HashMap<_, _>| {
            compare_boards(ldbws, &darwin, compared, &canon(), flagged, now()).rows
        };
        assert_eq!(run(&aged(91), &mut HashMap::new()), BTreeMap::new());
        let mut compared = HashMap::new();
        assert_eq!(run(&aged(90), &mut compared)["matched"], 1);
        assert_eq!(run(&aged(90), &mut compared), BTreeMap::new());
    }

    #[test]
    fn a_feed_over_three_minutes_old_is_not_compared() {
        let aged = |seconds| {
            let mut b = board(vec![]);
            b.polled_at = now() - chrono::Duration::seconds(seconds);
            HashMap::from([("AAA".to_string(), b)])
        };
        assert!(feed_is_fresh(&aged(180), now()));
        assert!(!feed_is_fresh(&aged(181), now()));
        assert!(!feed_is_fresh(&HashMap::new(), now()));
    }

    #[test]
    fn severities_are_only_compared_when_both_sides_can_be_judged() {
        let lines = HashMap::from([("a".to_string(), line("a"))]);
        let mut cancelled = trains(3);
        for d in &mut cancelled {
            d.is_cancelled = true;
        }
        let samples = |d: Vec<StationDeparture>| HashMap::from([("AAA".to_string(), board(d))]);
        let tally = compare_lines(
            &lines,
            &samples(vec![]),
            &samples(cancelled),
            &Defaults::default(),
            SampleRule::Legacy,
            2,
        );
        assert_eq!(tally.disagreements["a"].direction, "unusable");
    }

    #[test]
    fn custom_lines_are_never_compared() {
        let mut custom = line("custom-x");
        custom.category = "custom".to_string();
        let tally = compare_lines(
            &HashMap::from([("custom-x".to_string(), custom)]),
            &HashMap::new(),
            &HashMap::new(),
            &Defaults::default(),
            SampleRule::Legacy,
            2,
        );
        assert_eq!(tally.line_cycles, 0);
    }

    #[tokio::test]
    async fn a_slow_cycle_times_out() {
        let limit = Duration::from_millis(10);
        let never = std::future::pending::<anyhow::Result<Option<()>>>();
        assert_eq!(timed(never, limit).await, "timeout");
        assert_eq!(timed(async { Ok(Some(())) }, limit).await, "ok");
        assert_eq!(timed(async { Ok(None::<()>) }, limit).await, "stale_feed");
    }

    fn recorder() -> metrics_exporter_prometheus::PrometheusRecorder {
        metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder()
    }

    #[tokio::test(start_paused = true)]
    async fn a_panicked_task_is_counted_and_started_again_a_minute_later() {
        let recorder = recorder();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let starts = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen = starts.clone();
        let began = tokio::time::Instant::now();
        supervise(move || {
            let start = seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async move { assert!(start > 0, "the first start panics") }
        })
        .await;
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 2);
        assert_eq!(began.elapsed().as_secs(), 60);
        let rendered = recorder.handle().render();
        assert!(
            rendered.contains(
                r#"distant_signal_aggregator_darwin_shadow_cycles_total{result="panic"} 1"#
            ),
            "{rendered}"
        );
    }

    #[test]
    fn a_cycle_that_compares_nothing_leaves_no_line_disagreeing() {
        let recorder = recorder();
        let gauge = r#"distant_signal_aggregator_darwin_shadow_lines_disagreeing{direction="darwin_worse"}"#;
        metrics::with_local_recorder(&recorder, || {
            disagreeing_gauge("darwin_worse", 3);
            finish_cycle("ok");
            assert!(recorder.handle().render().contains(&format!("{gauge} 3")));
            finish_cycle("stale_feed");
            assert!(recorder.handle().render().contains(&format!("{gauge} 0")));
        });
    }

    /// [`compare`] with the default rule and nothing compared before.
    fn whole(
        lines: &HashMap<String, LineDefinition>,
        ldbws: &HashMap<String, StationSample>,
        darwin: HashMap<String, StationSample>,
    ) -> (LineTally, RowTally) {
        let none = HashSet::new();
        let flagged = Flagged {
            suppressed: &none,
            deactivated_delayed: &none,
        };
        compare(
            lines,
            ldbws,
            darwin,
            &Defaults::default(),
            &SampleRelevance::default(),
            &mut HashMap::new(),
            &canon(),
            flagged,
            now(),
        )
    }

    #[test]
    fn the_comparison_cuts_darwin_to_a_shortened_board() {
        let lines = HashMap::from([("a".to_string(), line("a"))]);
        let mut ours = board(trains(2));
        ours.truncated_to = Some(2);
        let (tally, rows) = whole(
            &lines,
            &HashMap::from([("AAA".to_string(), ours)]),
            HashMap::from([("AAA".to_string(), board(trains(10)))]),
        );
        assert_eq!(tally.relevant, [2, 2]);
        assert_eq!(rows.rows, BTreeMap::from([("matched", 2)]));
    }

    #[test]
    fn a_line_is_judged_on_the_stations_fresh_on_both_sides() {
        let mut two = line("a");
        two.sample_stations = vec!["AAA".to_string(), "BBB".to_string()];
        two.stations.push(Station {
            crs: "BBB".to_string(),
            tiploc: None,
            role: "minor".to_string(),
            segment: None,
        });
        let lines = HashMap::from([("a".to_string(), two)]);
        let at = |crs: &str, age| {
            let mut b = board(
                (0..3)
                    .map(|i| dep(&format!("{crs}{i}"), "12:10", "CCC"))
                    .collect(),
            );
            b.crs = crs.to_string();
            b.polled_at = now() - chrono::Duration::hours(age);
            (crs.to_string(), b)
        };
        let darwin = || HashMap::from([at("AAA", 0), at("BBB", 0)]);
        // A stale LDBWS board, and none at all.
        for ldbws in [
            HashMap::from([at("AAA", 0), at("BBB", 1)]),
            HashMap::from([at("AAA", 0)]),
        ] {
            assert_eq!(whole(&lines, &ldbws, darwin()).0.relevant, [3, 3]);
        }
    }

    #[test]
    fn a_train_tied_with_the_last_row_of_a_full_board_is_not_a_miss() {
        // Both boards are full and end at 12:19; the train each alone has
        // at that minute may be the one the other cut.
        let ours = trains(10);
        let mut other = ours.clone();
        other[9] = dep("w", "12:19", "EEE");
        other[9].operator = "YY".to_string();
        assert_eq!(
            rows_of(&board(ours), &board(other)),
            BTreeMap::from([("matched", 9)])
        );
    }

    #[test]
    fn darwin_better_and_an_unusable_darwin_side() {
        let lines = HashMap::from([("a".to_string(), line("a"))]);
        let mut cancelled = trains(3);
        for d in &mut cancelled {
            d.is_cancelled = true;
        }
        let samples = |d: Vec<StationDeparture>| HashMap::from([("AAA".to_string(), board(d))]);
        let direction = |darwin| {
            compare_lines(
                &lines,
                &samples(cancelled.clone()),
                &samples(darwin),
                &Defaults::default(),
                SampleRule::Legacy,
                2,
            )
            .disagreements["a"]
                .direction
        };
        assert_eq!(direction(trains(3)), "darwin_better");
        assert_eq!(direction(vec![]), "unusable");
    }

    #[test]
    fn the_live_view_drops_stale_boards_and_bus_rows() {
        let mut bus = dep("b", "12:10", "CCC");
        bus.mode = Some(common::ServiceMode::Bus);
        let mut stale = board(vec![]);
        stale.polled_at = now() - chrono::Duration::hours(1);
        let mut samples = HashMap::from([
            (
                "AAA".to_string(),
                board(vec![bus, dep("t", "12:10", "CCC")]),
            ),
            ("BBB".to_string(), stale),
        ]);
        live_view(&mut samples, now());
        assert_eq!(samples.len(), 1);
        assert_eq!(samples["AAA"].departures.len(), 1);
    }
}

#[cfg(test)]
mod db_tests {
    use sqlx::postgres::PgPoolOptions;

    use super::*;

    const CUSTOM: &str = "ZZ-SHADOW-CUSTOM";

    async fn connect(url: &str) -> PgPool {
        PgPoolOptions::new()
            .max_connections(1)
            .connect(url)
            .await
            .expect("connect to postgres")
    }

    async fn run(owner: &PgPool, statements: &[&str]) {
        for &sql in statements {
            sqlx::query(sql).execute(owner).await.expect(sql);
        }
    }

    const CLEANUP: [&str; 5] = [
        "DELETE FROM custom_lines WHERE id = 'ZZ-SHADOW-CUSTOM'",
        "DELETE FROM users WHERE id = 'ZZ-SHADOW-CUSTOM'",
        "DELETE FROM tiploc_crs WHERE tiploc = 'ZZSHADW'",
        "DELETE FROM station_samples WHERE crs IN ('ZZS', 'ZZQ', 'ZZR')",
        "DELETE FROM ingest_freshness WHERE source = 'darwin-pushport'",
    ];

    /// Whole cycles on a connection that refuses writes: shadow mode cannot
    /// reach `line_status` or any other table. In the narrowed-role pass it
    /// also checks the aggregator may read what a cycle reads. Fixtures are
    /// written by the owner (`MIGRATION_DATABASE_URL`) when it is set.
    #[tokio::test]
    #[ignore = "requires DATABASE_URL with migrations applied"]
    async fn a_shadow_cycle_compares_and_writes_nothing() {
        let url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set to run this test");
        let owner = match std::env::var("MIGRATION_DATABASE_URL") {
            Ok(owner) if !owner.is_empty() => connect(&owner).await,
            _ => connect(&url).await,
        };
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .after_connect(|conn, _| {
                Box::pin(async move {
                    sqlx::query("SET default_transaction_read_only = on")
                        .execute(conn)
                        .await?;
                    Ok(())
                })
            })
            .connect(&url)
            .await
            .expect("connect to postgres");
        let lines: HashMap<String, LineDefinition> = ds_lines::embedded()
            .expect("the embedded catalogue")
            .iter()
            .map(|l| (l.id.clone(), l.clone()))
            .collect();
        let sampled = lines
            .values()
            .filter(|l| !l.sample_stations.is_empty())
            .count();
        let station = aggregation::sampled_stations(&lines)[0].clone();
        run(&owner, &CLEANUP).await;
        run(
            &owner,
            &[
                "INSERT INTO users (id, name) VALUES ('ZZ-SHADOW-CUSTOM', 'test')",
                "INSERT INTO custom_lines (id, user_id, name, stations) \
                 VALUES ('ZZ-SHADOW-CUSTOM', 'ZZ-SHADOW-CUSTOM', 'test', '{ZZQ,ZZR}')",
                "INSERT INTO station_samples (crs, polled_at, departures, truncated_to) \
                 VALUES ('ZZS', NOW(), '[]', 2), ('ZZR', NOW(), '[]', NULL), \
                        ('ZZQ', NOW(), '[{\"service_id\": 42}]', NULL)",
                "INSERT INTO ingest_freshness (source, fetched_at) \
                 VALUES ('darwin-pushport', NOW())",
            ],
        )
        .await;
        sqlx::query(
            "INSERT INTO tiploc_crs (tiploc, crs, station_name, stanox, source_sequence) \
             VALUES ('ZZSHADW', $1, 'test', '00000', 0)",
        )
        .bind(&station)
        .execute(&owner)
        .await
        .expect("seed a TIPLOC");
        let relevance = SampleRelevance::default();
        let defaults = Defaults::default();

        let mut state = State::default();
        let fresh = cycle(&pool, &lines, &defaults, &relevance, &mut state).await;
        let asked = ["ZZS".to_string()];
        let boards = load_boards(&pool, &asked).await;
        run(
            &owner,
            &[
                "UPDATE ingest_freshness SET fetched_at = NOW() - INTERVAL '4 minutes' \
               WHERE source = 'darwin-pushport'",
            ],
        )
        .await;
        let halted = cycle(&pool, &lines, &defaults, &relevance, &mut State::default()).await;
        run(&owner, &CLEANUP).await;

        let (tally, _) = fresh
            .expect("a read-only shadow cycle")
            .expect("a fresh feed is compared");
        assert_eq!(tally.line_cycles, sampled as u64);
        assert!(
            !state.unmapped.iter().any(|crs| crs == "ZZQ"),
            "{CUSTOM}'s stations must not be read: {:?}",
            state.unmapped
        );
        // Only the stations asked for: ZZQ and ZZR are polled for the custom
        // line alone, and ZZQ's unreadable row would be named in the log.
        let (boards, unreadable) = boards.expect("boards");
        assert_eq!(boards.keys().collect::<Vec<_>>(), ["ZZS"]);
        assert_eq!(boards["ZZS"].truncated_to, Some(2));
        assert_eq!(unreadable, [""; 0]);
        assert_eq!(
            state.unreadable, [""; 0],
            "{CUSTOM}'s stations must not be read"
        );
        assert!(halted.expect("a read-only shadow cycle").is_none());
    }
}
