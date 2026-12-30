//! Watermark polling and candidate joins over `line_status_history` /
//! `train_movement_events`. See
//! docs/superpowers/specs/2026-09-02-line-status-notifications-design.md's
//! Architecture section for the full per-cycle shape this implements.
//!
//! `line_status_history` has TWO independent writers elsewhere in this
//! workspace -- `crates/aggregator/src/queries.rs::write_line_status` and
//! `crates/api/src/data/queries.rs::upsert_tfl_line_status` -- this module
//! only ever reads the shared table, never hooks either writer.
//!
//! Every rank computed in this module goes through `common::severity_rank`
//! (never `LineStatusReport::worst_severity()`/raw `Severity` ordering) --
//! see `crate::decision`'s module doc for why.

use chrono::{DateTime, Utc};
use common::{LineStatus, severity_rank};
use sqlx::{PgPool, Row};

use crate::decision::train_severity_rank;

/// Row caps for the three watermark polls (DB review part 2, DB2-24). A
/// stalled or reset cursor used to fetch everything above it in one
/// statement -- for `line_status_history` that is every `statuses` JSONB
/// blob (about 5 KB each) decoded before anything was sent. With these, a
/// cycle reads at most one batch; see [`advance_cursor_with_grace_bounded`]
/// for how the cursor then walks a backlog. Sized well above normal
/// per-cycle volume, so ordinary cycles still read everything at once.
pub(crate) const LINE_POLL_BATCH_ROWS: i64 = 2_000;
/// Only ids are read here (the `DISTINCT trains_id` of subscribed trains),
/// so this can be much larger than [`LINE_POLL_BATCH_ROWS`].
pub(crate) const TRAIN_POLL_BATCH_ROWS: i64 = 50_000;
pub(crate) const FORWARD_QUEUE_POLL_BATCH_ROWS: i64 = 10_000;

/// Large enough that no test fixture fills a batch.
#[cfg(test)]
pub(crate) const TEST_POLL_BATCH_ROWS: i64 = 1_000_000;

/// One `notifier_cursor` row: the committed watermark plus the
/// not-yet-promoted proposal behind the grace window
/// (`20260925215000_notifier_cursor_pending_watermark.sql`). See
/// [`advance_cursor_with_grace`] for the full two-phase mechanic and the
/// out-of-order-commit bug it closes.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct CursorState {
    /// Every row at or below this id is genuinely processed-and-past --
    /// only this value bounds the next poll's `WHERE id > $1`.
    pub last_processed_id: i64,
    /// The highest id some EARLIER cycle observed, awaiting promotion into
    /// `last_processed_id` once it is older than the grace window. `None`
    /// on a brand-new cursor row (and on one last written by a pre-grace
    /// notifier build).
    pub pending_id: Option<i64>,
    pub pending_observed_at: Option<DateTime<Utc>>,
}

/// Inserts a zero row on first use -- the migration declares the table's
/// shape but deliberately does not seed rows (Task 1), so the first ever
/// poll cycle for a given `name` creates its own starting-at-zero cursor
/// here.
///
/// A read, not a write (DB review part 2, DB2-26): this used to be
/// `ON CONFLICT DO UPDATE SET name = EXCLUDED.name`, which rewrote the row
/// (a dead tuple and WAL) on every read, several times a minute.
/// `DO NOTHING` writes nothing when the row exists, and the second arm
/// reads it.
pub(crate) async fn read_cursor(pool: &PgPool, name: &str) -> anyhow::Result<CursorState> {
    let row = sqlx::query_as::<_, CursorState>(
        "WITH inserted AS ( \
             INSERT INTO notifier_cursor (name, last_processed_id) VALUES ($1, 0) \
             ON CONFLICT (name) DO NOTHING \
             RETURNING last_processed_id, pending_id, pending_observed_at \
         ) \
         SELECT last_processed_id, pending_id, pending_observed_at FROM inserted \
         UNION ALL \
         SELECT last_processed_id, pending_id, pending_observed_at FROM notifier_cursor \
         WHERE name = $1 AND NOT EXISTS (SELECT 1 FROM inserted)",
    )
    .bind(name)
    .fetch_one(pool)
    .await?;
    Ok(row)
}

/// Advances a watermark through a GRACE WINDOW rather than straight to
/// "the maximum id this cycle happened to see."
///
/// The bug this closes: ids come off a sequence at INSERT time, but a row
/// only becomes visible at COMMIT time, so ids are NOT committed in order.
/// Under the old `SET last_processed_id = MAX(id) observed`, a transaction
/// holding id 100 that committed after a cycle had already observed (and
/// stepped past) id 101 was skipped FOREVER -- for line status that means a
/// user is never told about a severity escalation, and nothing downstream
/// ever re-checks it. Every writer of the three tables this crate polls is
/// transactional and can commit out of id order under concurrency (the
/// aggregator's `write_line_status`, `api`'s `upsert_tfl_line_status`, TRUST
/// ingest, and trust-consumer's own forwarding write).
///
/// The fix, two-phase: a cycle PROPOSES `observed_max_id`
/// (`pending_id`/`pending_observed_at`) when no unpromoted proposal is
/// already pending, and only PROMOTES a proposal made by an earlier cycle
/// into `last_processed_id` once that proposal has aged past `grace`. A
/// pending proposal is held fixed while it ages, even if newer rows keep
/// arriving (see the H2 note in the body). The promoting cycle has, by construction, just re-read
/// every row above the old `last_processed_id` -- so a lower-id row that
/// committed late, inside the grace window, is in THAT read's candidate set
/// before the cursor ever moves past it. A row can therefore be read by
/// several consecutive cycles; every send path fed by these cursors is
/// already idempotent against that (`decision::decide_user_notification`'s
/// own "already notified this exact resulting state" guard, and the
/// escalation-only `decide_train_notification`).
///
/// Residual, deliberately accepted: a transaction that stays in flight for
/// LONGER than `grace` can still be missed. That is the standard tradeoff of
/// this pattern -- the alternative (never trusting an id watermark at all)
/// means re-scanning the whole table forever. `grace` is configurable
/// (`--cursor-grace-seconds`) precisely so it can be widened if a writer
/// ever grows a genuinely long-running transaction.
///
/// Returns the `last_processed_id` now stored, for the caller's logging.
///
/// Equivalent to [`advance_cursor_with_grace_bounded`] for a poll that read
/// everything above the cursor (`read_through: None`).
#[cfg(test)]
pub(crate) async fn advance_cursor_with_grace(
    pool: &PgPool,
    name: &str,
    state: &CursorState,
    observed_max_id: i64,
    now: DateTime<Utc>,
    grace: chrono::Duration,
) -> anyhow::Result<i64> {
    advance_cursor_with_grace_bounded(
        pool,
        name,
        state,
        PollWindow {
            observed_max_id,
            read_through: None,
        },
        now,
        grace,
    )
    .await
}

/// What one bounded poll (DB review part 2, DB2-24) saw, for
/// [`advance_cursor_with_grace_bounded`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PollWindow {
    /// The highest id visible above the cursor when the poll ran (the
    /// table's head), whether or not this poll's batch reached it. This is
    /// what gets PROPOSED: once it has aged past the grace window, every row
    /// at or below it has committed, however many batches it takes to read
    /// them.
    pub observed_max_id: i64,
    /// `Some(id)` when the batch was full, so rows above `id` were not read
    /// this cycle and the cursor must not be promoted past `id`. `None` when
    /// the poll read everything above the cursor.
    pub read_through: Option<i64>,
}

/// [`advance_cursor_with_grace`] for a bounded poll (DB2-24): the polls read
/// at most a fixed number of rows above the cursor per cycle (a stalled or
/// reset cursor used to fetch the whole table in one statement), so a
/// proposal is only promoted as far as this cycle actually read
/// (`window.read_through`). An aged proposal that is only partly covered
/// stays pending with its original observed-at, so the next cycle promotes
/// the next batch straight away: after one grace window a backlog drains at
/// one batch per poll interval, not one batch per grace window.
pub(crate) async fn advance_cursor_with_grace_bounded(
    pool: &PgPool,
    name: &str,
    state: &CursorState,
    window: PollWindow,
    now: DateTime<Utc>,
    grace: chrono::Duration,
) -> anyhow::Result<i64> {
    let observed_max_id = window.observed_max_id;
    let promoted = match (state.pending_id, state.pending_observed_at) {
        (Some(pending_id), Some(observed_at)) if now - observed_at >= grace => {
            match window.read_through {
                Some(read_through) => pending_id.min(read_through),
                None => pending_id,
            }
        }
        _ => state.last_processed_id,
    };
    // `max` on both: a watermark must never move BACKWARDS, not even if a
    // stale proposal (or a deleted row shrinking `observed_max_id`) would
    // otherwise take it there.
    let new_last = promoted.max(state.last_processed_id);

    // H2, second pass (services review SVC-01, 2026-09-27): an UNPROMOTED
    // proposal is held fixed until it promotes, instead of being replaced
    // by every newer observation. The first H2 fix only stopped
    // re-stamping an unchanged proposal; it still replaced the proposal
    // (and restarted its grace window) whenever `observed_max_id` moved.
    // On a table that gains a row in most poll intervals -- production's
    // `train_movement_events` had inserts in 1317 of 1440 minutes on
    // 2026-09-26 -- the proposal therefore changed every cycle, never aged
    // past `grace`, and `last_processed_id` never promoted: the same
    // unbounded re-scan H2 described, just on busy tables instead of idle
    // ones.
    //
    // Holding the older proposal is safe. The grace window exists for rows
    // BELOW a proposal whose inserting transaction had not committed when
    // the proposal was observed; rows arriving ABOVE it have no bearing on
    // whether it is safe to promote. So the watermark now advances once
    // per grace window under continuous inserts (lagging the head by at
    // most about `grace` plus one poll interval), and a newer observation
    // becomes the next proposal on the cycle after the current one is
    // promoted.
    let (new_pending, new_pending_observed_at) = match (state.pending_id, state.pending_observed_at)
    {
        (Some(pending_id), Some(observed_at)) if pending_id > new_last => (pending_id, observed_at),
        _ => {
            let new_pending = observed_max_id.max(new_last);
            // An unchanged value keeps its original observed-at (the
            // first H2 fix); a new value starts its own grace window now.
            // `unwrap_or(now)` covers a pending_id with no recorded
            // observed-at (a cursor row written by an older notifier
            // build, per `CursorState`'s doc comment).
            let observed_at = if state.pending_id == Some(new_pending) {
                state.pending_observed_at.unwrap_or(now)
            } else {
                now
            };
            (new_pending, observed_at)
        }
    };

    // Only when something changed (DB2-26): most cycles store exactly the
    // values already there, and an unguarded UPDATE rewrote the row anyway.
    sqlx::query(
        "UPDATE notifier_cursor \
         SET last_processed_id = $1, pending_id = $2, pending_observed_at = $3 \
         WHERE name = $4 \
           AND (last_processed_id, pending_id, pending_observed_at) \
               IS DISTINCT FROM ($1, $2, $3)",
    )
    .bind(new_last)
    .bind(new_pending)
    .bind(new_pending_observed_at)
    .bind(name)
    .execute(pool)
    .await?;
    Ok(new_last)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LineCandidate {
    pub id: i64,
    pub line_id: String,
    pub new_rank: u8,
    /// Always a real value by construction: only pushed below after
    /// `is_severity_transition` has already required `previous_rank` to be
    /// `Some` (Decision 3's cold-start guard already filtered out the
    /// `None` case) -- `u8`, not `Option<u8>`, so callers never need to
    /// unwrap an invariant that's already been proven true.
    pub previous_rank: u8,
}

/// Keeps only each line's newest candidate (highest id), in id order.
///
/// A poll re-reads every row in the cursor's grace window, so one cycle can
/// see several transitions of a line (A: 0 to 4, then B: 4 to 2), and a
/// later cycle sees them again. Deciding each against the user's state on
/// its own let an older row notify a rank the line has since left: B was
/// delivered (the user's state at 2), then the re-read A looked like an
/// escalation from 2 to 4, and a rank-4 push went out for a line at 2. Only
/// the newest transition says where the line is now, so only it may notify;
/// [`crate::decision::decide_user_notification`] compares it with what the
/// user was last told, so a change the older rows carried is not lost.
pub(crate) fn newest_candidate_per_line(candidates: Vec<LineCandidate>) -> Vec<LineCandidate> {
    let mut newest: std::collections::HashMap<String, i64> = std::collections::HashMap::new();
    for candidate in &candidates {
        let id = newest
            .entry(candidate.line_id.clone())
            .or_insert(candidate.id);
        *id = (*id).max(candidate.id);
    }
    let mut kept: Vec<LineCandidate> = candidates
        .into_iter()
        .filter(|candidate| newest.get(&candidate.line_id) == Some(&candidate.id))
        .collect();
    kept.sort_by_key(|candidate| candidate.id);
    kept
}

/// Raw columns of one `poll_line_candidates` row, before the
/// JSON-decode-and-rank-and-filter step -- private, exists only to satisfy
/// `sqlx::FromRow`. Mirrors `crates/api/src/data/train_tracking.rs`'s
/// `TrackedTrainRow`/`TrackedTrainRef` two-struct precedent.
#[derive(Debug, sqlx::FromRow)]
struct LineHistoryRow {
    id: i64,
    line_id: String,
    statuses: serde_json::Value,
    previous_statuses: Option<serde_json::Value>,
    /// `computed_at` older than the poll's max age (`LINE_HISTORY_MAX_AGE_SECS`;
    /// always false when that is off). See [`poll_line_candidates_with_max_age`].
    stale: bool,
}

/// `notifier_line_history_skipped_total{reason="stale"}`: history rows the
/// line poll passed over because their `computed_at` was older than
/// `LINE_HISTORY_MAX_AGE_SECS` (ingest plan 3c.4).
pub(crate) const LINE_HISTORY_SKIPPED_METRIC: &str = "notifier_line_history_skipped_total";

/// Registers `notifier_line_history_skipped_total{reason="stale"}` at 0, so
/// the series exists from startup.
pub(crate) fn register_line_history_metrics() {
    metrics::counter!(
        ds_runtime::metrics::metric_name(LINE_HISTORY_SKIPPED_METRIC),
        "reason" => "stale"
    )
    .increment(0);
}

/// A non-transit line's rank: its single worst concurrent status (spec
/// Decision 2), so `.max()` -- `severity_rank` is higher-is-worse. The same
/// "worst" as `LineStatusReport::worst_severity`, the api's operator rollup
/// and the frontend's `worstStatus`. No statuses rank as good (0).
///
/// History stores statuses, not ranks, and both sides of a comparison are
/// ranked here at poll time, so changing this never re-ranks one side only.
fn worst_rank(statuses: &[LineStatus]) -> u8 {
    statuses
        .iter()
        .map(|s| severity_rank(s.severity))
        .max()
        .unwrap_or(0)
}

/// A transit line's rank (transit spec §12.2): its headline, the first
/// status (`common::transit::status::derive` lists the worst first, and
/// "No reported disruption" ahead of any Information). Information never
/// counts, so a change that only adds, drops or swaps Information
/// situations is not a transition and is never pushed.
fn transit_rank(statuses: &[LineStatus]) -> u8 {
    statuses
        .first()
        .filter(|s| s.severity != common::Severity::Information)
        .map_or(0, |s| severity_rank(s.severity))
}

/// The rank a line's history row is compared on: [`transit_rank`] for a
/// transit line (`<network>:<line>`), [`worst_rank`] for every other.
fn line_rank(line_id: &str, statuses: &[LineStatus]) -> u8 {
    if common::transit::QualifiedLineId::parse(line_id).is_ok() {
        transit_rank(statuses)
    } else {
        worst_rank(statuses)
    }
}

/// What a log line says about a line's undecodable status. The full error can
/// quote a value from the row, so a custom line's is cut to its kind and place.
fn decode_error(line_id: &str, err: &serde_json::Error) -> String {
    if line_id.starts_with("custom-") {
        format!(
            "{:?} error at line {} column {}",
            err.classify(),
            err.line(),
            err.column()
        )
    } else {
        format!("{err:#}")
    }
}

/// The rank of a line's stored `statuses` JSON (`line_rank`), or `None` when
/// it doesn't decode (logged: a bad row is skipped, as in the poll).
pub(crate) fn rank_of_statuses_json(line_id: &str, statuses: serde_json::Value) -> Option<u8> {
    match serde_json::from_value::<Vec<LineStatus>>(statuses) {
        Ok(statuses) => Some(line_rank(line_id, &statuses)),
        Err(err) => {
            tracing::error!(
                error = decode_error(line_id, &err),
                line_id = crate::log_line_id(line_id),
                "skipping an undecodable line status"
            );
            None
        }
    }
}

/// Decodes one polled `line_status_history` row into a candidate, or
/// `None` for "this row is not a candidate" -- which now deliberately
/// covers BOTH "no severity transition here" and "this row's own JSON does
/// not decode into `Vec<LineStatus>` at all."
///
/// The bug that second case closes: this logic used `serde_json::from_value(
/// ...)?` inline, so ONE undecodable `statuses` (or `previous_statuses`)
/// blob -- a partially-written row, a shape written by an older/newer
/// build of `common::LineStatus`, anything hand-edited -- returned `Err`
/// out of the whole poll, which aborted `run_cycle` BEFORE it reached
/// `advance_cursor`. The cursor therefore never moved past that row, and
/// every subsequent cycle failed at the exact same point, forever, for
/// EVERY user and for BOTH the line-status and the train-movement halves of
/// the cycle (trains are polled after this in the same function). A
/// permanent, silent, total notification outage caused by one bad row.
///
/// Skipping-and-logging instead is the same posture
/// `schedule_matching::run_schedule_match_sweep` already takes for one
/// malformed row inside a sweep ("a single row's failure ... is logged and
/// skipped, not propagated"), and is what the aggregator's equivalent
/// row-decode path does too. A genuine DB/connectivity failure still
/// propagates -- that is `fetch_all`'s own `?`, above, untouched.
#[expect(
    clippy::expect_used,
    reason = "the invariant is established just above; the expect message names it"
)]
fn line_candidate_from_row(row: LineHistoryRow) -> Option<LineCandidate> {
    let statuses: Vec<LineStatus> = match serde_json::from_value(row.statuses) {
        Ok(statuses) => statuses,
        Err(err) => {
            tracing::error!(
                error = decode_error(&row.line_id, &err),
                line_status_history_id = row.id,
                line_id = crate::log_line_id(&row.line_id),
                "skipping an undecodable line_status_history.statuses row -- the cursor still \
                 advances past it rather than stalling every notification forever"
            );
            return None;
        }
    };
    let new_rank = line_rank(&row.line_id, &statuses);

    let previous_rank = match row.previous_statuses {
        None => None,
        Some(previous_json) => match serde_json::from_value::<Vec<LineStatus>>(previous_json) {
            Ok(previous_statuses) => Some(line_rank(&row.line_id, &previous_statuses)),
            Err(err) => {
                tracing::error!(
                    error = decode_error(&row.line_id, &err),
                    line_status_history_id = row.id,
                    line_id = crate::log_line_id(&row.line_id),
                    "skipping a line_status_history row whose PRECEDING row's statuses are \
                     undecodable -- there is no trustworthy previous rank to compare against"
                );
                return None;
            }
        },
    };

    if !crate::decision::is_severity_transition(previous_rank, new_rank) {
        return None;
    }
    // Safe: is_severity_transition returning true already requires
    // previous_rank to be Some (its None branch always returns false) --
    // see the LineCandidate.previous_rank field comment.
    Some(LineCandidate {
        id: row.id,
        line_id: row.line_id,
        new_rank,
        previous_rank: previous_rank.expect("checked by is_severity_transition"),
    })
}

/// Finds "the immediately preceding `line_status_history` row for this same
/// `line_id`" (Decision 3's guard -- NULL `previous_statuses` means none
/// exists) via a window function, bounded to the rows this poll actually
/// needs rather than a per-row correlated subquery over the whole table.
///
/// **2026-09-26 perf incident.** This used to be a correlated subquery
/// (`(SELECT h2.statuses FROM line_status_history h2 WHERE h2.line_id =
/// h.line_id AND h2.id < h.id ORDER BY h2.id DESC LIMIT 1)`), run once per
/// row in the polled range. Confirmed live in the cluster as a >1s
/// slow-query WARNING on every single 60s poll cycle (2.1-2.4s over ~6500
/// rows each time), with no index able to serve that per-row `ORDER BY id
/// DESC LIMIT 1` lookup at all (the only index on this table was
/// `(line_id, computed_at DESC)` -- see migration
/// `20260926120000_line_status_history_line_id_id_index.sql`, added
/// alongside this rewrite since the anchor lookup below needs the same
/// access path). The doc comment this replaced argued the workspace's
/// data-volume scale didn't justify a window-function rewrite; the live
/// slow-query evidence supersedes that.
///
/// A naive `LAG(statuses) OVER (PARTITION BY line_id ORDER BY id)` is NOT a
/// faithful replacement on its own: computed only over rows with
/// `id > $1`, it would return NULL for the FIRST post-cursor row of every
/// line, even when that line genuinely has an earlier row (with
/// `id <= $1`) whose statuses the correlated subquery would have found.
/// That would silently manufacture a false "no previous state" cold start
/// on every cycle boundary, hiding a real transition or wrongly filtering
/// one out via `is_severity_transition`'s `None` guard.
///
/// The fix: union each line's own "anchor" row -- the single most recent
/// row at or before the cursor (`id <= $1`, `DISTINCT ON (line_id) ...
/// ORDER BY line_id, id DESC`) -- onto the polled rows (`id > $1`) before
/// windowing, then filter the windowed result back down to `id > $1` for
/// the actual output. Per `line_id`, `anchor ∪ candidates` is exactly the
/// contiguous run of every row from the anchor onward (nothing else can
/// exist between them: the anchor is by construction the highest id not
/// greater than `$1`, and `candidates` already contains every row with a
/// higher id), so `LAG` over that combined, ordered set produces exactly
/// the same "max id less than mine, same `line_id`" row the old correlated
/// subquery computed for every candidate row -- including a bare `NULL`
/// when a line has no anchor at all (a brand-new line, or a poll starting
/// at `since_id = 0`), matching the subquery's own "no earlier row exists"
/// case. Only touched lines get an anchor lookup at all (the `line_id IN
/// (...)` filter), so this scales with the poll's own candidate count, not
/// with total history depth. Proven identical to the old subquery's output
/// by `poll_line_candidates_previous_statuses_matches_the_old_correlated_subquery_semantics`
/// below, including the cursor-boundary (anchor) case a naive `LAG` gets
/// wrong.
///
/// **The `windowed` CTE is NOT decorative -- do not "simplify" it away by
/// moving `WHERE id > $1` onto `combined` directly.** SQL's logical
/// processing order applies `WHERE` to a query's `FROM` relation BEFORE any
/// window function in its `SELECT` list runs, so `SELECT ..., LAG(...)
/// OVER (...) FROM combined WHERE id > $1` filters the anchor row (whose
/// id is by construction `<= $1`) out of the partition BEFORE `LAG` ever
/// sees it -- silently reproducing the exact bug this whole rewrite exists
/// to avoid. Confirmed with `EXPLAIN`: Postgres inlines the non-recursive
/// `combined` CTE and pushes `id > $1` into the `anchors` arm of the
/// `UNION ALL`, below the `WindowAgg` node. The extra `windowed` CTE gives
/// the window function its own subquery boundary, so the outer `WHERE`
/// filters `windowed`'s already-computed OUTPUT rows instead -- this is
/// the one and only reason it exists, and the first version of this fix
/// omitted it and failed
/// `poll_line_candidates_previous_statuses_matches_the_old_correlated_subquery_semantics`
/// below for exactly this reason before being caught.
///
/// Returns `(candidates, observed_max_id)`. The second element is the
/// highest id this poll actually SAW, not the highest id that turned out to
/// be a candidate -- same shape `poll_train_candidates` already returns, and
/// necessary for the same two reasons: an ordinary non-transition row (by
/// far the common case -- most `line_status_history` rows repeat the
/// previous severity) and a skipped undecodable row must BOTH let the
/// watermark move past them. `run_cycle` previously took `max` over the
/// CANDIDATE ids alone, so a cycle that found no candidate at all left the
/// cursor where it was and re-scanned the same rows on every subsequent
/// cycle for as long as no transition ever occurred.
///
/// Bounded (DB2-24): reads at most `batch_rows` rows above `since_id`, in id
/// order. The anchor/`LAG` reasoning above still holds for a batch: it is
/// the lowest `batch_rows` ids above the cursor, so per line it is still a
/// contiguous run from the anchor onward. The returned [`PollWindow`] says
/// how far the batch reached; see [`advance_cursor_with_grace_bounded`].
#[cfg(test)]
pub(crate) async fn poll_line_candidates(
    pool: &PgPool,
    since_id: i64,
    batch_rows: i64,
) -> anyhow::Result<(Vec<LineCandidate>, PollWindow)> {
    poll_line_candidates_with_max_age(pool, since_id, batch_rows, None).await
}

/// [`poll_line_candidates`] with the stale-history skip (ingest plan 3c.4,
/// decision D13; `LINE_HISTORY_MAX_AGE_SECS`, `None` when it is `0`).
///
/// Once the ingest-writer applies `TfL` snapshots from its stream, a
/// `line_status_history` row's `computed_at` is the snapshot's
/// `produced_at`, not the time it was written: a backlog applied after a
/// writer outage lands as a burst of rows stamped minutes or hours ago.
/// Pushing each of their transitions now would announce disruptions that
/// may be long over. So a row whose `computed_at` is older than `max_age`
/// (by the database's clock) is **skipped**: never a candidate, counted in
/// `notifier_line_history_skipped_total{reason="stale"}`. It still
///
/// - moves the cursor past it (it is in the [`PollWindow`] like any other
///   row), and
/// - is the "previous" status of the next row of its line (the `LAG` runs
///   over every row, stale or not), so a fresh row is compared with the
///   newest status, not with whatever preceded the burst.
///
/// The same skip also drops the changes a notifier outage longer than
/// `max_age` left behind; that is accepted (plan 3c.4).
#[expect(
    clippy::cast_possible_wrap,
    reason = "collection lengths stay far below i64::MAX"
)]
pub(crate) async fn poll_line_candidates_with_max_age(
    pool: &PgPool,
    since_id: i64,
    batch_rows: i64,
    max_age: Option<chrono::Duration>,
) -> anyhow::Result<(Vec<LineCandidate>, PollWindow)> {
    // Whole seconds as float8 (`make_interval`'s `secs`); NULL turns the
    // skip off.
    #[expect(
        clippy::cast_precision_loss,
        reason = "a max age in seconds is far below f64's exact-integer range"
    )]
    let max_age_secs: Option<f64> = max_age.map(|age| age.num_seconds() as f64);
    // The head first: a batch that then comes back short has read every row
    // at or below it.
    let head: Option<i64> =
        sqlx::query_scalar("SELECT MAX(id) FROM line_status_history WHERE id > $1")
            .bind(since_id)
            .fetch_one(pool)
            .await?;
    let rows = sqlx::query_as::<_, LineHistoryRow>(
        "WITH candidates AS ( \
             SELECT id, line_id, statuses, computed_at FROM line_status_history \
             WHERE id > $1 ORDER BY id LIMIT $2 \
         ), \
         anchors AS ( \
             SELECT DISTINCT ON (line_id) id, line_id, statuses, computed_at \
             FROM line_status_history \
             WHERE id <= $1 AND line_id IN (SELECT DISTINCT line_id FROM candidates) \
             ORDER BY line_id, id DESC \
         ), \
         combined AS ( \
             SELECT id, line_id, statuses, computed_at FROM candidates \
             UNION ALL \
             SELECT id, line_id, statuses, computed_at FROM anchors \
         ), \
         windowed AS ( \
             SELECT id, line_id, statuses, computed_at, \
                    LAG(statuses) OVER (PARTITION BY line_id ORDER BY id) AS previous_statuses \
             FROM combined \
         ) \
         SELECT id, line_id, statuses, previous_statuses, \
                COALESCE($3::float8 IS NOT NULL \
                         AND computed_at < now() - make_interval(secs => $3::float8), \
                         false) AS stale \
         FROM windowed \
         WHERE id > $1 \
         ORDER BY id",
    )
    .bind(since_id)
    .bind(batch_rows)
    .bind(max_age_secs)
    .fetch_all(pool)
    .await?;

    let batch_max_id = rows.iter().map(|row| row.id).max().unwrap_or(since_id);
    let window = PollWindow {
        observed_max_id: head.unwrap_or(since_id).max(batch_max_id),
        read_through: (rows.len() as i64 >= batch_rows).then_some(batch_max_id),
    };
    let mut stale: u64 = 0;
    let candidates = rows
        .into_iter()
        .filter(|row| {
            if row.stale {
                stale += 1;
                tracing::debug!(
                    line_status_history_id = row.id,
                    line_id = crate::log_line_id(&row.line_id),
                    "skipping a line_status_history row older than LINE_HISTORY_MAX_AGE_SECS"
                );
            }
            !row.stale
        })
        .filter_map(line_candidate_from_row)
        .collect();
    if stale > 0 {
        tracing::info!(
            stale,
            "skipped stale line_status_history rows (computed_at older than \
             LINE_HISTORY_MAX_AGE_SECS); the cursor moves past them"
        );
        metrics::counter!(
            ds_runtime::metrics::metric_name(LINE_HISTORY_SKIPPED_METRIC),
            "reason" => "stale"
        )
        .increment(stale);
    }
    Ok((candidates, window))
}

pub(crate) struct TrainCandidate {
    pub tracked_train_id: i64,
    /// `train_subscriptions.public_id`: the id the push's URL and tag use
    /// (DS-534). The numeric id above stays the key of every state row.
    pub tracked_train_public_id: String,
    pub trains_id: i64,
    pub user_id: String,
    pub new_rank: u8,
    pub previous_rank: u8,
    /// The delay at this subscriber's own stop, against the public
    /// timetable ([`subscriber_stop_delays`]) -- what `new_rank` was judged
    /// on and what the push says.
    pub delay_minutes: Option<i32>,
}

/// One subscriber of a train and the stop they get off at: the destination
/// of their first unfinished journey leg on it (the same leg
/// [`journey_leg_for_train_subscription`] reads for the push copy), else the
/// subscription's pin destination.
#[derive(sqlx::FromRow)]
struct Subscriber {
    id: i64,
    public_id: String,
    user_id: String,
    stop_crs: Option<String>,
    /// The subscriber's `notification_preferences` (DS-153): their delay
    /// and cancellation switches (TRUE without a row) and their own delay
    /// threshold (NULL without one: the caller's default).
    train_delay: bool,
    train_cancel: bool,
    delay_threshold_minutes: Option<i16>,
}

/// The threshold a user's train delays are judged at: their own
/// `notification_preferences.delay_threshold_minutes`, else `default`
/// (`TRAIN_DELAY_THRESHOLD_MINUTES`).
pub(crate) fn user_delay_threshold(own: Option<i16>, default: i32) -> i32 {
    own.map_or(default, i32::from)
}

/// Whether a user's per-type switches let a push at `rank` through
/// (`train_severity_rank`: 2 cancelled, 1 delayed).
pub(crate) fn train_rank_enabled(rank: u8, train_delay: bool, train_cancel: bool) -> bool {
    match rank {
        2 => train_cancel,
        1 => train_delay,
        _ => true,
    }
}

/// The delay at each subscriber's own stop, measured against the PUBLIC
/// timetable (design doc §9 decision 2): measured once the train has
/// reported there, forecast from TRUST's running delay before then. See
/// `common::public_delay`. The 15-minute threshold therefore means "15
/// minutes late against the public timetable where you get off", not "15
/// minutes late against the working timetable wherever the train last
/// reported". The CORPUS crosswalk fallback is not used here (it is an
/// api-only setting); every bookable station resolves without it.
async fn subscriber_stop_delays(
    pool: &PgPool,
    trains_id: i64,
    train: Option<&(String, chrono::NaiveDate)>,
    working_delay_minutes: Option<i32>,
    subscribers: &[Subscriber],
) -> anyhow::Result<Vec<Option<i32>>> {
    let Some((train_uid, service_date)) = train else {
        return Ok(vec![working_delay_minutes; subscribers.len()]);
    };
    let targets: Vec<common::public_delay::db::StopDelayTarget> = subscribers
        .iter()
        .map(|subscriber| common::public_delay::db::StopDelayTarget {
            trains_id,
            train_uid: train_uid.clone(),
            service_date: *service_date,
            stop_crs: subscriber
                .stop_crs
                .as_deref()
                .map(str::trim)
                .filter(|crs| !crs.is_empty())
                .map(str::to_uppercase),
            working_delay_minutes,
        })
        .collect();
    Ok(common::public_delay::db::stop_delays(pool, &targets, false)
        .await?
        .into_iter()
        .map(|delay| delay.map(|delay| delay.minutes))
        .collect())
}

/// The CTEs both [`candidates_for_trains_id`] and the push copy's
/// [`JOURNEY_LEG_CONTEXT_SQL`] read, so they agree on which leg a rider is
/// on (DS-955). `train` is a SQL scalar expression for the train's id
/// (`$1`, or the subscription's `trains_id`). They define:
///
/// * `ev`: the train's ARRIVAL and DEPARTURE reports summarised per station
///   (`crs` trimmed and upper-cased: first DEPARTURE, last ARRIVAL and last
///   report of either kind, the last two not after now), read once;
/// * `unit`: one row per leg bound to one of the train's subscriptions
///   (`sub_id`, `leg_id`, `ord` = `leg_order`, `leg_dest`, `finished`), or
///   one row for a subscription with no leg (a pin: `leg_id` NULL, judged
///   on its pin stops). Materialised, so each leg is judged once however
///   often it is read. `ord` is `leg_order`, which is only ordered within
///   a journey: a subscription reused across two journeys compares it
///   arbitrarily (accepted);
/// * `calls`: see [`picked_call_ctes`].
///
/// A leg is `finished` when
///
/// 1. the train reported an ARRIVAL at the leg's destination (as the api's
///    `travel_order::train_arrived_sql`: `loc_crs` normalised,
///    `actual_timestamp <= now()`), or a DEPARTURE there when the
///    destination is neither the leg's origin nor the train's own origin
///    (a loop must show its real ARRIVAL), at or after the leg's lower
///    bound: its origin's first reported DEPARTURE, else the
///    subscription's `pin_scheduled_departure` when the leg starts at the
///    pin's origin. (`journey_legs.planned_departure` is only written for
///    untracked legs, which have no subscription, so it is not used; the
///    pin's scheduled departure is copied from the train's origin
///    departure, so it applies only to a leg starting at the train's
///    origin.) With neither, the leg is never finished from movements: a
///    mid-route leg whose origin departure is unreported stays live (the
///    safe direction), and a loop service or a stop called twice is not
///    finished by an earlier visit. When the leg stores the call picked at
///    a destination the train calls at twice, a report there counts only
///    from that call on instead ([`picked_call_ctes`]). Known limitations:
///    with no call stored, a rider boarding at
///    the SECOND visit of a stop the train calls at twice can be finished
///    by an arrival between the visits; and with `trains.origin_crs` NULL
///    or wrong, or a loop whose destination precedes the pin origin on the
///    route with the origin departure unreported and the train late, a
///    legacy pin (a subscription with no leg) can be finished before it
///    boards (rare; journey-leg subscriptions cannot hit it); or
/// 2. the api recorded the leg's outcome (`final_recorded_at`) and the
///    leg's service date is before London's yesterday. The api's sweep can
///    record an overnight or loop leg right after the origin departure, so
///    a recorded outcome is not trusted while the train can still be
///    running (a service date of yesterday is still running after
///    midnight). For a single-leg subscription it is nearly redundant with
///    (1); it adds the case where the destination comes from the train's
///    own route (`trains.destination_crs`).
fn leg_state_ctes(train: &str) -> String {
    let (calls, picked, reported) = picked_call_ctes(train);
    format!(
        "ev AS MATERIALIZED ( \
             SELECT UPPER(BTRIM(e.loc_crs)) AS crs, \
                    MIN(e.actual_timestamp) FILTER (WHERE e.event_type = 'DEPARTURE') AS first_dep, \
                    MAX(e.actual_timestamp) FILTER (WHERE e.event_type = 'ARRIVAL' \
                                                      AND e.actual_timestamp <= now()) AS last_arr, \
                    MAX(e.actual_timestamp) FILTER (WHERE e.actual_timestamp <= now()) AS last_any \
             FROM train_movement_events e \
             WHERE e.trains_id = ({train}) AND e.event_type IN ('ARRIVAL', 'DEPARTURE') \
               AND e.loc_crs IS NOT NULL AND e.actual_timestamp IS NOT NULL \
             GROUP BY 1), \
         raw AS ( \
             SELECT ts.id AS sub_id, jl.id AS leg_id, COALESCE(jl.leg_order, 0) AS ord, \
                    jl.destination_crs AS leg_dest, \
                    UPPER(BTRIM(COALESCE(jl.origin_crs, ts.pin_origin_crs))) AS o, \
                    UPPER(BTRIM(COALESCE(jl.destination_crs, ts.pin_destination_crs))) AS d, \
                    jl.service_date AS sd, jl.final_recorded_at AS rec, \
                    jl.booked_arrival AS picked_arrival, \
                    CASE WHEN UPPER(BTRIM(COALESCE(jl.origin_crs, ts.pin_origin_crs))) \
                              = UPPER(BTRIM(ts.pin_origin_crs)) \
                         THEN ts.pin_scheduled_departure END AS sched \
             FROM train_subscriptions ts \
             JOIN journey_legs jl ON jl.train_subscription_id = ts.id \
             WHERE ts.trains_id = ({train}) \
             UNION ALL \
             SELECT ts.id, NULL::bigint, 0, NULL::text, \
                    UPPER(BTRIM(ts.pin_origin_crs)), UPPER(BTRIM(ts.pin_destination_crs)), \
                    (SELECT t.service_date FROM trains t WHERE t.id = ts.trains_id), \
                    NULL::timestamptz, NULL::timestamptz, ts.pin_scheduled_departure \
             FROM train_subscriptions ts \
             WHERE ts.trains_id = ({train}) \
               AND NOT EXISTS (SELECT 1 FROM journey_legs jl \
                               WHERE jl.train_subscription_id = ts.id)), \
         {calls}, \
         unit AS MATERIALIZED ( \
             SELECT r.sub_id, r.leg_id, r.ord, r.leg_dest, \
                    (CASE WHEN p.at IS NOT NULL THEN {reported} ELSE \
                     COALESCE(r.d IS NOT NULL AND b.lower_bound IS NOT NULL AND EXISTS ( \
                         SELECT 1 FROM ev a \
                         WHERE a.crs = r.d \
                           AND (a.last_arr >= b.lower_bound \
                                OR (a.last_any >= b.lower_bound \
                                    AND r.d <> COALESCE(r.o, '') \
                                    AND r.d IS DISTINCT FROM \
                                        (SELECT UPPER(BTRIM(t.origin_crs)) FROM trains t \
                                         WHERE t.id = ({train}))))), FALSE) END \
                     OR COALESCE(r.rec IS NOT NULL \
                                 AND r.sd < (now() AT TIME ZONE 'Europe/London')::date - 1, \
                                 FALSE)) AS finished \
             FROM raw r \
             CROSS JOIN LATERAL ( \
                 SELECT COALESCE((SELECT d.first_dep FROM ev d WHERE d.crs = r.o), \
                                 r.sched) AS lower_bound) b \
             {picked})"
    )
}

/// How [`leg_state_ctes`] reads a leg that stores the call picked at its
/// destination (`journey_legs.booked_arrival`, Distant-Signal/distant-signal#501),
/// as three pieces of SQL:
///
/// * the CTE `calls`: the train's published timetable calls (`crs`, `seq`, and
///   when it is booked `at` each and `leaves` it), read only when one of the
///   legs stores a call;
/// * the join `p`: the destination's call that was picked (`at`), and when the
///   train is booked to leave its call there before that one (`before`). It is
///   the call within 30 minutes of the stored time and less than half as far
///   from it as any other. Only calls after the train's first one at the leg's
///   origin are looked at, when it has one: nobody gets off before they board.
///   No row when that leaves one call, when no call is clearly the one
///   (another train's times, a big retiming) or when the timetable is no
///   longer held: the leg then keeps the rule for one with nothing stored;
/// * the test that the train has reported at that call or a later one there: a
///   report belongs to the call its own planned time is nearer to, so an
///   earlier call's never counts, however late the train is.
///
/// This is simpler than ds-api's `booked_call`, which also reads the stored
/// departure and the calls held when the train was first tracked. Two limits
/// follow:
///
/// * after a retiming, a rider who boards before both calls and picked the
///   later one can be read as having picked the earlier, when that is now
///   clearly nearer to the stored time. The leg then ends there, as it does
///   with nothing stored;
/// * a report with no planned time never ends a leg when the train calls there
///   before the picked call, so its pushes go on until a report with one, or
///   until the outcome recorded for the leg ends it.
///
/// Times in the hour that repeats when the clocks go back are read as the
/// second one, so a call in it may not be found.
fn picked_call_ctes(train: &str) -> (String, &'static str, String) {
    let calls = format!(
        "calls AS MATERIALIZED ( \
             SELECT x.crs, c.seq, \
                    (c.service_date + c.day_offset::int + COALESCE(c.booked_arrival, c.booked_departure)) \
                        AT TIME ZONE 'Europe/London' AS at, \
                    (c.service_date + c.day_offset::int \
                         + CASE WHEN c.booked_departure < c.booked_arrival THEN 1 ELSE 0 END \
                         + COALESCE(c.booked_departure, c.booked_arrival)) \
                        AT TIME ZONE 'Europe/London' AS leaves \
             FROM trains t \
             JOIN schedule_calling_points_full c \
               ON c.service_date = t.service_date AND c.uid = t.train_uid \
             JOIN LATERAL ( \
                 SELECT UPPER(BTRIM(m.crs)) AS crs FROM ( \
                     SELECT crs, 1 AS priority FROM tiploc_crs WHERE tiploc = UPPER(TRIM(c.tiploc)) \
                     UNION ALL \
                     SELECT crs, 2 FROM stanox_crs WHERE tiploc = UPPER(TRIM(c.tiploc))) m \
                 ORDER BY m.priority LIMIT 1) x ON TRUE \
             WHERE t.id = ({train}) \
               AND EXISTS (SELECT 1 FROM raw WHERE raw.picked_arrival IS NOT NULL) \
               AND COALESCE(c.booked_arrival, c.booked_departure) IS NOT NULL)"
    );
    let picked = "CROSS JOIN LATERAL ( \
                 SELECT COALESCE(MIN(f.seq), -1) AS seq FROM calls f WHERE f.crs = r.o) first_board \
             LEFT JOIN LATERAL ( \
                 SELECT c.at, \
                        (SELECT MAX(e.leaves) FROM calls e WHERE e.crs = r.d AND e.seq < c.seq) AS before \
                 FROM calls c \
                 WHERE c.crs = r.d AND c.seq > first_board.seq \
                   AND ABS(EXTRACT(EPOCH FROM c.at - r.picked_arrival)) <= 1800 \
                   AND EXISTS (SELECT 1 FROM calls o \
                               WHERE o.crs = r.d AND o.seq > first_board.seq AND o.seq <> c.seq) \
                   AND NOT EXISTS ( \
                       SELECT 1 FROM calls o \
                       WHERE o.crs = r.d AND o.seq > first_board.seq AND o.seq <> c.seq \
                         AND ABS(EXTRACT(EPOCH FROM o.at - r.picked_arrival)) \
                             <= 2 * ABS(EXTRACT(EPOCH FROM c.at - r.picked_arrival)))) p ON TRUE";
    let reported = format!(
        "EXISTS ( \
             SELECT 1 FROM train_movement_events e \
             WHERE e.trains_id = ({train}) AND e.event_type IN ('ARRIVAL', 'DEPARTURE') \
               AND UPPER(BTRIM(e.loc_crs)) = r.d AND e.actual_timestamp <= now() \
               AND (p.before IS NULL OR e.planned_timestamp > p.before + (p.at - p.before) / 2))"
    );
    (calls, picked, reported)
}

/// The subscribers of train `trains_id` still to be told about it: one per
/// user, none whose legs are all finished (see [`candidates_for_trains_id`]).
async fn live_subscribers(pool: &PgPool, trains_id: i64) -> anyhow::Result<Vec<Subscriber>> {
    // One subscriber per USER, not per subscription: a user can hold two
    // live subscriptions on one physical train (a pin tracked on its own
    // that resolved to the same train as one of their journey legs), and
    // one train's delay must reach them once. The journey leg's
    // subscription wins, as `GET /Train/mine` folds the other into the
    // journey too (`TrackedTrainListItem::journey_ids`); then the oldest,
    // so the choice, and the cooldown state it reads, stays put. The
    // finished check follows that one pick: were it applied first, a pin
    // on the same train would take over the moment the leg finished and
    // push the rider a second time for one ride.
    let ctes = leg_state_ctes("$1");
    let subscribers: Vec<Subscriber> = sqlx::query_as(&format!(
        "WITH {ctes} \
         SELECT s.id, s.public_id, s.user_id, s.stop_crs, s.train_delay, s.train_cancel, \
                s.delay_threshold_minutes \
         FROM (SELECT DISTINCT ON (ts.user_id) ts.id, ts.public_id, ts.user_id, \
                COALESCE((SELECT u.leg_dest FROM unit u \
                          WHERE u.sub_id = ts.id AND NOT u.finished \
                          ORDER BY u.ord, u.leg_id LIMIT 1), \
                         ts.pin_destination_crs) AS stop_crs, \
                COALESCE(np.train_delay, TRUE) AS train_delay, \
                COALESCE(np.train_cancel, TRUE) AS train_cancel, \
                np.delay_threshold_minutes, \
                NOT EXISTS (SELECT 1 FROM unit u \
                            WHERE u.sub_id = ts.id AND NOT u.finished) AS finished \
         FROM train_subscriptions ts \
         LEFT JOIN notification_preferences np ON np.user_id = ts.user_id \
         WHERE ts.trains_id = $1 AND ts.notifications_enabled \
           AND (np.user_id IS NULL OR np.train_delay OR np.train_cancel) \
         ORDER BY ts.user_id, \
                  EXISTS (SELECT 1 FROM journey_legs jl WHERE jl.train_subscription_id = ts.id) DESC, \
                  ts.id) s \
         WHERE NOT s.finished"
    ))
    .bind(trains_id)
    .fetch_all(pool)
    .await?;
    Ok(subscribers)
}

/// The per-`trains_id` candidate-building body Task 12's `poll_train_candidates`
/// already had, extracted so Task 18's forward-queue cycle can reuse it
/// without a second, divergent copy of the cooldown/escalation lookup. One
/// `trains_id` can have MANY independent subscribers (`tracked_trains`
/// rows); this fans out to every one of them -- one per user, see the
/// subscriber query -- each judged by its OWN
/// cooldown/escalation state in `train_notification_state` (still keyed by
/// `(user_id, tracked_train_id)` -- unchanged, since that's still each
/// user's own private escalation history for their own subscription row).
///
/// `AND notifications_enabled` on the subscriber query: 2026-09 security/
/// bug review finding (Medium) -- `train_subscriptions.notifications_enabled`
/// existed in the schema since `20260906100000_trains.sql` but was never
/// actually consulted anywhere before this fix, so it was pure dead
/// weight. The API's `journeys::set_leg_train_subscription` (a "Change
/// train" re-pick) now sets it `FALSE` on a leg's old subscription once it
/// becomes unreferenced, specifically so that subscription stops
/// generating notifications -- this filter is the other, equally
/// necessary half of that fix: without it, a deactivated subscription
/// would still show up here and get notified exactly as before.
///
/// A rider whose every leg on this train is finished gets no candidate
/// (DS-955): the train's later cancellation, delay or early termination is
/// not theirs. What finishes a leg, and its known limitation, is on
/// [`leg_state_ctes`]. One subscription can carry several legs (the api
/// reuses a subscription per user and train): it stays live until the last
/// is finished, and the delay is judged at the first unfinished leg's
/// destination (by `leg_order`, then id), the same leg the push copy names
/// ([`JOURNEY_LEG_CONTEXT_SQL`]). A subscription with no leg is a pin,
/// judged as one leg on its pin stops. A delay that first crosses the
/// threshold on the arrival report itself is not pushed: the rider is
/// already there, and an "arrived N minutes late" message belongs on an
/// explicit Delay Repay path.
///
/// Per-user settings (DS-153, `notification_preferences`): each subscriber's
/// own `delay_threshold_minutes` replaces `delay_threshold_minutes` (the
/// default) for them, and their `train_delay`/`train_cancel` switches drop
/// a candidate of that kind.
pub(crate) async fn candidates_for_trains_id(
    pool: &PgPool,
    trains_id: i64,
    delay_threshold_minutes: i32,
) -> anyhow::Result<Vec<TrainCandidate>> {
    let current = sqlx::query(
        "SELECT cs.status, cs.delay_minutes, tr.train_uid, tr.service_date \
         FROM train_current_state cs LEFT JOIN trains tr ON tr.id = cs.trains_id \
         WHERE cs.trains_id = $1",
    )
    .bind(trains_id)
    .fetch_optional(pool)
    .await?;
    let Some(current) = current else {
        return Ok(Vec::new());
    }; // no current-state row yet -- nothing to compare

    let status: String = current.try_get("status")?;
    // TRUST's running delay, against the working timetable: only the input
    // to each subscriber's public-time delay below.
    let working_delay_minutes: Option<i32> = current.try_get("delay_minutes")?;
    let train_uid: Option<String> = current.try_get("train_uid")?;
    let service_date: Option<chrono::NaiveDate> = current.try_get("service_date")?;
    let train = train_uid.zip(service_date);

    let subscribers = live_subscribers(pool, trains_id).await?;
    let delays = subscriber_stop_delays(
        pool,
        trains_id,
        train.as_ref(),
        working_delay_minutes,
        &subscribers,
    )
    .await?;
    let mut candidates = Vec::new();
    for (subscriber, delay_minutes) in subscribers.into_iter().zip(delays) {
        let tracked_train_id = subscriber.id;
        let tracked_train_public_id = subscriber.public_id;
        let user_id = subscriber.user_id;
        let delay_threshold_minutes =
            user_delay_threshold(subscriber.delay_threshold_minutes, delay_threshold_minutes);
        let new_rank = train_severity_rank(&status, delay_minutes, delay_threshold_minutes);
        // The user turned this kind of push off: nothing is decided, so a
        // later push of a kind they want still escalates from what they
        // were last sent.
        if !train_rank_enabled(new_rank, subscriber.train_delay, subscriber.train_cancel) {
            continue;
        }

        let previous = sqlx::query(
            "SELECT last_notified_status, last_notified_delay_minutes \
             FROM train_notification_state WHERE user_id = $1 AND tracked_train_id = $2",
        )
        .bind(&user_id)
        .bind(tracked_train_id)
        .fetch_optional(pool)
        .await?;
        let previous_rank = match previous {
            None => 0, // Task 3's design note: no cold-start guard for trains
            Some(previous) => {
                let previous_status: String = previous.try_get("last_notified_status")?;
                let previous_delay: Option<i32> =
                    previous.try_get("last_notified_delay_minutes")?;
                train_severity_rank(&previous_status, previous_delay, delay_threshold_minutes)
            }
        };

        if crate::decision::decide_train_notification(previous_rank, new_rank)
            == crate::decision::NotifyDecision::NotifyNow
        {
            candidates.push(TrainCandidate {
                tracked_train_id,
                tracked_train_public_id,
                trains_id,
                user_id,
                new_rank,
                previous_rank,
                delay_minutes,
            });
        }
    }
    Ok(candidates)
}

/// One subscriber to push a predicted late start to (DS-127).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PredictedStartCandidate {
    pub tracked_train_id: i64,
    /// `train_subscriptions.public_id` (DS-534), for the push's URL and tag.
    pub tracked_train_public_id: String,
    pub trains_id: i64,
    pub user_id: String,
    pub previous_rank: u8,
    /// The predicted late start, in minutes (high confidence only).
    pub late_minutes: i32,
}

#[derive(sqlx::FromRow)]
struct PredictedStartSubscriber {
    id: i64,
    public_id: String,
    user_id: String,
    trains_id: i64,
    train_uid: String,
    service_date: chrono::NaiveDate,
    last_notified_status: Option<String>,
    last_notified_delay_minutes: Option<i32>,
    /// The subscriber's own threshold (DS-153), NULL for the default.
    delay_threshold_minutes: Option<i16>,
}

/// The subscribers to push a predicted late start to now (DS-127, spec
/// decision Q2): every enabled subscription (one per user and train, the
/// journey leg's first, as [`candidates_for_trains_id`] picks) whose train
/// departs within the prediction horizon (by `schedule_turnarounds`, or,
/// for a train only Darwin's live next-working link knows (DS-152), by its
/// date and then the prediction's own departure) and has no TRUST report yet,
/// whose prediction is `high` confidence at or above
/// `delay_threshold_minutes` (the subscriber's own threshold when they set
/// one, DS-153), and whose last push for it was below the "delayed" rank.
/// A subscriber with `notification_preferences.predicted_start` off is
/// left out. The push records itself in `train_notification_state`
/// like a delay push, so the delay push that follows when TRUST reports the
/// same lateness is not sent again, and a cancellation still is.
pub(crate) async fn predicted_start_candidates(
    pool: &PgPool,
    delay_threshold_minutes: i32,
    now: DateTime<Utc>,
) -> anyhow::Result<Vec<PredictedStartCandidate>> {
    use ds_store::trains::predicted_start::{self, Confidence};

    let subscribers: Vec<PredictedStartSubscriber> = sqlx::query_as(
        "SELECT DISTINCT ON (ts.user_id, ts.trains_id) ts.id, ts.public_id, ts.user_id, ts.trains_id, \
                tr.train_uid, tr.service_date, \
                ns.last_notified_status, ns.last_notified_delay_minutes, \
                np.delay_threshold_minutes \
         FROM trains tr \
         JOIN train_subscriptions ts ON ts.trains_id = tr.id AND ts.notifications_enabled \
         LEFT JOIN schedule_turnarounds st \
           ON st.uid = tr.train_uid AND st.service_date = tr.service_date \
         LEFT JOIN notification_preferences np ON np.user_id = ts.user_id \
         LEFT JOIN train_current_state cs ON cs.trains_id = tr.id \
         LEFT JOIN train_notification_state ns \
           ON ns.user_id = ts.user_id AND ns.tracked_train_id = ts.id \
         WHERE ((st.departs_at > $1 AND st.departs_at <= $1 + $2::interval) \
                OR (st.uid IS NULL \
                    AND tr.service_date BETWEEN ($1 AT TIME ZONE 'Europe/London')::date - 1 \
                                            AND ($1 AT TIME ZONE 'Europe/London')::date + 1 \
                    AND EXISTS (SELECT 1 FROM darwin_previous_workings dp \
                                WHERE dp.service_date = tr.service_date \
                                  AND dp.uid = tr.train_uid))) \
           AND (cs.status IS NULL OR cs.status = 'awaiting_activation') \
           AND cs.delay_minutes IS NULL \
           AND COALESCE(np.predicted_start, TRUE) \
         ORDER BY ts.user_id, ts.trains_id, \
                  EXISTS (SELECT 1 FROM journey_legs jl WHERE jl.train_subscription_id = ts.id) DESC, \
                  ts.id",
    )
    .bind(now)
    .bind(format!("{} seconds", predicted_start::HORIZON.num_seconds()))
    .fetch_all(pool)
    .await?;
    if subscribers.is_empty() {
        return Ok(Vec::new());
    }
    let mut trains: Vec<(String, chrono::NaiveDate)> = subscribers
        .iter()
        .map(|s| (s.train_uid.clone(), s.service_date))
        .collect();
    trains.sort();
    trains.dedup();
    let predictions = predicted_start::predict_for_trains(pool, &trains, now).await?;
    let mut candidates = Vec::new();
    for subscriber in subscribers {
        let Some(prediction) =
            predictions.get(&(subscriber.train_uid.clone(), subscriber.service_date))
        else {
            continue;
        };
        // A train linked only by Darwin (DS-152) was picked by its date, not
        // its departure: push only before it departs (the prediction
        // itself already waits for the horizon).
        if prediction.departs_at <= now {
            continue;
        }
        let Some(late_minutes) = prediction
            .late_minutes
            .filter(|_| prediction.confidence == Confidence::High)
        else {
            continue;
        };
        let threshold =
            user_delay_threshold(subscriber.delay_threshold_minutes, delay_threshold_minutes);
        let new_rank = train_severity_rank("awaiting_activation", Some(late_minutes), threshold);
        let previous_rank = match subscriber.last_notified_status.as_deref() {
            None => 0,
            Some(status) => {
                train_severity_rank(status, subscriber.last_notified_delay_minutes, threshold)
            }
        };
        if crate::decision::decide_train_notification(previous_rank, new_rank)
            == crate::decision::NotifyDecision::NotifyNow
        {
            candidates.push(PredictedStartCandidate {
                tracked_train_id: subscriber.id,
                tracked_train_public_id: subscriber.public_id,
                trains_id: subscriber.trains_id,
                user_id: subscriber.user_id,
                previous_rank,
                late_minutes,
            });
        }
    }
    Ok(candidates)
}

/// Watermark now advances over `train_movement_events.trains_id` (Task 9),
/// the shared, per-physical-train identity -- NOT `tracked_train_id`, which
/// stops being written by new events as of Task 11.
///
/// Since `trust-backlog-consumer` started writing `train_movement_events`
/// for every train touched NATIONALLY (not just tracked ones), a plain
/// `SELECT DISTINCT trains_id ... WHERE id > $1` here would return every
/// train touched since the watermark -- almost all with zero subscribers,
/// each then costing >= 2 more sequential round trips in
/// `candidates_for_trains_id` for nothing. The `JOIN` below pushes the
/// "does this train have a subscriber at all" filter into this one query,
/// so a `trains_id` with zero rows in `train_subscriptions` never reaches
/// `candidates_for_trains_id` in the first place -- a pure query-efficiency
/// change, the per-subscriber cooldown/escalation join in
/// `candidates_for_trains_id` below is untouched.
///
/// Bounded (DB2-24): considers at most `batch_rows` event ids above
/// `since_id`; see [`PollWindow`].
pub(crate) async fn poll_train_candidates(
    pool: &PgPool,
    since_id: i64,
    delay_threshold_minutes: i32,
    batch_rows: i64,
) -> anyhow::Result<(Vec<TrainCandidate>, PollWindow)> {
    // The watermark must advance past EVERY event since $1 (subscribed or
    // not), or unsubscribed-train events would be re-scanned by the
    // `touched` query below forever -- so this is deliberately computed
    // over the whole table, NOT joined/filtered by subscriber the way
    // `touched` is. `None` (no rows at all past $1) means don't move the
    // cursor.
    let max_id: Option<i64> =
        sqlx::query_scalar("SELECT MAX(id) FROM train_movement_events WHERE id > $1")
            .bind(since_id)
            .fetch_one(pool)
            .await?;
    let Some(max_id) = max_id else {
        return Ok((
            Vec::new(),
            PollWindow {
                observed_max_id: since_id,
                read_through: None,
            },
        ));
    };
    let read_through = batch_end(pool, "train_movement_events", since_id, batch_rows).await?;

    let touched: Vec<i64> = sqlx::query_scalar(
        "SELECT DISTINCT tme.trains_id FROM train_movement_events tme \
         JOIN train_subscriptions ts ON ts.trains_id = tme.trains_id \
         WHERE tme.id > $1 AND ($2::bigint IS NULL OR tme.id <= $2) \
           AND tme.trains_id IS NOT NULL",
    )
    .bind(since_id)
    .bind(read_through)
    .fetch_all(pool)
    .await?;

    let mut candidates = Vec::new();
    for trains_id in touched {
        candidates
            .extend(candidates_for_trains_id(pool, trains_id, delay_threshold_minutes).await?);
    }
    Ok((
        candidates,
        PollWindow {
            observed_max_id: max_id,
            read_through,
        },
    ))
}

/// The id of the `batch_rows`-th row above `since_id` in `table` (a
/// constant, never user input), or `None` when there are fewer rows than
/// that -- i.e. where a full batch ends. An index-only walk of `batch_rows`
/// primary-key entries.
async fn batch_end(
    pool: &PgPool,
    table: &'static str,
    since_id: i64,
    batch_rows: i64,
) -> anyhow::Result<Option<i64>> {
    let end = sqlx::query_scalar(&format!(
        "SELECT id FROM {table} WHERE id > $1 ORDER BY id OFFSET $2 LIMIT 1"
    ))
    .bind(since_id)
    .bind(batch_rows.max(1) - 1)
    .fetch_optional(pool)
    .await?;
    Ok(end)
}

/// The forward queue's own watermark poll -- same shape as
/// `poll_train_candidates`'s own `train_movement_events` watermark, over
/// `notifier_forward_queue` instead. Advanced via its own, separate
/// `notifier_cursor` row (name `"notifier_forward_queue"`), independent of
/// the `"train_movement_events"` cursor `poll_train_candidates` advances.
///
/// Bounded (DB2-24): considers at most `batch_rows` queue ids above
/// `since_id`; see [`PollWindow`].
pub(crate) async fn poll_forward_queue(
    pool: &PgPool,
    since_id: i64,
    batch_rows: i64,
) -> anyhow::Result<(Vec<i64>, PollWindow)> {
    let max_id: Option<i64> =
        sqlx::query_scalar("SELECT MAX(id) FROM notifier_forward_queue WHERE id > $1")
            .bind(since_id)
            .fetch_one(pool)
            .await?;
    let Some(max_id) = max_id else {
        return Ok((
            Vec::new(),
            PollWindow {
                observed_max_id: since_id,
                read_through: None,
            },
        ));
    };
    let read_through = batch_end(pool, "notifier_forward_queue", since_id, batch_rows).await?;
    let touched: Vec<i64> = sqlx::query_scalar(
        "SELECT DISTINCT trains_id FROM notifier_forward_queue \
         WHERE id > $1 AND ($2::bigint IS NULL OR id <= $2)",
    )
    .bind(since_id)
    .bind(read_through)
    .fetch_all(pool)
    .await?;
    Ok((
        touched,
        PollWindow {
            observed_max_id: max_id,
            read_through,
        },
    ))
}

/// `notifier_forward_queue_rows`: the rows in `notifier_forward_queue` the
/// notifier has not consumed yet (above its `notifier_forward_queue` cursor),
/// read after every forward-queue cycle. A consumed row stays for
/// [`FORWARD_QUEUE_CONSUMED_KEEP`] and is then deleted by
/// [`prune_consumed_forward_queue`] (DS-425; before it, nothing deleted a row
/// once read, so the table held about `trainsRetentionDays` of consumed
/// signals and these gauges counted them). It also goes when the aggregator
/// prunes its `trains` row (`ON DELETE CASCADE`); it is not archived
/// (decision 2026-10-08). Growing past the chart's threshold is
/// `DistantSignalNotifierForwardQueueLarge`: the notifier is not keeping up.
pub(crate) const FORWARD_QUEUE_ROWS_METRIC: &str = "notifier_forward_queue_rows";
/// `notifier_forward_queue_oldest_age_seconds`: the age of the oldest
/// unconsumed row (`created_at`), 0 while there is none. Long past the
/// trains retention window it means the forward-queue cycle has been stuck
/// (or its cursor lost) for that long; the chart's
/// `DistantSignalNotifierForwardQueueRetentionOverdue`.
pub(crate) const FORWARD_QUEUE_OLDEST_AGE_METRIC: &str =
    "notifier_forward_queue_oldest_age_seconds";
/// `notifier_forward_queue_pruned_total`: consumed rows deleted by
/// [`prune_consumed_forward_queue`].
pub(crate) const FORWARD_QUEUE_PRUNED_METRIC: &str = "notifier_forward_queue_pruned_total";

/// How long a consumed forward-queue row is kept before the notifier deletes
/// it: long enough to look at what a train's last signals were when a push
/// looks wrong, short enough that the table holds a day, not a month.
pub(crate) const FORWARD_QUEUE_CONSUMED_KEEP: chrono::Duration = chrono::Duration::hours(24);

/// At most this many rows one [`prune_consumed_forward_queue`] call deletes,
/// so a first run over a month of consumed rows is a few short statements,
/// not one long one.
const FORWARD_QUEUE_PRUNE_BATCH: i64 = 5_000;

/// Size and oldest row of the unconsumed part of `notifier_forward_queue`;
/// see [`FORWARD_QUEUE_ROWS_METRIC`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ForwardQueueStats {
    pub rows: i64,
    pub oldest_created_at: Option<DateTime<Utc>>,
}

impl ForwardQueueStats {
    /// Seconds since the oldest row was written, 0 for an empty table (or
    /// a row stamped after `now` by a skewed clock).
    pub(crate) fn oldest_age_seconds(&self, now: DateTime<Utc>) -> i64 {
        self.oldest_created_at
            .map_or(0, |oldest| (now - oldest).num_seconds().max(0))
    }
}

/// One scan of the unconsumed rows (above the forward-queue cursor, which
/// is `0` before it has ever advanced): a few hundred at most, so a count
/// every cycle is cheap.
pub(crate) async fn forward_queue_stats(pool: &PgPool) -> anyhow::Result<ForwardQueueStats> {
    let (rows, oldest_created_at): (i64, Option<DateTime<Utc>>) = sqlx::query_as(
        "SELECT count(*), min(created_at) FROM notifier_forward_queue \
         WHERE id > COALESCE((SELECT last_processed_id FROM notifier_cursor \
                              WHERE name = 'notifier_forward_queue'), 0)",
    )
    .fetch_one(pool)
    .await?;
    Ok(ForwardQueueStats {
        rows,
        oldest_created_at,
    })
}

/// Deletes the forward-queue rows the notifier has consumed (at or below its
/// cursor, which only moves past rows it has read and acted on) that are
/// older than `keep` by their `created_at`, at most
/// [`FORWARD_QUEUE_PRUNE_BATCH`] of them. Returns how many went. An
/// unconsumed row is never deleted here, however old.
pub(crate) async fn prune_consumed_forward_queue(
    pool: &PgPool,
    now: DateTime<Utc>,
    keep: chrono::Duration,
) -> anyhow::Result<u64> {
    let result = sqlx::query(
        "DELETE FROM notifier_forward_queue WHERE id IN ( \
             SELECT q.id FROM notifier_forward_queue q \
             WHERE q.id <= COALESCE((SELECT last_processed_id FROM notifier_cursor \
                                     WHERE name = 'notifier_forward_queue'), 0) \
               AND q.created_at < $1 \
             ORDER BY q.id LIMIT $2)",
    )
    .bind(now - keep)
    .bind(FORWARD_QUEUE_PRUNE_BATCH)
    .execute(pool)
    .await?;
    metrics::counter!(ds_runtime::metrics::metric_name(
        FORWARD_QUEUE_PRUNED_METRIC
    ))
    .increment(result.rows_affected());
    Ok(result.rows_affected())
}

/// Sets both forward-queue gauges from `stats`.
#[expect(
    clippy::cast_precision_loss,
    reason = "metric gauges take f64; a row count or an age in seconds stays far below 2^52"
)]
pub(crate) fn publish_forward_queue_stats(stats: &ForwardQueueStats, now: DateTime<Utc>) {
    metrics::gauge!(ds_runtime::metrics::metric_name(FORWARD_QUEUE_ROWS_METRIC))
        .set(stats.rows as f64);
    metrics::gauge!(ds_runtime::metrics::metric_name(
        FORWARD_QUEUE_OLDEST_AGE_METRIC
    ))
    .set(stats.oldest_age_seconds(now) as f64);
}

/// Registers both forward-queue gauges and the pruned counter at 0, so the
/// series exist from startup.
pub(crate) fn register_forward_queue_metrics() {
    metrics::counter!(ds_runtime::metrics::metric_name(
        FORWARD_QUEUE_PRUNED_METRIC
    ))
    .increment(0);
    publish_forward_queue_stats(
        &ForwardQueueStats {
            rows: 0,
            oldest_created_at: None,
        },
        Utc::now(),
    );
}

/// The users to tell about `line_id`'s change: everyone who pinned it with
/// its alerts on (`pinned_lines.notify`), unless they turned line pushes
/// off altogether (`notification_preferences.line_status`, DS-153).
pub(crate) async fn pinned_users_for_line(
    pool: &PgPool,
    line_id: &str,
) -> anyhow::Result<Vec<String>> {
    let rows = sqlx::query_scalar::<_, String>(
        "SELECT pl.user_id FROM pinned_lines pl \
         LEFT JOIN notification_preferences np ON np.user_id = pl.user_id \
         WHERE pl.line_id = $1 AND pl.notify AND COALESCE(np.line_status, TRUE)",
    )
    .bind(line_id)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

#[derive(Debug, sqlx::FromRow)]
struct LineNotificationStateRow {
    last_notified_severity_rank: i16,
    last_notified_at: DateTime<Utc>,
}

#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "severity ranks are 0..=3"
)]
pub(crate) async fn line_notification_state(
    pool: &PgPool,
    user_id: &str,
    line_id: &str,
) -> anyhow::Result<Option<(u8, DateTime<Utc>)>> {
    let row = sqlx::query_as::<_, LineNotificationStateRow>(
        "SELECT last_notified_severity_rank, last_notified_at FROM line_notification_state \
         WHERE user_id = $1 AND line_id = $2",
    )
    .bind(user_id)
    .bind(line_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|row| (row.last_notified_severity_rank as u8, row.last_notified_at)))
}

pub(crate) async fn upsert_line_notification_state(
    pool: &PgPool,
    user_id: &str,
    line_id: &str,
    rank: u8,
    at: DateTime<Utc>,
) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO line_notification_state (user_id, line_id, last_notified_severity_rank, last_notified_at) \
         VALUES ($1, $2, $3, $4) \
         ON CONFLICT (user_id, line_id) DO UPDATE SET \
           last_notified_severity_rank = EXCLUDED.last_notified_severity_rank, last_notified_at = EXCLUDED.last_notified_at",
    )
    .bind(user_id)
    .bind(line_id)
    .bind(i16::from(rank))
    .bind(at)
    .execute(pool)
    .await?;
    Ok(())
}

/// Records a delivered train push. `reason_followup_until` is set for a
/// cancellation push sent without its reason (`cancel_reason`) and cleared
/// (`None`) by every other push, the follow-up included.
pub(crate) async fn upsert_train_notification_state(
    pool: &PgPool,
    user_id: &str,
    tracked_train_id: i64,
    status: &str,
    delay_minutes: Option<i32>,
    at: DateTime<Utc>,
    reason_followup_until: Option<DateTime<Utc>>,
) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO train_notification_state \
           (user_id, tracked_train_id, last_notified_status, last_notified_delay_minutes, \
            last_notified_at, reason_followup_until) \
         VALUES ($1, $2, $3, $4, $5, $6) \
         ON CONFLICT (user_id, tracked_train_id) DO UPDATE SET \
           last_notified_status = EXCLUDED.last_notified_status, \
           last_notified_delay_minutes = EXCLUDED.last_notified_delay_minutes, \
           last_notified_at = EXCLUDED.last_notified_at, \
           reason_followup_until = EXCLUDED.reason_followup_until",
    )
    .bind(user_id)
    .bind(tracked_train_id)
    .bind(status)
    .bind(delay_minutes)
    .bind(at)
    .bind(reason_followup_until)
    .execute(pool)
    .await?;
    Ok(())
}

#[derive(Debug, sqlx::FromRow)]
pub(crate) struct JourneyLegContext {
    /// `journeys.public_id`: the id the website's journey URLs use (DS-534).
    pub journey_public_id: String,
    pub journey_name: Option<String>,
    /// The leg's 1-based position among the journey's legs. Not
    /// `leg_order`, which is never renumbered after a leg is deleted, so a
    /// two-leg journey could otherwise say "Leg 3".
    pub leg_position: i64,
    pub total_legs: i64,
    pub origin_crs: Option<String>,
    pub origin_name: Option<String>,
    pub destination_crs: Option<String>,
    pub destination_name: Option<String>,
    /// The LAST leg's destination: where the whole journey ends, which is
    /// what names a journey with no custom name ("your journey to
    /// Edinburgh"), the same rule the site uses.
    pub journey_destination_crs: Option<String>,
    pub journey_destination_name: Option<String>,
}

/// Finds the journey/leg context for a `train_subscriptions.id`, if one
/// exists -- absent for every legacy tracked train until Phase 1's own
/// migration wraps it in a one-row journey (§7.1 of the design spec), and
/// for any train tracked outside the journeys flow, if that path stays
/// open at all. `notify_train_candidates` falls back to today's exact
/// copy/URL when this returns `None`, OR when it returns `Some` with
/// `total_legs == 1` (Judgment Call 5 -- a one-leg journey's notification
/// copy is indistinguishable in value from today's plain tracked-train
/// copy, so this plan doesn't change it).
///
/// The leg is the subscription's first UNFINISHED one by `leg_order` (then
/// id), the one the delay is judged at ([`leg_state_ctes`], DS-955), else
/// its first. A known, accepted edge case -- if the SAME
/// physical train (`trains_id`) is tracked via two different legs (legal:
/// `create_subscription_for_train` is idempotent by `(user_id, trains_id)`,
/// so a second leg pointing at the same `trains_id` reuses the same
/// `train_subscriptions` row -- design spec §0.1), this query returns only
/// one leg's context (the first unfinished one by `leg_order`, then id),
/// so the payload describes only one of the legs. `leg_order` is only
/// ordered within a journey, so a subscription reused across two journeys
/// compares it arbitrarily (accepted). The reason follow-up
/// (`cancel_reason::run_reason_followup_cycle`) has no finished check: a
/// follow-up to an already-sent cancellation push may go out after the
/// rider's last leg finished, and its copy then names the first leg
/// (pre-existing, harmless).
/// [`journey_leg_for_train_subscription`]'s query. Each leg end is the
/// leg's own code, else its pin, else its train's route
/// (`ds_store::trains::leg_crs_sql`, DS-144), so a leg saved before its
/// train had a timetable still names its route in the push.
static JOURNEY_LEG_CONTEXT_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    use ds_store::trains::{LegEnd, leg_crs_sql};
    let origin = leg_crs_sql(LegEnd::Origin, "jl", "ts", "tr");
    let destination = leg_crs_sql(LegEnd::Destination, "jl", "ts", "tr");
    let last_destination = leg_crs_sql(LegEnd::Destination, "jl3", "ts3", "tr3");
    let ctes = leg_state_ctes("(SELECT trains_id FROM train_subscriptions WHERE id = $1)");
    format!(
        "WITH {ctes} \
         SELECT j.public_id AS journey_public_id, \
                j.custom_name AS journey_name, \
                (SELECT COUNT(*) FROM journey_legs jl2 \
                 WHERE jl2.journey_id = jl.journey_id AND jl2.leg_order <= jl.leg_order) AS leg_position, \
                (SELECT COUNT(*) FROM journey_legs jl2 WHERE jl2.journey_id = jl.journey_id) AS total_legs, \
                {origin} AS origin_crs, so.name AS origin_name, \
                {destination} AS destination_crs, sd.name AS destination_name, \
                last_leg.destination_crs AS journey_destination_crs, \
                sj.name AS journey_destination_name \
         FROM journey_legs jl \
         JOIN journeys j ON j.id = jl.journey_id \
         LEFT JOIN train_subscriptions ts ON ts.id = jl.train_subscription_id \
         LEFT JOIN trains tr ON tr.id = ts.trains_id \
         LEFT JOIN unit u ON u.leg_id = jl.id \
         CROSS JOIN LATERAL ( \
             SELECT {last_destination} AS destination_crs \
             FROM journey_legs jl3 \
             LEFT JOIN train_subscriptions ts3 ON ts3.id = jl3.train_subscription_id \
             LEFT JOIN trains tr3 ON tr3.id = ts3.trains_id \
             WHERE jl3.journey_id = jl.journey_id \
             ORDER BY jl3.leg_order DESC LIMIT 1 \
         ) last_leg \
         LEFT JOIN stations so ON so.crs = UPPER({origin})::bpchar \
         LEFT JOIN stations sd ON sd.crs = UPPER({destination})::bpchar \
         LEFT JOIN stations sj ON sj.crs = UPPER(last_leg.destination_crs)::bpchar \
         WHERE jl.train_subscription_id = $1 \
         ORDER BY COALESCE(u.finished, FALSE), jl.leg_order, jl.id LIMIT 1"
    )
});

/// The station an Iarnród Éireann subscription was tracked from
/// (`train_subscriptions.pin_origin_ref`, `ie:<StationCode>`), by name:
/// the catalogue's name for that live code, else the live station list's.
/// `None` for a GB subscription, one tracked with no station, or a code we
/// have no name for (a push never shows a bare station code).
pub(crate) async fn irish_from_station(
    pool: &PgPool,
    tracked_train_id: i64,
) -> anyhow::Result<Option<String>> {
    let pin: Option<Option<String>> =
        sqlx::query_scalar("SELECT pin_origin_ref FROM train_subscriptions WHERE id = $1")
            .bind(tracked_train_id)
            .fetch_optional(pool)
            .await?;
    let Some(code) = pin
        .flatten()
        .as_deref()
        .and_then(common::island_of_ireland::tracking::station_code_from_ref)
        .map(str::to_owned)
    else {
        return Ok(None);
    };
    let name: Option<String> = sqlx::query_scalar(
        "SELECT COALESCE( \
             (SELECT s.name FROM island_of_ireland_stations s \
              WHERE s.network = 'republic-of-ireland' AND s.live_code = $1 \
              ORDER BY s.id LIMIT 1), \
             (SELECT l.name FROM island_of_ireland_live_stations l WHERE l.code = $1))",
    )
    .bind(&code)
    .fetch_one(pool)
    .await?;
    Ok(name
        .map(|name| name.trim().to_owned())
        .filter(|name| !name.is_empty()))
}

pub(crate) async fn journey_leg_for_train_subscription(
    pool: &PgPool,
    tracked_train_id: i64,
) -> anyhow::Result<Option<JourneyLegContext>> {
    let row = sqlx::query_as::<_, JourneyLegContext>(JOURNEY_LEG_CONTEXT_SQL.as_str())
        .bind(tracked_train_id)
        .fetch_optional(pool)
        .await?;
    Ok(row)
}

#[derive(Debug, sqlx::FromRow)]
pub(crate) struct PushSubscriptionRow {
    pub id: i64,
    pub endpoint: String,
    pub p256dh: String,
    pub auth: String,
}

/// A delegated-access grant whose "an app was connected" push has not gone
/// out yet (delegated-access spec 2026-10-14 §5.3, compensating control 2).
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct NewGrantRow {
    pub id: i64,
    pub user_id: String,
    pub client_display_name: String,
    pub scopes: Vec<String>,
}

/// Active grants whose notice has not been sent, at most one per user
/// (that user's oldest), oldest first, at most `limit` users. No age
/// cutoff: a notifier that was down for days still sends each grant's one
/// notice. One per user per cycle keeps a backlog from flooding a user;
/// the next grant is due once the first is marked sent.
pub(crate) async fn poll_new_grants(pool: &PgPool, limit: i64) -> anyhow::Result<Vec<NewGrantRow>> {
    Ok(sqlx::query_as::<_, NewGrantRow>(
        "SELECT id, user_id, client_display_name, scopes FROM ( \
             SELECT DISTINCT ON (user_id) id, user_id, client_display_name, scopes, created_at \
             FROM delegated_grants \
             WHERE revoked_at IS NULL AND push_notified_at IS NULL \
             ORDER BY user_id, created_at, id \
         ) due ORDER BY created_at, id LIMIT $1",
    )
    .bind(limit)
    .fetch_all(pool)
    .await?)
}

/// Records that a grant's notice was delivered (or that the user has no
/// push subscription, which counts as handled).
pub(crate) async fn mark_grant_notified(
    pool: &PgPool,
    grant_id: i64,
    at: DateTime<Utc>,
) -> anyhow::Result<()> {
    sqlx::query(
        "UPDATE delegated_grants SET push_notified_at = $2 \
         WHERE id = $1 AND push_notified_at IS NULL",
    )
    .bind(grant_id)
    .bind(at)
    .execute(pool)
    .await?;
    Ok(())
}

/// A personal API token whose "a token was created" push has not gone out
/// yet (docs/specs/personal-api-tokens.md §15 decision 3): the same
/// compensating control as a new delegated grant's notice.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct NewTokenRow {
    pub id: i64,
    pub user_id: String,
    pub name: String,
}

/// Unrevoked tokens whose notice has not been sent, at most one per user
/// (that user's oldest), oldest first, at most `limit` users: the same
/// rules as [`poll_new_grants`].
pub(crate) async fn poll_new_tokens(pool: &PgPool, limit: i64) -> anyhow::Result<Vec<NewTokenRow>> {
    Ok(sqlx::query_as::<_, NewTokenRow>(
        "SELECT id, user_id, name FROM ( \
             SELECT DISTINCT ON (user_id) id, user_id, name, created_at \
             FROM personal_api_tokens \
             WHERE revoked_at IS NULL AND push_notified_at IS NULL \
             ORDER BY user_id, created_at, id \
         ) due ORDER BY created_at, id LIMIT $1",
    )
    .bind(limit)
    .fetch_all(pool)
    .await?)
}

/// Records that a token's notice was delivered (or that the user has no
/// push subscription, which counts as handled).
pub(crate) async fn mark_token_notified(
    pool: &PgPool,
    token_id: i64,
    at: DateTime<Utc>,
) -> anyhow::Result<()> {
    sqlx::query(
        "UPDATE personal_api_tokens SET push_notified_at = $2 \
         WHERE id = $1 AND push_notified_at IS NULL",
    )
    .bind(token_id)
    .bind(at)
    .execute(pool)
    .await?;
    Ok(())
}

pub(crate) async fn push_subscriptions_for_user(
    pool: &PgPool,
    user_id: &str,
) -> anyhow::Result<Vec<PushSubscriptionRow>> {
    let rows = sqlx::query_as::<_, PushSubscriptionRow>(
        "SELECT id, endpoint, p256dh, auth FROM push_subscriptions WHERE user_id = $1",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok(rows)
}

#[derive(sqlx::FromRow)]
struct WebhookRow {
    id: i64,
    kind: String,
    url: String,
    secret_ciphertext: Option<Vec<u8>>,
    secret_nonce: Option<Vec<u8>>,
    secret_key_id: Option<String>,
}

/// Opens a destination's secret for row `id`: a legacy value opens under any
/// context (and is counted in `distant_signal_secret_box_legacy_opens_total`),
/// a v2 value only for the row it was sealed for (ds-core's
/// docs/secret-box-aad.md).
fn open_webhook_secret(
    keys: &ds_runtime::secret_box::KeyRing,
    id: i64,
    sealed: &ds_runtime::secret_box::Sealed,
) -> Result<String, ds_runtime::secret_box::OpenError> {
    keys.open_in(
        sealed,
        &ds_runtime::secret_box::Context::new(
            ds_runtime::secret_box::WEBHOOK_DESTINATION_SECRET,
            id,
        ),
    )
}

/// The user's enabled webhook destinations (DS-415), their secrets
/// decrypted with `keys`. A destination whose secret can't be decrypted (a
/// retired key is missing from the ring, or the value was altered) is left
/// out with an error in the log and a count in
/// `notifier_webhook_send_total{outcome="undecryptable"}`: that is the
/// operator's problem, not the destination's, so it is not counted towards
/// turning the destination off.
pub(crate) async fn webhook_destinations_for_user(
    pool: &PgPool,
    user_id: &str,
    keys: &ds_runtime::secret_box::KeyRing,
) -> anyhow::Result<Vec<crate::webhook::WebhookDestination>> {
    let rows = sqlx::query_as::<_, WebhookRow>(
        "SELECT id, kind, url, secret_ciphertext, secret_nonce, secret_key_id \
         FROM webhook_destinations WHERE user_id = $1 AND enabled ORDER BY id",
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let secret = match (row.secret_ciphertext, row.secret_nonce, row.secret_key_id) {
            (Some(ciphertext), Some(nonce), Some(key_id)) => {
                let sealed = ds_runtime::secret_box::Sealed {
                    ciphertext,
                    nonce,
                    key_id,
                };
                match open_webhook_secret(keys, row.id, &sealed) {
                    Ok(secret) => Some(secret),
                    Err(err) => {
                        tracing::error!(
                            webhook_id = row.id,
                            key_id = %sealed.key_id,
                            error = %err,
                            "a webhook secret could not be decrypted; skipping the destination"
                        );
                        metrics::counter!(
                            ds_runtime::metrics::metric_name("notifier_webhook_send_total"),
                            "outcome" => "undecryptable"
                        )
                        .increment(1);
                        continue;
                    }
                }
            }
            _ => None,
        };
        out.push(crate::webhook::WebhookDestination {
            id: row.id,
            kind: row.kind,
            url: row.url,
            secret,
        });
    }
    Ok(out)
}

/// Records how a webhook delivery ended. A success clears the failure run;
/// a failure extends it and, at `disable_after` in a row, turns the
/// destination off with a reason for the settings page.
pub(crate) async fn record_webhook_result(
    pool: &PgPool,
    id: i64,
    failure: Option<&str>,
    disable_after: i32,
) -> anyhow::Result<()> {
    match failure {
        None => {
            sqlx::query(
                "UPDATE webhook_destinations SET consecutive_failures = 0, \
                 last_success_at = now(), last_error = NULL WHERE id = $1",
            )
            .bind(id)
            .execute(pool)
            .await?;
        }
        Some(reason) => {
            let reason: String = reason.chars().take(150).collect();
            sqlx::query(
                "UPDATE webhook_destinations SET \
                   consecutive_failures = consecutive_failures + 1, \
                   last_failure_at = now(), last_error = $2, \
                   enabled = (consecutive_failures + 1 < $3), \
                   disabled_reason = CASE WHEN consecutive_failures + 1 >= $3 \
                     THEN left('Turned off after repeated failures. Last problem: ' || $2, 200) \
                     ELSE disabled_reason END \
                 WHERE id = $1",
            )
            .bind(id)
            .bind(reason)
            .bind(disable_after)
            .execute(pool)
            .await?;
        }
    }
    Ok(())
}

/// Stamps `last_pushed_at` on a subscription a push was delivered to: the
/// Notifications page shows it as the device's "last used" (DS-153).
pub(crate) async fn mark_push_subscription_pushed(pool: &PgPool, id: i64) -> anyhow::Result<()> {
    sqlx::query("UPDATE push_subscriptions SET last_pushed_at = now() WHERE id = $1")
        .bind(id)
        .execute(pool)
        .await?;
    Ok(())
}

/// Error handling: called on a 404/410 from the push service (Task 6) --
/// self-healing cleanup, mirroring users.rs's own "every write takes out
/// its own trash" posture cited by the spec.
pub(crate) async fn delete_push_subscription(pool: &PgPool, id: i64) -> anyhow::Result<()> {
    sqlx::query("DELETE FROM push_subscriptions WHERE id = $1")
        .bind(id)
        .execute(pool)
        .await?;
    Ok(())
}

/// This crate's own copy of `crates/api/src/data/queries.rs`'s
/// `latest_station_sample` -- necessarily duplicated, not imported, since
/// `crates/notifier` does not (and per this plan's Global Constraints,
/// must not) depend on `crates/api`. Same table (`station_samples`,
/// wholesale-replaced per poll, one row per station, no history), same
/// "None means no sample for this CRS yet" contract.
pub(crate) async fn station_sample_for_crs(
    pool: &PgPool,
    crs: &str,
) -> anyhow::Result<Option<common::StationSample>> {
    // Normalised and compared as `bpchar` like the api's copy: the column is
    // `CHAR(3)`, and a bare `text` parameter would cast the column instead,
    // so `station_samples_pkey` could not serve the lookup.
    let row = sqlx::query(
        "SELECT crs, polled_at, departures FROM station_samples WHERE crs = $1::bpchar",
    )
    .bind(crs.trim().to_ascii_uppercase())
    .fetch_optional(pool)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let departures_json: serde_json::Value = row.try_get("departures")?;
    Ok(Some(common::StationSample {
        // A truncated board (`truncated_to`) is treated as a normal board for now;
        // the column is not read until the migration is pinned.
        truncated_to: None,
        crs: row.try_get("crs")?,
        polled_at: row.try_get("polled_at")?,
        departures: serde_json::from_value(departures_json)?,
    }))
}

pub(crate) struct CommittedLeg {
    pub journey_leg_id: i64,
    /// `journey_legs.public_id`: what the skipped-stop push's tag uses (DS-534).
    pub journey_leg_public_id: String,
    /// `journeys.public_id`: the id the website's journey URLs use (DS-534).
    pub journey_public_id: String,
    pub user_id: String,
    pub origin_crs: String,
    pub destination_crs: String,
    /// Display names for the two codes above (`stations`), for the push
    /// copy only; `None` when no reference row exists.
    pub origin_name: Option<String>,
    pub destination_name: Option<String>,
    pub trains_id: i64,
    /// The leg's train subscription (`train_subscription_id`), for the
    /// break check (one push per user per train).
    pub tracked_train_id: i64,
    pub pin_destination_crs: Option<String>,
    pub next_calling_point: Option<String>,
    pub train_origin_crs: Option<String>,
}

/// Every leg worth station-skip-checking today: bound to a real train
/// (`train_subscription_id IS NOT NULL`), resolved to a shared `trains`
/// row (`ts.trains_id IS NOT NULL` -- an unresolved pin has no departure
/// board to check against), with a known own origin/destination (§7.1's
/// nullability correction), on `today` (Judgment Call 3 -- bounds this
/// full poll to journeys actually happening today, since `station_samples`
/// is a current-snapshot table with no watermark to diff against). One row
/// per leg, already carrying everything `skip_check::leg_is_skipped`
/// (Task 9) needs -- no further per-leg query required.
///
/// A leg whose train has its pushes turned off
/// (`train_subscriptions.notifications_enabled`, `PATCH /Train/{trackingId}`)
/// is left out, as the delay and cancellation pushes leave it out, and so
/// is every leg of a user who turned skipped-stop pushes off
/// (`notification_preferences.station_skip`, DS-153).
///
/// A leg committed to a bus or ferry (`schedule_services.mode <> 'train'`)
/// is left out (2026-10-06): it is timetable-only, gets no live alerts, and
/// Darwin's board would only ever pair it with some other service.
/// [`list_committed_legs_for_today`]'s query, each leg end read through
/// `ds_store::trains::leg_crs_sql` (DS-144): a leg saved without codes is
/// checked against its train's route rather than skipped.
static COMMITTED_LEGS_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    use ds_store::trains::{LegEnd, leg_crs_sql};
    let origin = leg_crs_sql(LegEnd::Origin, "jl", "ts", "tr");
    let destination = leg_crs_sql(LegEnd::Destination, "jl", "ts", "tr");
    format!(
        "SELECT jl.id AS journey_leg_id, jl.public_id AS journey_leg_public_id, \
                j.public_id AS journey_public_id, \
                j.user_id, \
                {origin} AS origin_crs, {destination} AS destination_crs, \
                so.name AS origin_name, sd.name AS destination_name, \
                ts.trains_id, jl.train_subscription_id AS tracked_train_id, \
                ts.pin_destination_crs, cs.next_calling_point, tr.origin_crs AS train_origin_crs \
         FROM journey_legs jl \
         JOIN journeys j ON j.id = jl.journey_id \
         JOIN train_subscriptions ts ON ts.id = jl.train_subscription_id \
         LEFT JOIN trains tr ON tr.id = ts.trains_id \
         LEFT JOIN stations so ON so.crs = UPPER({origin})::bpchar \
         LEFT JOIN stations sd ON sd.crs = UPPER({destination})::bpchar \
         LEFT JOIN train_current_state cs ON cs.trains_id = ts.trains_id \
         LEFT JOIN notification_preferences np ON np.user_id = j.user_id \
         WHERE jl.train_subscription_id IS NOT NULL \
           AND ts.trains_id IS NOT NULL \
           AND ts.notifications_enabled \
           AND COALESCE(np.station_skip, TRUE) \
           AND jl.service_date = $1 \
           AND {origin} IS NOT NULL \
           AND {destination} IS NOT NULL \
           AND NOT EXISTS ( \
               SELECT 1 FROM schedule_services ss \
               WHERE ss.service_date = tr.service_date AND ss.uid = tr.train_uid \
                 AND ss.mode <> 'train')"
    )
});

pub(crate) async fn list_committed_legs_for_today(
    pool: &PgPool,
    today: chrono::NaiveDate,
) -> anyhow::Result<Vec<CommittedLeg>> {
    use sqlx::Row;
    let rows = sqlx::query(COMMITTED_LEGS_SQL.as_str())
        .bind(today)
        .fetch_all(pool)
        .await?;

    rows.into_iter()
        .map(|row| {
            Ok(CommittedLeg {
                journey_leg_id: row.try_get("journey_leg_id")?,
                journey_leg_public_id: row.try_get("journey_leg_public_id")?,
                journey_public_id: row.try_get("journey_public_id")?,
                user_id: row.try_get("user_id")?,
                origin_crs: row.try_get("origin_crs")?,
                destination_crs: row.try_get("destination_crs")?,
                origin_name: row.try_get("origin_name")?,
                destination_name: row.try_get("destination_name")?,
                trains_id: row.try_get("trains_id")?,
                tracked_train_id: row.try_get("tracked_train_id")?,
                pin_destination_crs: row.try_get("pin_destination_crs")?,
                next_calling_point: row.try_get("next_calling_point")?,
                train_origin_crs: row.try_get("train_origin_crs")?,
            })
        })
        .collect()
}

pub(crate) async fn skip_notification_state(
    pool: &PgPool,
    user_id: &str,
    journey_leg_id: i64,
) -> anyhow::Result<Option<bool>> {
    let row: Option<(bool,)> = sqlx::query_as(
        "SELECT last_notified_skipped FROM journey_leg_notification_state \
         WHERE user_id = $1 AND journey_leg_id = $2",
    )
    .bind(user_id)
    .bind(journey_leg_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(skipped,)| skipped))
}

pub(crate) async fn upsert_skip_notification_state(
    pool: &PgPool,
    user_id: &str,
    journey_leg_id: i64,
    skipped: bool,
    at: DateTime<Utc>,
) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO journey_leg_notification_state \
           (user_id, journey_leg_id, last_notified_skipped, last_notified_at) \
         VALUES ($1, $2, $3, $4) \
         ON CONFLICT (user_id, journey_leg_id) DO UPDATE SET \
           last_notified_skipped = EXCLUDED.last_notified_skipped, \
           last_notified_at = EXCLUDED.last_notified_at",
    )
    .bind(user_id)
    .bind(journey_leg_id)
    .bind(skipped)
    .bind(at)
    .execute(pool)
    .await?;
    Ok(())
}

/// Whether template `template_id` is due on `date` by
/// `ds_store::recurrence`, read inside `tx`.
async fn is_due_on(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    template_id: i64,
    date: chrono::NaiveDate,
) -> anyhow::Result<bool> {
    Ok(
        ds_store::recurrence::load(&mut **tx, &[template_id], date, date)
            .await?
            .get(&template_id)
            .is_some_and(|s| s.rule.is_due(&s.exceptions, date)),
    )
}

/// The legs a template's occurrence on `$2` (a `DATE`) is minted from
/// (`$1` the template): that ISO weekday's variant legs when the template
/// has a different time that day (regular journeys R3,
/// `journey_template_legs.variant_weekday`), else its own legs (NULL
/// `variant_weekday`). Never both: a build that ignored the column would
/// mint the base legs and every weekday's variant legs into one journey,
/// which is why this notifier ships before any api writes a variant leg.
///
/// The minted legs are numbered 1 up in `leg_order`'s order: until ds-core
/// drops the old `(template_id, leg_order)` key, a weekday's variant legs
/// sit at positions after the template's own.
static TEMPLATE_LEGS_FOR_DATE_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    format!(
        "SELECT (ROW_NUMBER() OVER (ORDER BY leg_order))::int AS leg_order, origin_crs, destination_crs, depart_after, depart_before, \
                arrive_after, arrive_before \
         FROM journey_template_legs \
         WHERE template_id = $1 \
           AND variant_weekday IS NOT DISTINCT FROM {} \
         ORDER BY leg_order",
        ds_store::recurrence::leg_variant_sql("$1", "$2::date")
    )
});

/// One due template's `journeys`/`journey_legs` row(s), minted idempotently.
/// Deliberately duplicates the shape of Phase B's own
/// `crates/api/src/data/journey_templates.rs::materialize_template` --
/// per `crates/notifier`'s hard "never depend on crates/api" constraint,
/// this crate cannot import that function and must keep its own copy of
/// the same INSERT shapes instead. This function's SQL has since been
/// diffed against Phase B's real `materialize_template` (once by the
/// controller running this branch's SDD process, again independently by
/// the final-review reviewer): no divergence was found in the INSERT
/// column shapes.
///
/// One deliberate difference IS worth stating explicitly rather than
/// leaving implicit: the real `materialize_template` has NO idempotency
/// guard at all -- it mints unconditionally every time it's called,
/// because a human pressing "Run now" twice for the same date is a
/// legitimate, supported case there. THIS function's own `WHERE NOT
/// EXISTS` guard below is a deliberate, necessary addition on top of that
/// shared shape -- the sweep calling this on an hourly, unattended timer
/// needs the guard that the manual, attended "Run now" route intentionally
/// does not have.
///
/// Every leg is minted `'unmatched'` regardless of the template's
/// `default_match_mode` -- `'auto'`-vs-`'manual'` behavior is entirely this
/// crate's stage-2 commit-check's job (see `unmatched_auto_legs_for_commit_check`
/// below), never decided at mint time (spec §3.2's own 2026-09-22 addendum:
/// this is the whole point of the two-stage split).
///
/// Idempotency: the INSERT's own `WHERE NOT EXISTS` guard, single
/// statement, same idiom as `find_or_create_train`'s `ON CONFLICT DO UPDATE
/// ... RETURNING` and `create_subscription_for_train`'s CTE -- safe under
/// this crate's normal single-process sequential-tick execution; a true
/// concurrent double-mint is the same accepted, documented residual race
/// `create_subscription_for_train`'s own doc comment already names for this
/// codebase ("closes the ordinary repeat case, not a true concurrent
/// double-submit").
///
/// Returns `Ok(None)` if this template already has an occurrence for
/// `today` (no-op, not an error), if the user explicitly DISCARDED today's
/// occurrence (see the tombstone guard below), or if the template has zero
/// legs (should be unreachable given Phase B's own validation, but
/// defensively a no-op rather than a partially-minted journey).
///
/// The tombstone guard (`journey_template_skipped_dates`, migration
/// `20260925214500`) closes a real, loud bug: the "already materialized"
/// half of this guard is satisfied only while the minted `journeys` row
/// still EXISTS, so a user deleting today's auto-minted occurrence (they
/// aren't travelling today) had it re-minted by the very next sweep tick --
/// within the hour -- complete with a fresh auto-commit and fresh pushes
/// for a journey they had explicitly discarded, with no way to make it stop
/// other than pausing the whole template. `api`'s own delete paths
/// (`data::journeys::delete_journey`/`delete_leg`) now record a
/// `(template_id, service_date)` tombstone as they delete, and an explicit
/// re-materialize of the same date clears it again
/// (`data::journey_templates::materialize_template`).
///
/// Called from `main.rs`'s `run_template_sweep_cycle` (Task 5, stage 1) --
/// also exercised directly by this module's own `sweep_tests`.
///
/// **M12 (Repeater Signal, 2026-09-26), notifier half.** The template row is
/// locked (`FOR UPDATE`) and re-checked as still existing and `active`
/// BEFORE its name or legs are read, and both are read inside the same
/// transaction that mints the journey -- the same ordering
/// `api::data::journey_templates::materialize_template` adopted for the
/// "Run now" path. `api`'s `replace_template`/`delete_template`/pause all
/// need that row lock too, so they either land before this lock (and we
/// read their result) or wait until this commits. Previously the legs were
/// read against the pool before the transaction existed and the name came
/// from the earlier `due_templates_for` listing, so a concurrent edit could
/// mint a journey mixing the old name with new legs, and a template paused
/// or deleted after the listing was still minted.
///
/// **Account deletion (DS-1213)** holds the user's row while it deletes
/// their templates, and the journey's insert needs that row (its foreign
/// key) while this holds the template. The other order isn't open to this
/// role: `FOR KEY SHARE` on `users` needs a grant, and an insert checks the
/// template's foreign key before the user's. So the insert waits for the
/// user for [`MINT_USER_WAIT`] only, well under the second after which
/// Postgres looks for a deadlock, then gives everything back and starts
/// again. By then the account and its template are gone (`Ok(None)`), or the
/// deletion was rolled back and the occurrence is minted. Still held after
/// [`MINT_ATTEMPTS`], it is an error ([`is_lock_timeout`]), and the next
/// cycle tries again.
/// Nothing of an attempt that gave up is ever committed, and each checks
/// everything again under the lock.
pub(crate) async fn materialize_due_template_occurrence(
    pool: &PgPool,
    template_id: i64,
    user_id: &str,
    today: chrono::NaiveDate,
) -> anyhow::Result<Option<i64>> {
    let mut attempt = 1;
    loop {
        match mint_occurrence(pool, template_id, user_id, today).await {
            Err(err) if attempt < MINT_ATTEMPTS && is_lock_timeout(&err) => attempt += 1,
            result => return result,
        }
    }
}

/// How long a mint waits for the user's row, as Postgres reads it.
const MINT_USER_WAIT: &str = "200ms";
/// How often a mint is tried when the user's row stays held.
const MINT_ATTEMPTS: u32 = 3;

/// Whether a wait for a lock passed `lock_timeout` (SQLSTATE 55P03,
/// `lock_not_available`).
pub(crate) fn is_lock_timeout(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<sqlx::Error>(),
            Some(sqlx::Error::Database(db)) if db.code().as_deref() == Some("55P03")
        )
    })
}

/// One attempt of [`materialize_due_template_occurrence`].
async fn mint_occurrence(
    pool: &PgPool,
    template_id: i64,
    user_id: &str,
    today: chrono::NaiveDate,
) -> anyhow::Result<Option<i64>> {
    let mut tx = pool.begin().await?;
    let locked: Option<(Option<String>,)> = sqlx::query_as(
        "SELECT custom_name FROM journey_templates \
         WHERE id = $1 AND user_id = $2 AND active \
         FOR UPDATE",
    )
    .bind(template_id)
    .bind(user_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((custom_name,)) = locked else {
        tx.rollback().await?;
        return Ok(None);
    };
    // The rule again, under the lock: an edit, a pause or a skip that
    // landed after `due_templates_for` read it wins.
    if !is_due_on(&mut tx, template_id, today).await? {
        tx.rollback().await?;
        return Ok(None);
    }

    #[expect(
        clippy::type_complexity,
        reason = "the tuple mirrors the columns of the SQL row it decodes"
    )]
    let legs: Vec<(
        i32,
        Option<String>,
        Option<String>,
        Option<chrono::NaiveTime>,
        Option<chrono::NaiveTime>,
        Option<chrono::NaiveTime>,
        Option<chrono::NaiveTime>,
    )> = sqlx::query_as(TEMPLATE_LEGS_FOR_DATE_SQL.as_str())
        .bind(template_id)
        .bind(today)
        .fetch_all(&mut *tx)
        .await?;
    if legs.is_empty() {
        tx.rollback().await?;
        return Ok(None);
    }

    // For the user's row; the template's was waited for without a limit.
    sqlx::query(&format!("SET LOCAL lock_timeout = '{MINT_USER_WAIT}'"))
        .execute(&mut *tx)
        .await?;
    let journey_id: Option<i64> = sqlx::query_scalar(
        // The occurrence keeps its own copy of the station buffer (regular
        // journeys §5.1): a later change to the template doesn't move a
        // day already minted, and one day can be changed on its own.
        "INSERT INTO journeys (user_id, custom_name, source_template_id, station_buffer_minutes) \
         SELECT $1, $2, $3, \
                (SELECT station_buffer_minutes FROM journey_templates WHERE id = $3) \
         WHERE NOT EXISTS ( \
             SELECT 1 FROM journeys j JOIN journey_legs jl ON jl.journey_id = j.id \
             WHERE j.source_template_id = $3 AND jl.service_date = $4 \
         ) \
           AND NOT EXISTS ( \
             SELECT 1 FROM journey_template_skipped_dates s \
             WHERE s.template_id = $3 AND s.service_date = $4 \
         ) \
         RETURNING id",
    )
    .bind(user_id)
    .bind(custom_name.as_deref())
    .bind(template_id)
    .bind(today)
    .fetch_optional(&mut *tx)
    .await?;

    let Some(journey_id) = journey_id else {
        tx.rollback().await?;
        return Ok(None); // already materialized today -- idempotent no-op
    };

    for (
        leg_order,
        origin_crs,
        destination_crs,
        depart_after,
        depart_before,
        arrive_after,
        arrive_before,
    ) in legs
    {
        // `window_searched = TRUE` unconditionally -- 2026-09 security/bug
        // review (Repeater Signal), Medium finding M4: this INSERT used to
        // omit the column entirely, defaulting to the schema's own `FALSE`
        // (`20260925090000_journey_legs_window_searched.sql`). A
        // sweep-minted recurring leg is exactly the same "always a search,
        // never a direct pin/known-train pick" case
        // `data::journey_templates::materialize_template`'s own INSERT
        // already writes `TRUE` for -- this module's own header doc
        // comment says its SQL was diffed against that function's and
        // found no divergence, but this one had drifted regardless.
        // `JourneyLegCard.tsx`'s `hasWindow`/"Change train" gate reads
        // this column directly, so the omission silently hid "Change
        // train" forever for every template-sweep-minted leg, matched or
        // not.
        sqlx::query(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, origin_crs, destination_crs, service_date, \
                 depart_after, depart_before, arrive_after, arrive_before, match_mode, \
                 window_searched) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'unmatched', TRUE)",
        )
        .bind(journey_id)
        .bind(leg_order)
        .bind(origin_crs)
        .bind(destination_crs)
        .bind(today)
        .bind(depart_after)
        .bind(depart_before)
        .bind(arrive_after)
        .bind(arrive_before)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(Some(journey_id))
}

/// Every template due to materialize `today`, decided by
/// `ds_store::recurrence` (the rule the api's `nextDate` and
/// `upcomingDates` also use): `recurrence::may_be_due_sql` narrows the scan
/// to a superset, then each candidate's rule and exceptions (tombstones,
/// bank holidays) are loaded and `Rule::is_due` decides. A template whose
/// `recurrence_kind` this build doesn't know is never due.
///
/// Does NOT itself check the idempotency guard (that's
/// `materialize_due_template_occurrence`'s own job, per-template, and it
/// re-checks the rule under the template's row lock).
///
/// Bank holidays (regular journeys design §8.3): a template with
/// `skip_bank_holidays` is not due on a bank holiday of its owner's
/// division, England and Wales when they haven't chosen one
/// (`recurrence::load` reads them, as for the api's `nextDate`). An empty
/// `bank_holidays` (the api's sync off or not run yet) skips nothing:
/// every date mints as before.
///
/// This struct and `due_templates_for` below are called from `main.rs`'s
/// `run_template_sweep_cycle` (stage 1), and exercised directly by this
/// module's own `sweep_tests`.
#[derive(Debug)]
pub(crate) struct DueTemplate {
    pub id: i64,
    pub user_id: String,
}

pub(crate) async fn due_templates_for(
    pool: &PgPool,
    today: chrono::NaiveDate,
) -> anyhow::Result<Vec<DueTemplate>> {
    let candidates: Vec<i64> = sqlx::query_scalar(&format!(
        "SELECT jt.id FROM journey_templates jt WHERE {} ORDER BY jt.id",
        ds_store::recurrence::may_be_due_sql("jt", "$1::date"),
    ))
    .bind(today)
    .fetch_all(pool)
    .await?;
    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    let schedules = ds_store::recurrence::load(pool, &candidates, today, today).await?;
    Ok(candidates
        .into_iter()
        .filter_map(|id| {
            let schedule = schedules.get(&id)?;
            schedule
                .rule
                .is_due(&schedule.exceptions, today)
                .then(|| DueTemplate {
                    id,
                    user_id: schedule.user_id.clone(),
                })
        })
        .collect())
}

/// A leg eligible for this cycle's commit-check -- `'unmatched'`,
/// `service_date = today`, belonging to a journey whose source template
/// has `default_match_mode = 'auto'` AND is still `active` -- a paused
/// template (`active = false`) must not have its already-minted legs
/// auto-committed just because the user paused it after today's occurrence
/// was already stamped; see this module's own
/// `unmatched_auto_legs_for_commit_check_excludes_paused_templates` test.
/// Does NOT itself apply the `auto_commit_lead_minutes` lead-time gate
/// (see `decision::is_due_for_commit_check`, applied per-row by the caller
/// in Task 5) -- keeping that check in Rust, not SQL, keeps it
/// unit-testable in isolation (Task 1) without a DB.
///
/// Deliberately does NOT require `depart_after`/`arrive_after` to be set.
/// A template leg is allowed to carry no time window at all (see
/// `api::data::journey_templates::validate_template_leg`'s own doc
/// comment: "a template leg is never itself 'matched,' so the ambiguity
/// [requiring a window bound] exists to prevent for an ordinary journey
/// leg doesn't apply here"), and a materialized leg copies that verbatim
/// (`materialize_template`/`materialize_due_template_occurrence`) -- so a
/// fully-open-window `journey_legs` row is a real, reachable state this
/// query must not silently exclude. An earlier version of this query
/// required `depart_after IS NOT NULL OR arrive_after IS NOT NULL`, which
/// meant an `'auto'`-mode leg with no window at all was NEVER returned
/// here and therefore never auto-committed by the sweep -- see this
/// module's own `unmatched_auto_legs_for_commit_check_includes_a_fully_open_window_leg`
/// regression test, and `main.rs`'s own commit-check loop for how the
/// caller now treats a leg with neither bound set (midnight, not a skip).
///
/// This struct and `unmatched_auto_legs_for_commit_check` below are called
/// from `main.rs`'s `run_template_sweep_cycle` (Task 5, stage 2) -- also
/// exercised directly by this module's own `sweep_tests`.
///
/// Train legs only (`jl.kind = 'train'`, 2026-10-20): an untracked Tube or
/// walk leg has no train to commit. One is never `'unmatched'` and never
/// comes from a template anyway; the filter says so explicitly.
#[derive(Debug, sqlx::FromRow)]
pub(crate) struct CommitCheckLeg {
    pub journey_leg_id: i64,
    /// `journey_legs.public_id`: what the push's tag uses (DS-534).
    pub journey_leg_public_id: String,
    /// `journeys.public_id`: the id the website's journey URLs use (DS-534).
    pub journey_public_id: String,
    pub user_id: String,
    pub origin_crs: String,
    pub destination_crs: String,
    /// Display names for the two codes above, for the push copy only.
    pub origin_name: Option<String>,
    pub destination_name: Option<String>,
    pub service_date: chrono::NaiveDate,
    pub depart_after: Option<chrono::NaiveTime>,
    pub depart_before: Option<chrono::NaiveTime>,
    pub arrive_after: Option<chrono::NaiveTime>,
    pub arrive_before: Option<chrono::NaiveTime>,
    /// Whether the owner wants the "needs attention" push when no train is
    /// found (`notification_preferences.template_attention`, DS-153; TRUE
    /// without a row). Off, the leg is still committed when a train is.
    pub notify_attention: bool,
    /// The template has a usual itinerary (regular journeys, phase 1): the
    /// pick reminder links to the journey with the usual train first. On a
    /// weekday with a different time (R3, `journey_template_day_overrides`)
    /// that day's own usual itinerary decides, not the template's: the
    /// template's usual train is at the other time.
    pub has_usual_itinerary: bool,
    /// The api's plan sweep's view of the journey (regular journeys phase
    /// 3, `journeys.regular_plan_status`): `pending`, `suggested`,
    /// `committed` or `no_service`; `None` when it never planned it.
    pub regular_plan_status: Option<String>,
    /// The plan sweep's `noTrains` ([`Self::no_trains`]), as stored.
    pub plan_no_trains: Option<sqlx::types::Json<serde_json::Value>>,
    /// The regular journey's own ends, for the push copy when no train runs.
    pub template_origin_crs: Option<String>,
    pub template_destination_crs: Option<String>,
    pub template_origin_name: Option<String>,
    pub template_destination_name: Option<String>,
    /// Another train of the journey is picked, so this leg is the rest of it.
    pub other_train_picked: bool,
    /// Why the sweep chose its suggestion: `usual`, `same_operator` or
    /// `best` (the usual train doesn't run that day).
    pub plan_reason: Option<String>,
    /// The suggestion's first departure.
    pub plan_departure: Option<DateTime<Utc>>,
    /// When to leave for the suggested train and the departure it is timed
    /// from (the timetable's, so a retime the plan hasn't caught up with is
    /// in it): `ds_store::journeys::leave_by_sql`, the same one the leave-by
    /// push and the journey page use. `None` without a buffer, for a
    /// suggestion that isn't the usual train or the usual operator's
    /// nearest, or once a train is picked.
    pub plan_leave_by: Option<DateTime<Utc>>,
    pub plan_leave_by_departure: Option<DateTime<Utc>>,
}

/// Why a day is `no_service` when the timetable has no train at all for it:
/// the search the api's plan sweep made (`journeys.regular_plan.noTrains`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct NoTrains {
    pub origin_crs: String,
    pub destination_crs: String,
    /// `depart_after` or `arrive_by`, on the day itself.
    pub target_kind: String,
    pub target_time: chrono::NaiveTime,
    /// It kept to the regular journey's limits on route, operators or changes.
    #[serde(default)]
    pub limited: bool,
}

impl CommitCheckLeg {
    /// `None` when the api didn't say (it doesn't know, or is an older one),
    /// or said something unknown.
    pub(crate) fn no_trains(&self) -> Option<NoTrains> {
        serde_json::from_value(self.plan_no_trains.as_ref()?.0.clone()).ok()
    }
}

/// [`unmatched_auto_legs_for_commit_check`]'s query, each leg end read
/// through `ds_store::trains::leg_crs_sql` (DS-144), as the other leg
/// queries here. An unmatched leg rarely has a train to fall back to; one
/// that still points at a subscription is named by its route.
static COMMIT_CHECK_LEGS_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    commit_check_legs_sql(
        "AND jt.default_match_mode = $2 \
         AND ($3 OR jt.target_kind IS NULL)",
    )
});

/// [`no_service_target_legs`]' query: [`COMMIT_CHECK_LEGS_SQL`]'s legs of
/// templates with a target whose journey the plan sweep found no way for.
/// In order, and none of a journey whose owner was pushed about one already.
static NO_SERVICE_TARGET_LEGS_SQL: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
    commit_check_legs_sql(
        "AND jt.target_kind IS NOT NULL \
         AND j.regular_plan_status = 'no_service' \
         AND NOT EXISTS (SELECT 1 FROM journey_legs tl \
                         JOIN journey_leg_notification_state ns \
                           ON ns.journey_leg_id = tl.id AND ns.user_id = j.user_id \
                         WHERE tl.journey_id = j.id AND ns.last_notified_unmatched) \
         ORDER BY j.id, jl.leg_order",
    )
});

/// Today's (`$1`) unmatched train legs of active templates, with `filter`
/// (more `AND` conditions on `jl`, `j` and `jt`, and any order) appended.
fn commit_check_legs_sql(filter: &str) -> String {
    use ds_store::trains::{LegEnd, leg_crs_sql};
    let origin = leg_crs_sql(LegEnd::Origin, "jl", "ts", "tr");
    let destination = leg_crs_sql(LegEnd::Destination, "jl", "ts", "tr");
    format!(
        "SELECT jl.id AS journey_leg_id, jl.public_id AS journey_leg_public_id, \
                j.public_id AS journey_public_id, \
                j.user_id, \
                {origin} AS origin_crs, {destination} AS destination_crs, \
                so.name AS origin_name, sd.name AS destination_name, \
                jl.service_date, jl.depart_after, jl.depart_before, jl.arrive_after, jl.arrive_before, \
                COALESCE(np.template_attention, TRUE) AS notify_attention, \
                (CASE WHEN dov.template_id IS NOT NULL THEN dov.usual_itinerary IS NOT NULL \
                      ELSE jt.usual_itinerary IS NOT NULL END) AS has_usual_itinerary, \
                j.regular_plan_status, \
                j.regular_plan->'noTrains' AS plan_no_trains, \
                jt.origin_crs AS template_origin_crs, \
                jt.destination_crs AS template_destination_crs, \
                sto.name AS template_origin_name, std.name AS template_destination_name, \
                EXISTS (SELECT 1 FROM journey_legs ol \
                        WHERE ol.journey_id = j.id AND ol.kind = 'train' \
                          AND ol.match_mode <> 'unmatched') AS other_train_picked, \
                j.regular_plan->>'reason' AS plan_reason, \
                (j.regular_plan->'choice'->>'departure')::timestamptz AS plan_departure, \
                plb.leave_by_at AS plan_leave_by, plb.departure AS plan_leave_by_departure \
         FROM journey_legs jl \
         JOIN journeys j ON j.id = jl.journey_id \
         LEFT JOIN LATERAL ({leave_by}) plb ON TRUE \
         JOIN journey_templates jt ON jt.id = j.source_template_id \
         LEFT JOIN journey_template_day_overrides dov \
                ON dov.template_id = jt.id \
               AND dov.weekday = EXTRACT(ISODOW FROM jl.service_date)::smallint \
         LEFT JOIN notification_preferences np ON np.user_id = j.user_id \
         LEFT JOIN train_subscriptions ts ON ts.id = jl.train_subscription_id \
         LEFT JOIN trains tr ON tr.id = ts.trains_id \
         LEFT JOIN stations so ON so.crs = UPPER({origin})::bpchar \
         LEFT JOIN stations sd ON sd.crs = UPPER({destination})::bpchar \
         LEFT JOIN stations sto ON sto.crs = UPPER(jt.origin_crs)::bpchar \
         LEFT JOIN stations std ON std.crs = UPPER(jt.destination_crs)::bpchar \
         WHERE jl.match_mode = 'unmatched' \
           AND jl.kind = 'train' \
           AND jl.service_date = $1 \
           AND jt.active \
           AND {origin} IS NOT NULL \
           AND {destination} IS NOT NULL \
           {filter}",
        leave_by = ds_store::journeys::leave_by_sql("j"),
    )
}

///
/// Templates with a target are left out (regular journeys phase 3, §6.5):
/// the api's plan sweep chooses their train, and their "needs attention"
/// push comes from [`no_service_target_legs`].
pub(crate) async fn unmatched_auto_legs_for_commit_check(
    pool: &PgPool,
    today: chrono::NaiveDate,
) -> anyhow::Result<Vec<CommitCheckLeg>> {
    let rows = sqlx::query_as::<_, CommitCheckLeg>(COMMIT_CHECK_LEGS_SQL.as_str())
        .bind(today)
        .bind("auto")
        .bind(false)
        .fetch_all(pool)
        .await?;
    Ok(rows)
}

/// Today's unmatched train legs of templates with a target, in either
/// mode, whose journey the api's plan sweep found no way for
/// (`regular_plan_status = 'no_service'`, decided only on a published day):
/// the "needs attention" push's legs for regular journeys (§6.5), until the
/// journey has had it.
pub(crate) async fn no_service_target_legs(
    pool: &PgPool,
    today: chrono::NaiveDate,
) -> anyhow::Result<Vec<CommitCheckLeg>> {
    let rows = sqlx::query_as::<_, CommitCheckLeg>(NO_SERVICE_TARGET_LEGS_SQL.as_str())
        .bind(today)
        .fetch_all(pool)
        .await?;
    Ok(rows)
}

/// The `'manual'`-mode ("remind me, don't guess") counterpart of
/// [`unmatched_auto_legs_for_commit_check`]: today's unmatched train legs of
/// active `'manual'` templates, for the "pick your train" reminder
/// (`main.rs`'s `run_template_sweep_cycle`, stage 3). The same query and
/// columns, `notify_attention` included: the reminder is the same
/// "recurring journey needs you" switch (`template_attention`).
pub(crate) async fn unmatched_manual_legs_for_reminder(
    pool: &PgPool,
    today: chrono::NaiveDate,
) -> anyhow::Result<Vec<CommitCheckLeg>> {
    let rows = sqlx::query_as::<_, CommitCheckLeg>(COMMIT_CHECK_LEGS_SQL.as_str())
        .bind(today)
        .bind("manual")
        .bind(true)
        .fetch_all(pool)
        .await?;
    Ok(rows)
}

/// One `(train_uid, day_offset, scheduled departure at the leg's own
/// origin)` candidate -- `day_offset` is `main.day_offset`, the SAME
/// column/meaning `schedule_query::resolve`'s `assign_day_offsets` and
/// `schedule-reference`'s `schedule_network_departures_rows` already sort
/// by: how many calendar days past `service_date` this departure at the
/// leg's origin really falls on (0 for an ordinary same-day departure, 1
/// or more for a schedule whose calling points have already regressed
/// past midnight by the time they reach this leg's origin stop). Surfaced
/// here, rather than dropped the way this function used to, so
/// `decision::pick_nearest_to_now_candidate` can compare candidates
/// day-offset-aware instead of by bare clock time alone -- see that
/// function's own doc comment for the bug this fixes.
///
/// A deliberately slimmed sibling of
/// `crates/api::data::queries::search_journey_leg_candidates` -- drops
/// that function's cursor pagination and leg-destination-arrival
/// subqueries (this stage only needs enough to pick a train, never
/// renders a candidate to a human), keeps its WHERE-clause reachability
/// logic (a candidate's route must actually call at `destination_crs`
/// after `origin_crs`) and window-bound logic verbatim, duplicated per
/// this crate's established crate-boundary constraint. `LIMIT 100` is a
/// safety cap, not true pagination -- this crate never needs a second
/// page.
///
/// `#[allow(clippy::too_many_arguments)]`: same eight-argument shape as
/// the real `search_journey_leg_candidates` this duplicates (that
/// function carries the same allow, plus `clippy::type_complexity` for
/// its wider return type, which this slimmed version doesn't need).
/// Called from `main.rs`'s `run_template_sweep_cycle` (Task 5, stage 2) --
/// also exercised directly by this module's own `sweep_tests`.
/// One [`schedule_candidates_for_leg`] result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LegCandidate {
    pub train_uid: String,
    pub day_offset: u8,
    pub scheduled: chrono::NaiveTime,
    /// `false` for a bus or ferry (`schedule_services.mode <> 'train'`),
    /// which TRUST never reports; auto-commit picks one only when no train
    /// fits (`decision::pick_preferring_trains`). `true` when there is no
    /// `schedule_services` row.
    pub is_train: bool,
}

#[expect(
    clippy::too_many_arguments,
    reason = "each argument is an independent input from the single caller; a struct would only wrap them"
)]
pub(crate) async fn schedule_candidates_for_leg(
    pool: &PgPool,
    origin_crs: &str,
    destination_crs: &str,
    service_date: chrono::NaiveDate,
    depart_after: Option<chrono::NaiveTime>,
    depart_before: Option<chrono::NaiveTime>,
    arrive_after: Option<chrono::NaiveTime>,
    arrive_before: Option<chrono::NaiveTime>,
) -> anyhow::Result<Vec<LegCandidate>> {
    let rows: Vec<(String, i16, chrono::NaiveTime, bool)> = sqlx::query_as(
        "SELECT main.train_uid, main.day_offset, main.scheduled, \
                COALESCE(ss.mode, 'train') = 'train' \
         FROM schedule_destination_departures main \
         LEFT JOIN schedule_services ss \
                ON ss.service_date = main.service_date AND ss.uid = main.train_uid \
         WHERE main.service_date = $1 \
           AND main.origin_crs = $2 \
           AND main.can_board IS NOT FALSE \
           AND ($3::time IS NULL OR main.scheduled >= $3) \
           AND ($4::time IS NULL OR main.scheduled <= $4) \
           AND ( \
                 main.destination_crs = $5 \
                 OR EXISTS ( \
                     SELECT 1 FROM schedule_destination_departures stop \
                     WHERE stop.service_date = $1 AND stop.train_uid = main.train_uid \
                       AND stop.origin_crs = $5 \
                       AND stop.can_alight IS NOT FALSE \
                       AND (stop.day_offset, stop.scheduled) > (main.day_offset, main.scheduled) \
                 ) \
           ) \
           AND ( \
                 ($6::time IS NULL AND $7::time IS NULL) \
                 OR ( \
                     main.destination_crs = $5 \
                     AND ($6::time IS NULL OR main.destination_arrival >= $6) \
                     AND ($7::time IS NULL OR main.destination_arrival <= $7) \
                 ) \
                 OR EXISTS ( \
                     SELECT 1 FROM schedule_destination_departures stop \
                     WHERE stop.service_date = $1 AND stop.train_uid = main.train_uid \
                       AND stop.origin_crs = $5 \
                       AND stop.can_alight IS NOT FALSE \
                       AND (stop.day_offset, stop.scheduled) > (main.day_offset, main.scheduled) \
                       AND ($6::time IS NULL OR stop.calling_point_arrival >= $6) \
                       AND ($7::time IS NULL OR stop.calling_point_arrival <= $7) \
                 ) \
           ) \
         ORDER BY main.day_offset, main.scheduled, main.train_uid \
         LIMIT 100",
    )
    .bind(service_date)
    .bind(origin_crs)
    .bind(depart_after)
    .bind(depart_before)
    .bind(destination_crs)
    .bind(arrive_after)
    .bind(arrive_before)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        // `schedule_destination_departures.day_offset` is a Postgres
        // `SMALLINT` (`i16`); every other day_offset field in this
        // codebase (`RawCallingPoint::day_offset`,
        // `trip_planning::CallingPointRow::day_offset` at its own call
        // site) is `u8` -- same `unwrap_or(0)` fallback-to-same-day
        // conversion convention as those.
        .map(|(train_uid, day_offset, scheduled, is_train)| LegCandidate {
            train_uid,
            day_offset: u8::try_from(day_offset).unwrap_or(0),
            scheduled,
            is_train,
        })
        .collect())
}

/// Duplicates `crates/api::data::trains::find_or_create_train` --
/// necessarily, per this crate's crate-boundary constraint. Keep this in
/// sync with that function's exact ON CONFLICT shape if it ever changes.
///
/// Prefer [`find_or_create_train_with_cif_schedule`] below for the
/// auto-commit path: a BARE row created here has no
/// `origin_crs`/`destination_crs`/`scheduled_departure` at all, which
/// silently disables station-skip detection for the leg committed to it
/// (see that function's own doc comment). This plain version is kept
/// because the enriching one falls back to it whenever CIF has nothing to
/// enrich WITH, and because it is the exact shape being duplicated from
/// `crates/api`.
pub(crate) async fn find_or_create_train<'e, E>(
    executor: E,
    train_uid: &str,
    service_date: chrono::NaiveDate,
) -> anyhow::Result<i64>
where
    E: sqlx::PgExecutor<'e>,
{
    // Read-first, as in `crates/api`'s copy: no row rewrite when the train
    // already exists; the `DO UPDATE` only covers a concurrent insert.
    let row: (i64,) = sqlx::query_as(
        "WITH existing AS ( \
             SELECT id FROM trains WHERE train_uid = $1 AND service_date = $2 \
         ), inserted AS ( \
             INSERT INTO trains (train_uid, service_date) \
             SELECT $1, $2 WHERE NOT EXISTS (SELECT 1 FROM existing) \
             ON CONFLICT (train_uid, service_date) DO UPDATE SET train_uid = EXCLUDED.train_uid \
             RETURNING id \
         ) \
         SELECT id FROM existing UNION ALL SELECT id FROM inserted",
    )
    .bind(train_uid)
    .bind(service_date)
    .fetch_one(executor)
    .await?;
    Ok(row.0)
}

/// The schedule shape CIF already publishes for a train this crate is about
/// to auto-commit a leg to: its own true origin departure, and its own
/// final destination. Both come straight out of
/// `schedule_destination_departures` -- the SAME table the auto-commit
/// candidate itself came from, so if a candidate existed at all, this data
/// exists too.
struct CifTrainSchedule {
    true_origin_crs: String,
    scheduled: chrono::NaiveTime,
    /// The train's own TERMINUS, not the leg's destination -- `None` only if
    /// no row for this train carries a resolvable arrival at all.
    destination_crs: Option<String>,
}

/// Reads `(true origin, its booked departure, terminus)` for one
/// `(train_uid, service_date)` out of CIF.
///
/// `origin_crs = true_origin_crs` is the same predicate
/// `crates/api::data::reconciliation::true_origin_departure` uses to pick a
/// schedule's OWN origin row out of the several rows this flattened table
/// holds per train (one per departure-bearing calling point x destination
/// pair). The terminus is the row with the latest resolvable arrival --
/// `(destination_arrival_day_offset, destination_arrival)` DESC, day-offset
/// leading so an overnight schedule's post-midnight terminus does not sort
/// as the earliest stop (the same `(day_offset, time)` ordering convention
/// `schedule_candidates_for_leg` above and `schedule-reference`'s own
/// publisher already use).
async fn cif_train_schedule(
    pool: &PgPool,
    train_uid: &str,
    service_date: chrono::NaiveDate,
) -> anyhow::Result<Option<CifTrainSchedule>> {
    let origin: Option<(String, chrono::NaiveTime)> = sqlx::query_as(
        "SELECT origin_crs, scheduled FROM schedule_destination_departures \
         WHERE train_uid = $1 AND service_date = $2 AND origin_crs = true_origin_crs \
         ORDER BY day_offset, scheduled LIMIT 1",
    )
    .bind(train_uid)
    .bind(service_date)
    .fetch_optional(pool)
    .await?;
    let Some((true_origin_crs, scheduled)) = origin else {
        return Ok(None);
    };

    let destination_crs: Option<String> = sqlx::query_scalar(
        "SELECT destination_crs FROM schedule_destination_departures \
         WHERE train_uid = $1 AND service_date = $2 AND destination_arrival IS NOT NULL \
         ORDER BY destination_arrival_day_offset DESC, destination_arrival DESC LIMIT 1",
    )
    .bind(train_uid)
    .bind(service_date)
    .fetch_optional(pool)
    .await?;

    Ok(Some(CifTrainSchedule {
        true_origin_crs,
        scheduled,
        destination_crs,
    }))
}

/// [`find_or_create_train`], but also mirrors CIF's own already-published
/// schedule for this train onto the shared `trains` row -- the auto-commit
/// path's counterpart to the enrichment the MANUAL "pick a train" route
/// runs (`api::routes::journeys::post_leg_train` ->
/// `routes::train::enrich_shared_train`).
///
/// The bug this closes: the sweep's auto-commit called the BARE
/// `find_or_create_train`, so an auto-committed leg's shared row kept
/// `origin_crs`/`destination_crs`/`scheduled_departure` NULL. That is not
/// cosmetic -- `create_subscription_for_train` below copies exactly those
/// three columns into the new subscription's `pin_*` columns, and
/// `skip_check::leg_is_skipped` matches a live Darwin departure board by
/// `pin_destination_crs`, so with them NULL station-skip detection for every
/// auto-committed leg could never fire at all. `api`'s own periodic
/// `reconciliation::retry_schedule_enrichment_for_nr_primary_trains` sweep
/// does eventually enrich such a row, but only once the train's origin
/// departure is already `schedule_enrichment_grace_minutes` in the PAST --
/// far too late for skip detection on a leg committed ~2h before departure.
///
/// Deliberately CIF-only, and deliberately not a duplicate of
/// `enrich_shared_train`:
///
/// * The identity is already KNOWN here -- `train_uid` came out of
///   `schedule_candidates_for_leg`, i.e. out of CIF itself. The api-side
///   `schedule_matching::find_schedule_match` heuristic exists to DISCOVER
///   an unknown uid from a (CRS, time) pin against
///   `schedule_line_population`; it has nothing to add once the uid is a
///   given, and duplicating it here would also drag the static
///   `lines/*.toml` catalogue into this crate.
/// * `trains.calling_points` is deliberately left alone rather than
///   rebuilt from `schedule_calling_points_full`. The journey timeline
///   already falls back to that table directly when the column is NULL
///   (`api::data::journey::build_journey_stops`, the 2026-09-23 fallback
///   fix), and every schedule column on this row is written with
///   `COALESCE(existing, new)` -- so writing a lossier blob here (that
///   table carries no `is_half_minute_*` flags) would PERMANENTLY block the
///   richer one a real api-side schedule match writes later.
/// * TRUST backlog replay (`enrich_shared_train`'s other half) is likewise
///   left to the api: a leg is auto-committed BEFORE its train has run, so
///   there is no retained history to replay yet, and once it does run
///   `trust-consumer` feeds this shared `trains_id` live anyway.
/// * `schedule_matched_at` is deliberately NOT stamped (DB review part 2,
///   DB2-9). The api reads it as "fully schedule-matched": its
///   reconciliation sweep (`api::data::reconciliation`, `WHERE
///   schedule_matched_at IS NULL`) and `enrich_shared_train`'s precheck both
///   skip a stamped row. Stamping it here, without the `calling_points` and
///   `matched_line_id` a real match writes, left the row permanently
///   unenriched. Leaving it NULL lets the api's own match fill those in
///   later; the `COALESCE`s below mean that match keeps the origin and
///   terminus written here.
///
/// Every column is `COALESCE`d against the existing value, exactly like
/// `api::data::trains::find_or_create_train_with_schedule_match` -- so this
/// never clobbers richer data an api-side match already wrote, and is safe
/// to call repeatedly. Falls back to a bare `find_or_create_train` when CIF
/// has nothing published for this train at all (best-effort, never fatal:
/// the auto-commit itself must still happen).
pub(crate) async fn find_or_create_train_with_cif_schedule(
    pool: &PgPool,
    train_uid: &str,
    service_date: chrono::NaiveDate,
) -> anyhow::Result<i64> {
    let Some(schedule) = cif_train_schedule(pool, train_uid, service_date).await? else {
        return find_or_create_train(pool, train_uid, service_date).await;
    };
    // A nonexistent local time (the spring-forward gap) means there is no
    // instant to store; the rest of the enrichment is still worth writing.
    let scheduled_departure = crate::london_to_utc(service_date.and_time(schedule.scheduled));

    // Read first, as in `find_or_create_train` above and `crates/api`'s
    // copy (DB review part 2, DB2-7): the old unconditional `ON CONFLICT
    // DO UPDATE` rewrote the row (a dead tuple and a row lock) on every
    // call, even when nothing changed. Now an existing row is only
    // UPDATEd when it is missing a column this call can fill, and the
    // insert's `DO UPDATE` only covers a concurrent insert that committed
    // after this statement's snapshot.
    // One transaction with the subscribers' fill (DS-144): the legs and
    // pins of this train that still lack a route get this one.
    let mut tx = pool.begin().await?;
    let row: (i64,) = sqlx::query_as(
        "WITH existing AS ( \
             SELECT id FROM trains WHERE train_uid = $1 AND service_date = $2 \
         ), filled AS ( \
             UPDATE trains t SET \
                origin_crs          = COALESCE(t.origin_crs, $3), \
                scheduled_departure = COALESCE(t.scheduled_departure, $4), \
                destination_crs     = COALESCE(t.destination_crs, $5) \
             WHERE t.id IN (SELECT id FROM existing) \
               AND ((t.origin_crs IS NULL AND $3::text IS NOT NULL) \
                 OR (t.scheduled_departure IS NULL AND $4::timestamptz IS NOT NULL) \
                 OR (t.destination_crs IS NULL AND $5::text IS NOT NULL)) \
             RETURNING t.id \
         ), inserted AS ( \
             INSERT INTO trains \
                (train_uid, service_date, origin_crs, scheduled_departure, destination_crs) \
             SELECT $1, $2, $3, $4, $5 WHERE NOT EXISTS (SELECT 1 FROM existing) \
             ON CONFLICT (train_uid, service_date) DO UPDATE SET \
                origin_crs          = COALESCE(trains.origin_crs, EXCLUDED.origin_crs), \
                scheduled_departure = COALESCE(trains.scheduled_departure, EXCLUDED.scheduled_departure), \
                destination_crs     = COALESCE(trains.destination_crs, EXCLUDED.destination_crs) \
             RETURNING id \
         ) \
         SELECT id FROM existing UNION ALL SELECT id FROM inserted",
    )
    .bind(train_uid)
    .bind(service_date)
    .bind(&schedule.true_origin_crs)
    .bind(scheduled_departure)
    .bind(schedule.destination_crs.as_deref())
    .fetch_one(&mut *tx)
    .await?;
    ds_store::trains::fill_route_into_subscribers(&mut *tx, row.0).await?;
    tx.commit().await?;
    Ok(row.0)
}

/// Duplicates `crates/api::data::train_tracking::create_subscription_for_train`
/// -- same CTE idempotency idiom, same accepted "ordinary repeat case
/// only" concurrency caveat as the original's own doc comment states.
/// Like the original it leaves an existing row's
/// `notifications_enabled` alone (DS-153): the user's "off" for a train
/// sticks when [`auto_commit_leg_to_train`] matches another leg onto it,
/// and only a brand-new subscription starts enabled.
///
/// Generic over the executor (not `&PgPool`) so
/// [`auto_commit_leg_to_train`] can run it inside its own transaction
/// alongside the commit it must be atomic with.
///
/// Takes the same `(user_id, trains_id)` advisory lock as the original
/// (DB2-21, `ds_runtime::pg::lock_user_train_subscription`), so this copy and
/// the api's serialise against each other too.
pub(crate) async fn create_subscription_for_train<'e, A>(
    conn: A,
    trains_id: i64,
    user_id: &str,
) -> anyhow::Result<i64>
where
    A: sqlx::Acquire<'e, Database = sqlx::Postgres>,
{
    let mut tx = conn.begin().await?;
    ds_runtime::pg::lock_user_train_subscription(&mut tx, user_id, trains_id).await?;
    let row: (i64,) = sqlx::query_as(
        "WITH existing AS ( \
             SELECT id FROM train_subscriptions \
             WHERE user_id = $1 AND trains_id = $2 ORDER BY id LIMIT 1 \
         ), inserted AS ( \
             INSERT INTO train_subscriptions \
                 (user_id, trains_id, service_date, pin_origin_crs, pin_scheduled_departure, pin_destination_crs) \
             SELECT $1, tr.id, tr.service_date, tr.origin_crs, tr.scheduled_departure, tr.destination_crs \
             FROM trains tr WHERE tr.id = $2 AND NOT EXISTS (SELECT 1 FROM existing) \
             RETURNING id \
         ) \
         SELECT id FROM existing UNION ALL SELECT id FROM inserted",
    )
    .bind(user_id)
    .bind(trains_id)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(row.0)
}

/// Commits a leg to a train working -- the auto-commit sibling of
/// `crates/api::data::journeys::set_leg_train_subscription`, but sets
/// `match_mode = 'auto'` (never `'manual'`) and is guarded by `AND
/// match_mode = 'unmatched'` so a leg already committed by a concurrent
/// tick (or since raced-and-lost) is a silent no-op, not a double write.
///
/// **Defense-in-depth ownership guard.** Neither current caller can
/// actually trigger a cross-user link: [`auto_commit_leg_to_train`] always
/// derives `train_subscription_id` via [`create_subscription_for_train`]
/// using the SAME `user_id` the leg's own journey belongs to, and this
/// module's own tests only ever pass a same-user subscription. But this
/// function has no such guarantee of its own -- it takes a bare
/// `train_subscription_id` and writes it onto `journey_leg_id` with no
/// check that the two share an owner at all. A future caller (a manual
/// "commit this leg" route, say) that ever passed a `train_subscription_id`
/// sourced from user input would silently attach one user's train tracking
/// to another user's journey leg -- an IDOR sitting latent in a function
/// whose name gives no hint that it skips the check. Verify the owners
/// match before writing anything, and fail loudly (not merely a silent
/// no-op indistinguishable from "already committed by someone else") if
/// they don't.
///
/// Takes `A: Acquire` (not the single-query `E: PgExecutor` shape
/// [`create_subscription_for_train`] uses) because the ownership check
/// above is now a SECOND statement against the same connection, ahead of
/// the UPDATE -- `Acquire::acquire` hands back one reusable `&mut
/// PgConnection` for both, still composing with
/// [`auto_commit_leg_to_train`]'s own transaction (`Acquire` is implemented
/// for `&mut Transaction<'_, Postgres>` as well as for `&Pool<Postgres>`).
/// Still called directly (with a plain `&PgPool`) by this module's own
/// `sweep_tests`.
pub(crate) async fn commit_leg_to_train<'e, A>(
    executor: A,
    journey_leg_id: i64,
    train_subscription_id: i64,
) -> anyhow::Result<bool>
where
    A: sqlx::Acquire<'e, Database = sqlx::Postgres>,
{
    let mut conn = executor.acquire().await?;

    // `None` means either id doesn't exist at all -- leave that to the
    // UPDATE below's own `WHERE` clause to no-op on, exactly as before this
    // guard existed, rather than special-casing "not found" here too.
    let owners: Option<(String, String)> = sqlx::query_as(
        "SELECT j.user_id, ts.user_id \
         FROM journey_legs jl \
         JOIN journeys j ON j.id = jl.journey_id, \
              train_subscriptions ts \
         WHERE jl.id = $1 AND ts.id = $2",
    )
    .bind(journey_leg_id)
    .bind(train_subscription_id)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some((leg_owner, subscription_owner)) = &owners {
        anyhow::ensure!(
            leg_owner == subscription_owner,
            "refusing to commit journey_leg {journey_leg_id} (owned by user {leg_owner}) to \
             train_subscription {train_subscription_id} (owned by user {subscription_owner}): \
             owner mismatch"
        );
    }

    // The times of a call picked on another train mean nothing on this one.
    let result = sqlx::query(
        "UPDATE journey_legs SET train_subscription_id = $1, match_mode = 'auto', \
             booked_departure = NULL, booked_arrival = NULL \
         WHERE id = $2 AND match_mode = 'unmatched'",
    )
    .bind(train_subscription_id)
    .bind(journey_leg_id)
    .execute(&mut *conn)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// "Subscribe this user to this train AND commit this leg to that
/// subscription" as ONE atomic step -- `Ok(Some(train_subscription_id))` if
/// the leg really was committed, `Ok(None)` if it had already been
/// committed by someone else and nothing was written at all.
///
/// The bug this closes: the sweep used to call
/// [`create_subscription_for_train`] and then [`commit_leg_to_train`] as two
/// independent statements. On the no-op path -- the leg was committed
/// between those two calls by a concurrent actor, in practice the user
/// themselves picking a train by hand via `POST
/// /Journeys/{j}/legs/{l}/train` -- the subscription STAYED, orphaned: no
/// journey leg referenced it, nothing in the UI's journey view explained it,
/// and `candidates_for_trains_id`'s per-subscriber fan-out kept generating
/// delay/cancellation pushes off it for a train the user never chose to
/// track. The same applied to any error raised after the subscription
/// insert.
///
/// Rolling back is specifically safe for BOTH shapes
/// `create_subscription_for_train`'s CTE can take: if a subscription for
/// `(user_id, trains_id)` already existed, that CTE's `existing` branch only
/// SELECTs it (no write to undo), so the rollback cannot destroy a
/// subscription this sweep did not create -- it only ever discards its own
/// brand-new INSERT.
pub(crate) async fn auto_commit_leg_to_train(
    pool: &PgPool,
    journey_leg_id: i64,
    trains_id: i64,
    user_id: &str,
) -> anyhow::Result<Option<i64>> {
    let mut tx = pool.begin().await?;
    let train_subscription_id = create_subscription_for_train(&mut *tx, trains_id, user_id).await?;
    let committed = commit_leg_to_train(&mut *tx, journey_leg_id, train_subscription_id).await?;
    if !committed {
        tx.rollback().await?;
        return Ok(None);
    }
    tx.commit().await?;
    Ok(Some(train_subscription_id))
}

/// Whether CIF has published ANY schedule row at all for `service_date` --
/// this crate's own copy of `api::data::queries`'s
/// `schedule_destination_departures_published_for` (necessarily duplicated,
/// per this crate's crate-boundary constraint; that one is private to its
/// own module anyway). One indexed lookup: `service_date` leads
/// `schedule_destination_departures`' primary key.
///
/// Used by the commit-check's zero-candidate branch to tell "we genuinely
/// have today's timetable and nothing in it matches this leg" apart from "we
/// do not have today's timetable yet" -- the exact same 404-versus-`200 []`
/// distinction the api draws on the read side, applied here to a
/// notification that fires at most once per leg and can therefore not be
/// taken back.
pub(crate) async fn schedule_published_for(
    pool: &PgPool,
    service_date: chrono::NaiveDate,
) -> anyhow::Result<bool> {
    let probe: Option<(i32,)> = sqlx::query_as(
        "SELECT 1 FROM schedule_destination_departures WHERE service_date = $1 LIMIT 1",
    )
    .bind(service_date)
    .fetch_optional(pool)
    .await?;
    Ok(probe.is_some())
}

/// Called from `main.rs`'s `run_template_sweep_cycle` (Task 5, stage 2) --
/// also exercised directly by this module's own `sweep_tests`.
pub(crate) async fn unmatched_notification_state(
    pool: &PgPool,
    user_id: &str,
    journey_leg_id: i64,
) -> anyhow::Result<Option<bool>> {
    let row: Option<(Option<bool>,)> = sqlx::query_as(
        "SELECT last_notified_unmatched FROM journey_leg_notification_state \
         WHERE user_id = $1 AND journey_leg_id = $2",
    )
    .bind(user_id)
    .bind(journey_leg_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.and_then(|(v,)| v))
}

/// Only touches the two unmatched-specific columns on conflict -- never
/// clobbers `last_notified_skipped`/`last_notified_at` if the skip-check
/// cycle (Phase 3) already has a row here. On a genuine first INSERT for
/// this `(user_id, journey_leg_id)`, supplies `last_notified_skipped =
/// FALSE` -- not a placeholder but the literally correct value: a still-
/// unmatched leg has no bound train to be "skipped" against yet.
///
/// Called from `main.rs`'s `run_template_sweep_cycle` (Task 5, stage 2) --
/// also exercised directly by this module's own `sweep_tests`.
pub(crate) async fn upsert_unmatched_notification_state(
    pool: &PgPool,
    user_id: &str,
    journey_leg_id: i64,
    at: DateTime<Utc>,
) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO journey_leg_notification_state \
            (user_id, journey_leg_id, last_notified_skipped, last_notified_at, \
             last_notified_unmatched, last_notified_unmatched_at) \
         VALUES ($1, $2, FALSE, $3, TRUE, $3) \
         ON CONFLICT (user_id, journey_leg_id) DO UPDATE SET \
           last_notified_unmatched = EXCLUDED.last_notified_unmatched, \
           last_notified_unmatched_at = EXCLUDED.last_notified_unmatched_at",
    )
    .bind(user_id)
    .bind(journey_leg_id)
    .bind(at)
    .execute(pool)
    .await?;
    Ok(())
}

#[cfg(test)]
#[expect(
    clippy::cast_possible_truncation,
    clippy::items_after_statements,
    clippy::too_many_lines,
    reason = "test code: casts of small known test values; fixtures sit next to their use; scenario tests read top to bottom"
)]
mod tests {
    #[test]
    fn an_undecodable_status_does_not_log_a_custom_lines_id() {
        let (log, guard) = crate::test_log::Log::capture();
        let bad = serde_json::json!("quoted-value");
        assert_eq!(
            rank_of_statuses_json("custom-my-secret-k3x9q2ab", bad.clone()),
            None
        );
        assert_eq!(rank_of_statuses_json("victoria", bad), None);
        drop(guard);
        let log = log.text();
        assert!(log.contains("victoria") && log.contains("custom"), "{log}");
        assert!(!log.contains("secret"), "{log}");
        // Quoted for the catalogue line's error only.
        assert_eq!(log.matches("quoted-value").count(), 1, "{log}");
        assert!(log.contains("Data error at line 0 column 0"), "{log}");
    }

    use super::*;
    use sqlx::postgres::PgPoolOptions;

    async fn connect() -> PgPool {
        let database_url =
            std::env::var("DATABASE_URL").expect("DATABASE_URL must be set to run this test");
        PgPoolOptions::new()
            .connect(&database_url)
            .await
            .expect("connect to postgres")
    }

    /// DS-127: a high-confidence predicted late start at or above the
    /// threshold is a candidate once; after its push is recorded (as the
    /// delay pushes record theirs), it is not again, and a subscription
    /// with notifications off never is. Fixtures that the notifier's role
    /// may not write go in through the migration owner when it is set.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                predicted_start_candidates -- --ignored --test-threads=1`"]
    async fn predicted_start_candidates_push_a_high_confidence_late_start_once() {
        let pool = connect().await;
        let fixtures = match std::env::var("MIGRATION_DATABASE_URL") {
            Ok(url) => PgPoolOptions::new()
                .connect(&url)
                .await
                .expect("owner pool"),
            Err(_) => pool.clone(),
        };
        let date = chrono::NaiveDate::from_ymd_opt(2099, 7, 13).expect("date");
        let (user, user_off) = ("TEST-PREDICTED-START", "TEST-PREDICTED-START-OFF");
        let cleanup = async |fixtures: &PgPool| {
            for user in [user, user_off] {
                sqlx::query("DELETE FROM users WHERE id = $1")
                    .bind(user)
                    .execute(fixtures)
                    .await
                    .expect("cleanup users");
            }
            sqlx::query("DELETE FROM trains WHERE service_date = $1")
                .bind(date)
                .execute(fixtures)
                .await
                .expect("cleanup trains");
            sqlx::query("DELETE FROM schedule_turnarounds WHERE service_date = $1")
                .bind(date)
                .execute(fixtures)
                .await
                .expect("cleanup turnarounds");
        };
        cleanup(&fixtures).await;
        seed_user(&fixtures, user).await;
        seed_user(&fixtures, user_off).await;

        let now = Utc::now();
        sqlx::query(
            "INSERT INTO schedule_turnarounds (service_date, uid, prev_service_date, prev_uid, \
             booked_turnaround_minutes, link, origin_tiploc, platform, departs_at) \
             VALUES ($1, 'PSN0001', $1, 'PSN0000', 9, 'inferred', 'YORK', '3', $2)",
        )
        .bind(date)
        .bind(now + chrono::Duration::minutes(30))
        .execute(&fixtures)
        .await
        .expect("turnaround");
        let ours: i64 = sqlx::query_scalar(
            "INSERT INTO trains (train_uid, service_date) VALUES ('PSN0001', $1) RETURNING id",
        )
        .bind(date)
        .fetch_one(&fixtures)
        .await
        .expect("our train");
        let incoming: i64 = sqlx::query_scalar(
            "INSERT INTO trains (train_uid, service_date) VALUES ('PSN0000', $1) RETURNING id",
        )
        .bind(date)
        .fetch_one(&fixtures)
        .await
        .expect("incoming train");
        // 20 late on a 9-minute turnaround: excess 11, late 15, high.
        sqlx::query(
            "INSERT INTO train_current_state (trains_id, status, delay_minutes, event_time) \
             VALUES ($1, 'en_route', 20, $2)",
        )
        .bind(incoming)
        .bind(now)
        .execute(&fixtures)
        .await
        .expect("incoming state");
        let subscription: i64 = sqlx::query_scalar(
            "INSERT INTO train_subscriptions (user_id, service_date, resolution_status, trains_id) \
             VALUES ($1, $2, 'schedule_matched', $3) RETURNING id",
        )
        .bind(user)
        .bind(date)
        .bind(ours)
        .fetch_one(&fixtures)
        .await
        .expect("subscription");
        sqlx::query(
            "INSERT INTO train_subscriptions (user_id, service_date, resolution_status, trains_id, \
             notifications_enabled) VALUES ($1, $2, 'schedule_matched', $3, FALSE)",
        )
        .bind(user_off)
        .bind(date)
        .bind(ours)
        .execute(&fixtures)
        .await
        .expect("disabled subscription");

        let candidates = predicted_start_candidates(&pool, 15, now)
            .await
            .expect("candidates");
        let ours_only: Vec<&PredictedStartCandidate> =
            candidates.iter().filter(|c| c.trains_id == ours).collect();
        let subscription_public_id: String =
            sqlx::query_scalar("SELECT public_id FROM train_subscriptions WHERE id = $1")
                .bind(subscription)
                .fetch_one(&fixtures)
                .await
                .expect("read train_subscriptions.public_id");
        assert_eq!(
            ours_only,
            [&PredictedStartCandidate {
                tracked_train_id: subscription,
                tracked_train_public_id: subscription_public_id,
                trains_id: ours,
                user_id: user.to_string(),
                previous_rank: 0,
                late_minutes: 15,
            }]
        );

        // Below the threshold: nothing.
        let higher = predicted_start_candidates(&pool, 16, now)
            .await
            .expect("candidates");
        assert!(higher.iter().all(|c| c.trains_id != ours));

        // Pushed once (recorded as the delay pushes are): not again.
        upsert_train_notification_state(
            &pool,
            user,
            subscription,
            "awaiting_activation",
            Some(15),
            now,
            None,
        )
        .await
        .expect("record the push");
        let again = predicted_start_candidates(&pool, 15, now)
            .await
            .expect("candidates");
        assert!(again.iter().all(|c| c.trains_id != ours));
        // And the delay push for the same lateness, once TRUST reports it,
        // ranks the same, so it is not sent either.
        assert_eq!(
            train_severity_rank("awaiting_activation", Some(15), 15),
            train_severity_rank("en_route", Some(16), 15)
        );

        cleanup(&fixtures).await;
    }

    async fn seed_user(pool: &PgPool, user_id: &str) {
        sqlx::query("INSERT INTO users (id, name) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING")
            .bind(user_id)
            .bind(user_id)
            .execute(pool)
            .await
            .expect("seed fixture user");
    }

    async fn cleanup_line_history(pool: &PgPool, line_id: &str) {
        sqlx::query("DELETE FROM line_status_history WHERE line_id = $1")
            .bind(line_id)
            .execute(pool)
            .await
            .expect("cleanup history");
        sqlx::query("DELETE FROM notifier_cursor WHERE name = 'line_status_history'")
            .execute(pool)
            .await
            .expect("cleanup cursor");
    }

    /// Real `common::LineStatus` values, serialized the same way
    /// `write_line_status`/`upsert_tfl_line_status` actually write this
    /// column (`serde_json::to_value(&Vec<LineStatus>)`) -- hand-rolled
    /// JSON here would silently disagree with `Severity`'s
    /// `Serialize_repr`/`DataQuality`'s kebab-case tagging and mask a real
    /// round-trip bug.
    fn status_json(severity: common::Severity) -> serde_json::Value {
        let status = LineStatus {
            severity,
            reason: String::new(),
            validity: common::ValidityPeriod {
                from_date: Utc::now(),
                to_date: None,
                is_now: true,
            },
            disruption: None,
            data_quality: common::DataQuality::default(),
            sample_stats: None,
            sample_availability: common::SampleAvailability::NoCoverage,
            full_coverage_stats: None,
            full_coverage_availability: common::FullCoverageAvailability::NotEnabled,
        };
        serde_json::to_value(vec![status]).expect("serialize fixture LineStatus")
    }

    #[tokio::test]
    #[ignore = "requires a live database; see the plan's Global Constraints for the \
                DATABASE_URL incantation, then run with `cargo test -p notifier \
                a_second_poll_over_an_unchanged_table_finds_no_new_candidates -- --ignored --test-threads=1`"]
    async fn a_second_poll_over_an_unchanged_table_finds_no_new_candidates() {
        let pool = connect().await;
        let line_id = "TEST-NOTIFIER-CURSOR-LINE";
        cleanup_line_history(&pool, line_id).await;

        let good = status_json(common::Severity::GoodService);
        let severe = status_json(common::Severity::SevereDelays);
        sqlx::query("INSERT INTO line_status_history (line_id, statuses, computed_at) VALUES ($1, $2, NOW())")
            .bind(line_id)
            .bind(&good)
            .execute(&pool)
            .await
            .expect("seed first history row");
        sqlx::query("INSERT INTO line_status_history (line_id, statuses, computed_at) VALUES ($1, $2, NOW())")
            .bind(line_id)
            .bind(&severe)
            .execute(&pool)
            .await
            .expect("seed second (transitioned) history row");

        let cursor_name = "line_status_history";
        let cursor = read_cursor(&pool, cursor_name).await.expect("read cursor");
        let (
            first_pass,
            PollWindow {
                observed_max_id, ..
            },
        ) = poll_line_candidates(&pool, cursor.last_processed_id, TEST_POLL_BATCH_ROWS)
            .await
            .expect("first poll");
        let candidate = first_pass
            .iter()
            .find(|c| c.line_id == line_id)
            .expect("the transition must be a candidate");
        assert_eq!(candidate.previous_rank, 0);
        assert!(candidate.new_rank > 0);

        // `Duration::zero()` grace: this test is about the POLL's own
        // since-id behavior, so the watermark is promoted immediately here.
        // The grace window itself is covered by
        // `advance_cursor_with_grace_only_promotes_a_proposal_once_it_has_aged`
        // and its sibling below.
        let advanced = advance_cursor_with_grace(
            &pool,
            cursor_name,
            &cursor,
            observed_max_id,
            Utc::now(),
            chrono::Duration::zero(),
        )
        .await
        .expect("advance");

        let (second_pass, _) =
            poll_line_candidates(&pool, advanced.max(observed_max_id), TEST_POLL_BATCH_ROWS)
                .await
                .expect("second poll");
        assert!(
            second_pass.iter().all(|c| c.line_id != line_id),
            "an unchanged table must produce zero new candidates for this line on a repeat poll"
        );

        cleanup_line_history(&pool, line_id).await;
    }

    /// Seeds `(severity, age in minutes)` history rows for `line_id`, oldest
    /// id first, returning their ids.
    async fn seed_aged_history(
        pool: &PgPool,
        line_id: &str,
        rows: &[(common::Severity, i64)],
    ) -> Vec<i64> {
        let mut ids = Vec::new();
        for (severity, age_minutes) in rows {
            let id: i64 = sqlx::query_scalar(
                "INSERT INTO line_status_history (line_id, statuses, computed_at) \
                 VALUES ($1, $2, now() - make_interval(mins => $3::int)) RETURNING id",
            )
            .bind(line_id)
            .bind(status_json(*severity))
            .bind(*age_minutes as i32)
            .fetch_one(pool)
            .await
            .expect("seed aged history row");
            ids.push(id);
        }
        ids
    }

    fn stale_skips(rendered: &str) -> u64 {
        let prefix = format!(
            "{}{{reason=\"stale\"}} ",
            ds_runtime::metrics::metric_name(LINE_HISTORY_SKIPPED_METRIC)
        );
        rendered
            .lines()
            .find_map(|line| line.strip_prefix(&prefix)?.trim().parse().ok())
            .unwrap_or(0)
    }

    /// Plan 3c.4: a burst of history rows, all but the last older than 15
    /// minutes (a stream backlog applied late), yields only the last change
    /// as a candidate; the rest are counted as stale, and the cursor's
    /// window still covers them. The fresh row is compared with the newest
    /// stale row's statuses, not with what preceded the burst. With the
    /// skip off (`None`, `LINE_HISTORY_MAX_AGE_SECS=0`) every transition is
    /// a candidate, as before.
    #[tokio::test]
    #[ignore = "requires a live database; run with `cargo test -p notifier \
                stale_line_history -- --ignored --test-threads=1`"]
    async fn stale_line_history_rows_are_skipped_but_advance_the_cursor_and_feed_previous() {
        let pool = connect().await;
        let line_id = "TEST-NOTIFIER-STALE-LINE";
        cleanup_line_history(&pool, line_id).await;
        let since: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(id), 0) FROM line_status_history")
            .fetch_one(&pool)
            .await
            .expect("read the head id");

        let ids = seed_aged_history(
            &pool,
            line_id,
            &[
                (common::Severity::GoodService, 60),
                (common::Severity::SevereDelays, 45),
                (common::Severity::GoodService, 30),
                (common::Severity::MinorDelays, 20),
                // Fresh: compared with MinorDelays (rank 3), not GoodService.
                (common::Severity::SevereDelays, 0),
            ],
        )
        .await;

        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let (candidates, window) = {
            let _local = metrics::set_default_local_recorder(&recorder);
            poll_line_candidates_with_max_age(
                &pool,
                since,
                TEST_POLL_BATCH_ROWS,
                Some(chrono::Duration::minutes(15)),
            )
            .await
            .expect("poll with the skip on")
        };
        let ours: Vec<&LineCandidate> =
            candidates.iter().filter(|c| c.line_id == line_id).collect();
        assert_eq!(ours.len(), 1, "only the fresh row is a candidate");
        assert_eq!(ours[0].id, ids[4]);
        assert_eq!(
            ours[0].previous_rank,
            severity_rank(common::Severity::MinorDelays),
            "the previous status is the newest stale row's"
        );
        assert_eq!(
            ours[0].new_rank,
            severity_rank(common::Severity::SevereDelays)
        );
        assert!(
            window.observed_max_id >= ids[4],
            "the cursor moves past every row, stale or not"
        );
        assert_eq!(stale_skips(&handle.render()), 4, "the four stale rows");

        // Off: every transition, stale or not, is a candidate.
        let (all, _) = poll_line_candidates_with_max_age(&pool, since, TEST_POLL_BATCH_ROWS, None)
            .await
            .expect("poll with the skip off");
        let all_ours: Vec<i64> = all
            .iter()
            .filter(|c| c.line_id == line_id)
            .map(|c| c.id)
            .collect();
        assert_eq!(all_ours, ids[1..].to_vec());

        cleanup_line_history(&pool, line_id).await;
    }

    /// Transit plan 4.7 (spec §12.2): a transit line's history row compares
    /// on its headline. Minor delays to "No reported disruption" is a
    /// transition; one that only adds, drops or swaps Information
    /// situations behind the headline is not; a stale row is skipped and
    /// counted.
    #[tokio::test]
    #[ignore = "requires a live database; run with `cargo test -p notifier \
                transit_line_history -- --ignored --test-threads=1`"]
    async fn transit_line_history_compares_on_the_headline_without_information() {
        use common::Severity::{Information, MinorDelays, NoReportedDisruption};

        let pool = connect().await;
        let line_id = "test-notifier:blue";
        cleanup_line_history(&pool, line_id).await;
        let since: i64 = sqlx::query_scalar("SELECT COALESCE(MAX(id), 0) FROM line_status_history")
            .fetch_one(&pool)
            .await
            .expect("read the head id");
        let mut ids = Vec::new();
        for (severities, age_minutes) in [
            (vec![MinorDelays], 0),
            (vec![NoReportedDisruption], 0),
            (vec![NoReportedDisruption, Information], 0),
            (vec![NoReportedDisruption, Information, Information], 0),
            (vec![MinorDelays, Information], 30),
            (vec![NoReportedDisruption], 0),
        ] {
            let statuses: Vec<serde_json::Value> =
                severities.into_iter().map(status_json).collect();
            let statuses = serde_json::Value::Array(
                statuses
                    .into_iter()
                    .flat_map(|s| s.as_array().cloned().unwrap_or_default())
                    .collect(),
            );
            let id: i64 = sqlx::query_scalar(
                "INSERT INTO line_status_history (line_id, statuses, computed_at) \
                 VALUES ($1, $2, now() - make_interval(mins => $3::int)) RETURNING id",
            )
            .bind(line_id)
            .bind(statuses)
            .bind(age_minutes)
            .fetch_one(&pool)
            .await
            .expect("seed transit history row");
            ids.push(id);
        }

        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let (candidates, _) = {
            let _local = metrics::set_default_local_recorder(&recorder);
            poll_line_candidates_with_max_age(
                &pool,
                since,
                TEST_POLL_BATCH_ROWS,
                Some(chrono::Duration::minutes(15)),
            )
            .await
            .expect("poll")
        };
        let ours: Vec<(i64, u8, u8)> = candidates
            .iter()
            .filter(|c| c.line_id == line_id)
            .map(|c| (c.id, c.previous_rank, c.new_rank))
            .collect();
        let minor = severity_rank(MinorDelays);
        // Row 1: Minor delays to No reported disruption, pushed. Rows 2 and
        // 3: Information only, nothing. Row 4 is stale (skipped and
        // counted); row 5 compares with it, Minor delays to No reported
        // disruption again.
        assert_eq!(ours, [(ids[1], minor, 0), (ids[5], minor, 0)]);
        assert_eq!(stale_skips(&handle.render()), 1);
        cleanup_line_history(&pool, line_id).await;
    }

    /// Plan 3c.4: a fresh row whose status equals the stale row before it is
    /// no transition at all, even though it differs from the last row the
    /// notifier saw before the burst.
    #[tokio::test]
    #[ignore = "requires a live database; run with `cargo test -p notifier \
                stale_line_history -- --ignored --test-threads=1`"]
    async fn stale_line_history_a_fresh_row_equal_to_the_stale_one_is_no_transition() {
        let pool = connect().await;
        let line_id = "TEST-NOTIFIER-STALE-SAME";
        cleanup_line_history(&pool, line_id).await;
        let anchor =
            seed_aged_history(&pool, line_id, &[(common::Severity::GoodService, 90)]).await;
        let _ = seed_aged_history(
            &pool,
            line_id,
            &[
                (common::Severity::SevereDelays, 40),
                (common::Severity::SevereDelays, 0),
            ],
        )
        .await;
        // The anchor is at or below the cursor, as after an earlier cycle.
        let (candidates, _) = poll_line_candidates_with_max_age(
            &pool,
            anchor[0],
            TEST_POLL_BATCH_ROWS,
            Some(chrono::Duration::minutes(15)),
        )
        .await
        .expect("poll");
        assert!(
            candidates.iter().all(|c| c.line_id != line_id),
            "Severe after a stale Severe is no change"
        );
        cleanup_line_history(&pool, line_id).await;
    }

    /// Finding 2's regression test: ONE undecodable `statuses` row must not
    /// stall notifications for everyone, for ever.
    ///
    /// Seeds a row whose `statuses` JSONB is not a `Vec<LineStatus>` at all
    /// (the shape a partially-written row, or one written by a different
    /// build of `common::LineStatus`, really takes) on one line, plus a
    /// genuine severity transition on ANOTHER line with a HIGHER id. Before
    /// this fix, `serde_json::from_value(...)?` inside the row loop returned
    /// `Err` out of `poll_line_candidates`, which aborted `run_cycle` before
    /// `advance_cursor` -- so the bad row was never passed, the transition
    /// after it was never seen, and every subsequent cycle failed at the
    /// identical point, for every user, for both the line and the train half
    /// of the cycle.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                one_undecodable_row_is_skipped_and_never_stalls_the_poll -- --ignored \
                --test-threads=1`"]
    async fn one_undecodable_row_is_skipped_and_never_stalls_the_poll() {
        let pool = connect().await;
        let bad_line = "TEST-NOTIFIER-BADROW-LINE";
        let good_line = "TEST-NOTIFIER-GOODROW-LINE";
        cleanup_line_history(&pool, bad_line).await;
        cleanup_line_history(&pool, good_line).await;

        let start = read_cursor(&pool, "line_status_history")
            .await
            .expect("read cursor")
            .last_processed_id;

        let bad_id: i64 = sqlx::query_scalar(
            "INSERT INTO line_status_history (line_id, statuses, computed_at) \
             VALUES ($1, '{\"nope\": \"not a LineStatus array\"}'::jsonb, NOW()) RETURNING id",
        )
        .bind(bad_line)
        .fetch_one(&pool)
        .await
        .expect("seed the undecodable row");

        // A real transition on a DIFFERENT line, after the bad row.
        sqlx::query("INSERT INTO line_status_history (line_id, statuses, computed_at) VALUES ($1, $2, NOW())")
            .bind(good_line)
            .bind(status_json(common::Severity::GoodService))
            .execute(&pool)
            .await
            .expect("seed first good row");
        let good_id: i64 = sqlx::query_scalar(
            "INSERT INTO line_status_history (line_id, statuses, computed_at) \
             VALUES ($1, $2, NOW()) RETURNING id",
        )
        .bind(good_line)
        .bind(status_json(common::Severity::SevereDelays))
        .fetch_one(&pool)
        .await
        .expect("seed the transitioned good row");

        let (
            candidates,
            PollWindow {
                observed_max_id, ..
            },
        ) = poll_line_candidates(&pool, start, TEST_POLL_BATCH_ROWS)
            .await
            .expect("the poll must SUCCEED despite an undecodable row -- this is the whole fix");

        assert!(
            candidates.iter().all(|c| c.line_id != bad_line),
            "the undecodable row must be skipped, not turned into a candidate"
        );
        let good = candidates
            .iter()
            .find(|c| c.line_id == good_line)
            .expect("the real transition AFTER the bad row must still be found");
        assert_eq!(good.id, good_id);
        assert!(good.new_rank > 0);
        assert!(
            observed_max_id >= good_id && observed_max_id > bad_id,
            "the watermark this poll reports must cover every row it SAW (including the skipped \
             one), so the cursor can move past the bad row instead of re-reading it for ever"
        );

        cleanup_line_history(&pool, bad_line).await;
        cleanup_line_history(&pool, good_line).await;
    }

    /// Regression test for the 2026-09-26 perf rewrite of
    /// `poll_line_candidates`'s `previous_statuses` lookup (correlated
    /// subquery -> window function over a `candidates ∪ per-line anchor
    /// row` CTE, see that function's own doc comment for the full
    /// mechanism and the live slow-query evidence). Proves the new query
    /// returns BYTE-IDENTICAL `previous_statuses` to the old correlated
    /// subquery it replaced, for every row shape that matters:
    ///
    /// * `a2`: the FIRST row past the cursor for a line that has real
    ///   history strictly BEFORE the cursor (`a1`, at `since_id` itself).
    ///   This is exactly the case a naive `LAG(...) OVER (PARTITION BY
    ///   line_id ORDER BY id)` computed only over `id > $1` gets wrong: it
    ///   would return NULL here (no earlier row inside its own window),
    ///   while the old subquery (and this rewrite's anchor row) correctly
    ///   finds `a1`.
    /// * `a3`: chains off `a2` (the immediately preceding row within the
    ///   candidate set itself), not off the anchor -- proves the window
    ///   function doesn't just always fall back to the anchor.
    /// * `b1`: a brand-new line with NO row at all before the cursor -- the
    ///   cold-start case, `previous_statuses` must stay NULL for both
    ///   versions, and `poll_line_candidates` must not surface it as a
    ///   candidate at all (Decision 3's guard, `is_severity_transition`'s
    ///   `None` branch).
    #[derive(Debug, sqlx::FromRow, PartialEq)]
    struct RawPrevRow {
        id: i64,
        previous_statuses: Option<serde_json::Value>,
    }

    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                poll_line_candidates_previous_statuses_matches_the_old_correlated_subquery_semantics \
                -- --ignored --test-threads=1`"]
    async fn poll_line_candidates_previous_statuses_matches_the_old_correlated_subquery_semantics()
    {
        let pool = connect().await;
        let line_a = "TEST-NOTIFIER-WINDOWFN-LINE-A";
        let line_b = "TEST-NOTIFIER-WINDOWFN-LINE-B";
        cleanup_line_history(&pool, line_a).await;
        cleanup_line_history(&pool, line_b).await;

        let good_json = status_json(common::Severity::GoodService);
        let minor_json = status_json(common::Severity::MinorDelays);
        let severe_json = status_json(common::Severity::SevereDelays);

        // Line A: one row BEFORE the cursor (the anchor), then two rows
        // after it.
        let a1: i64 = sqlx::query_scalar(
            "INSERT INTO line_status_history (line_id, statuses, computed_at) \
             VALUES ($1, $2, NOW()) RETURNING id",
        )
        .bind(line_a)
        .bind(&good_json)
        .fetch_one(&pool)
        .await
        .expect("seed line A anchor row");
        let since_id = a1; // the cursor sits right after the anchor row

        let a2: i64 = sqlx::query_scalar(
            "INSERT INTO line_status_history (line_id, statuses, computed_at) \
             VALUES ($1, $2, NOW()) RETURNING id",
        )
        .bind(line_a)
        .bind(&minor_json)
        .fetch_one(&pool)
        .await
        .expect("seed line A first post-cursor row");

        let a3: i64 = sqlx::query_scalar(
            "INSERT INTO line_status_history (line_id, statuses, computed_at) \
             VALUES ($1, $2, NOW()) RETURNING id",
        )
        .bind(line_a)
        .bind(&severe_json)
        .fetch_one(&pool)
        .await
        .expect("seed line A second post-cursor row");

        // Line B: no row at all before the cursor -- the cold-start case.
        let b1: i64 = sqlx::query_scalar(
            "INSERT INTO line_status_history (line_id, statuses, computed_at) \
             VALUES ($1, $2, NOW()) RETURNING id",
        )
        .bind(line_b)
        .bind(&good_json)
        .fetch_one(&pool)
        .await
        .expect("seed line B first-ever row");

        let old_rows: Vec<RawPrevRow> = sqlx::query_as(
            "SELECT h.id, \
                    (SELECT h2.statuses FROM line_status_history h2 \
                       WHERE h2.line_id = h.line_id AND h2.id < h.id \
                       ORDER BY h2.id DESC LIMIT 1) AS previous_statuses \
             FROM line_status_history h \
             WHERE h.id > $1 AND h.line_id IN ($2, $3) \
             ORDER BY h.id",
        )
        .bind(since_id)
        .bind(line_a)
        .bind(line_b)
        .fetch_all(&pool)
        .await
        .expect("run the OLD correlated-subquery version");

        let new_rows: Vec<RawPrevRow> = sqlx::query_as(
            "WITH candidates AS ( \
                 SELECT id, line_id, statuses FROM line_status_history \
                 WHERE id > $1 AND line_id IN ($2, $3) \
             ), \
             anchors AS ( \
                 SELECT DISTINCT ON (line_id) id, line_id, statuses \
                 FROM line_status_history \
                 WHERE id <= $1 AND line_id IN (SELECT DISTINCT line_id FROM candidates) \
                 ORDER BY line_id, id DESC \
             ), \
             combined AS ( \
                 SELECT id, line_id, statuses FROM candidates \
                 UNION ALL \
                 SELECT id, line_id, statuses FROM anchors \
             ), \
             windowed AS ( \
                 SELECT id, line_id, statuses, \
                        LAG(statuses) OVER (PARTITION BY line_id ORDER BY id) AS previous_statuses \
                 FROM combined \
             ) \
             SELECT id, previous_statuses FROM windowed WHERE id > $1 ORDER BY id",
        )
        .bind(since_id)
        .bind(line_a)
        .bind(line_b)
        .fetch_all(&pool)
        .await
        .expect("run the NEW window-function version (same SQL poll_line_candidates uses)");

        assert_eq!(
            new_rows, old_rows,
            "the window-function rewrite must return byte-identical previous_statuses to the \
             old correlated subquery for every row, including the cursor-boundary anchor case"
        );
        assert_eq!(
            old_rows.len(),
            3,
            "sanity: exactly a2, a3, b1 are past since_id"
        );
        assert_eq!(
            old_rows
                .iter()
                .find(|r| r.id == a2)
                .unwrap()
                .previous_statuses,
            Some(good_json.clone()),
            "a2's previous_statuses must be the ANCHOR row's statuses (id <= since_id), not NULL \
             -- this is exactly what a naive LAG() computed only over id > $1 would get wrong"
        );
        assert_eq!(
            old_rows
                .iter()
                .find(|r| r.id == a3)
                .unwrap()
                .previous_statuses,
            Some(minor_json.clone()),
            "a3 must chain off a2 (the immediately preceding row), not the anchor"
        );
        assert_eq!(
            old_rows
                .iter()
                .find(|r| r.id == b1)
                .unwrap()
                .previous_statuses,
            None,
            "b1 has no earlier row at all -- previous_statuses must be NULL"
        );

        // Confirm the real entry point agrees: a2 (GoodService ->
        // MinorDelays) and a3 (MinorDelays -> SevereDelays) are both
        // severity transitions and must surface with the matching
        // previous_rank; b1 (cold start) must never be a candidate.
        let (found, _) = poll_line_candidates(&pool, since_id, TEST_POLL_BATCH_ROWS)
            .await
            .expect("poll_line_candidates");
        let found_a2 = found
            .iter()
            .find(|c| c.id == a2)
            .expect("a2 must be a candidate");
        assert_eq!(
            found_a2.previous_rank,
            severity_rank(common::Severity::GoodService)
        );
        let found_a3 = found
            .iter()
            .find(|c| c.id == a3)
            .expect("a3 must be a candidate");
        assert_eq!(
            found_a3.previous_rank,
            severity_rank(common::Severity::MinorDelays)
        );
        assert!(
            found.iter().all(|c| c.id != b1),
            "b1 is a cold start (no previous history) and must never be a candidate"
        );

        cleanup_line_history(&pool, line_a).await;
        cleanup_line_history(&pool, line_b).await;
    }

    /// Finding 6's regression test: the cursor must not jump straight to the
    /// maximum id it saw, because ids are allocated at INSERT time and become
    /// visible at COMMIT time -- so a lower id can still be in flight when a
    /// higher one has already been observed. Asserts the two-phase promotion:
    /// a proposal inside the grace window does NOT move `last_processed_id`,
    /// and the same proposal DOES once it has aged past the window.
    ///
    /// **Finding H2 (2026-09 security/bug review).** This test's calls used
    /// to be spaced `t0`, `t0+60s`, `t0+300s` -- that last, 240-second jump
    /// is NOT the real deployed cadence (`poll_interval_secs=60`, this
    /// cursor's caller runs `advance_cursor_with_grace` roughly once per
    /// `poll_interval_secs`, never in one big leap), and it happened to be
    /// large enough on its own to satisfy `now - observed_at >= grace` even
    /// under the pre-fix bug that unconditionally re-stamped
    /// `pending_observed_at = now` on every single call: the bug reset the
    /// proposal's recorded observed-at to `t0+60` on the SECOND call, but
    /// `t0+300 - (t0+60) = 240s`, still `>= 120s` grace, so the buggy
    /// implementation promoted anyway and this test passed despite the bug.
    /// It has been changed below to poll at the REAL `60s` cadence
    /// throughout (`t0`, `t0+60`, `t0+120`, `t0+180`) -- under the pre-fix
    /// bug, the `t0+120` call would have seen `120 - 60 = 60s < 120s grace`
    /// and never promoted at all, which is exactly Finding H2 ("cursor
    /// never promotes" under realistic cadence). See
    /// `notifier_cursor_stuck_at_zero_is_the_h2_regression_this_fix_closes`
    /// below for many more such cycles at this same cadence, and
    /// `advance_cursor_with_grace_promotes_under_continuous_inserts`
    /// for the busy-table case (a new row in every poll interval).
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                advance_cursor_with_grace_only_promotes_a_proposal_once_it_has_aged -- --ignored \
                --test-threads=1`"]
    async fn advance_cursor_with_grace_only_promotes_a_proposal_once_it_has_aged() {
        let pool = connect().await;
        let cursor_name = "TEST-NOTIFIER-GRACE-CURSOR";
        sqlx::query("DELETE FROM notifier_cursor WHERE name = $1")
            .bind(cursor_name)
            .execute(&pool)
            .await
            .expect("clear fixture cursor");

        let grace = chrono::Duration::seconds(120);
        let t0 = Utc::now();

        let fresh = read_cursor(&pool, cursor_name).await.expect("read cursor");
        assert_eq!(fresh.last_processed_id, 0);
        assert_eq!(fresh.pending_id, None);

        // First cycle: observes id 100 and only PROPOSES it.
        let advanced = advance_cursor_with_grace(&pool, cursor_name, &fresh, 100, t0, grace)
            .await
            .expect("first advance");
        assert_eq!(
            advanced, 0,
            "an unaged proposal must not move the real watermark -- a transaction holding id 99 \
             may still be in flight, and nothing ever re-checks a row the cursor has passed"
        );
        let after_first = read_cursor(&pool, cursor_name)
            .await
            .expect("re-read cursor");
        assert_eq!(after_first.last_processed_id, 0);
        assert_eq!(after_first.pending_id, Some(100));

        // Second cycle, one real poll interval later (t0+60s), still inside
        // the grace window, and the SAME value still observed (the ordinary
        // case: nothing new has happened since): still no promotion.
        let inside = advance_cursor_with_grace(
            &pool,
            cursor_name,
            &after_first,
            100,
            t0 + chrono::Duration::seconds(60),
            grace,
        )
        .await
        .expect("second advance");
        assert_eq!(inside, 0, "60s < 120s grace -- still not promoted");
        let after_second_early = read_cursor(&pool, cursor_name)
            .await
            .expect("re-read cursor");
        assert_eq!(
            after_second_early.pending_id,
            Some(100),
            "the proposal is still the same value 100"
        );

        // Third cycle, ANOTHER real 60s poll interval later (t0+120s) --
        // still the SAME value 100, but the proposal was first observed at
        // t0, so it has now genuinely aged the full 120s grace window. This
        // is the exact call the pre-fix bug got wrong: it had reset
        // `pending_observed_at` to `t0+60` on the previous call, so it saw
        // only 60s of age here and never promoted at all under this
        // realistic, fixed-cadence timing.
        let promoted = advance_cursor_with_grace(
            &pool,
            cursor_name,
            &after_second_early,
            100,
            t0 + chrono::Duration::seconds(120),
            grace,
        )
        .await
        .expect("third advance");
        assert_eq!(
            promoted, 100,
            "once the proposal has aged past the grace window -- measured from when it was FIRST \
             observed, not from whenever this function last happened to be called -- it is safe \
             to promote"
        );
        let after_third = read_cursor(&pool, cursor_name)
            .await
            .expect("re-read cursor");
        assert_eq!(after_third.last_processed_id, 100);
        assert_eq!(after_third.pending_id, Some(100));

        // Fourth cycle (t0+180s): a genuinely NEW, higher id has now shown
        // up -- this becomes the new proposal, freshly timestamped.
        let advanced_again = advance_cursor_with_grace(
            &pool,
            cursor_name,
            &after_third,
            140,
            t0 + chrono::Duration::seconds(180),
            grace,
        )
        .await
        .expect("fourth advance");
        assert_eq!(
            advanced_again, 100,
            "last_processed_id does not move again just because a new proposal appeared"
        );
        let after_fourth = read_cursor(&pool, cursor_name)
            .await
            .expect("re-read cursor");
        assert_eq!(after_fourth.pending_id, Some(140));

        // Fifth cycle (t0+240s), still 140, unaged (only 60s since it was
        // first proposed at t0+180): still no promotion, and -- the same
        // stability property under test above -- its recorded observed-at
        // does not reset just because this cycle re-observed the same
        // value again.
        let still_unaged = advance_cursor_with_grace(
            &pool,
            cursor_name,
            &after_fourth,
            140,
            t0 + chrono::Duration::seconds(240),
            grace,
        )
        .await
        .expect("fifth advance");
        assert_eq!(
            still_unaged, 100,
            "60s < 120s grace -- 140 is not yet promotable"
        );
        let after_fifth = read_cursor(&pool, cursor_name)
            .await
            .expect("re-read cursor");
        assert_eq!(after_fifth.pending_id, Some(140));

        // Sixth cycle (t0+300s): 140 has now been stable for the full grace
        // window since t0+180, so it promotes.
        let promoted_again = advance_cursor_with_grace(
            &pool,
            cursor_name,
            &after_fifth,
            140,
            t0 + chrono::Duration::seconds(300),
            grace,
        )
        .await
        .expect("sixth advance");
        assert_eq!(promoted_again, 140);
        let after_sixth = read_cursor(&pool, cursor_name)
            .await
            .expect("re-read cursor");
        assert_eq!(after_sixth.last_processed_id, 140);

        // A watermark must never move backwards, even given a smaller
        // observation (rows deleted, or a stale proposal) -- now that 140 is
        // genuinely promoted, a much smaller `observed_max_id` must not pull
        // `last_processed_id` (or the tracked proposal) down with it.
        let backwards = advance_cursor_with_grace(
            &pool,
            cursor_name,
            &after_sixth,
            5,
            t0 + chrono::Duration::seconds(360),
            grace,
        )
        .await
        .expect("seventh advance");
        assert_eq!(backwards, 140);
        let after_seventh = read_cursor(&pool, cursor_name)
            .await
            .expect("re-read cursor");
        assert_eq!(after_seventh.pending_id, Some(140));

        sqlx::query("DELETE FROM notifier_cursor WHERE name = $1")
            .bind(cursor_name)
            .execute(&pool)
            .await
            .ok();
    }

    /// DB2-24: a poll reads at most one batch above the cursor, and an aged
    /// proposal is promoted only as far as the batch reached, then the rest
    /// on the next cycle.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                bounded_polls_walk_a_backlog_one_batch_at_a_time -- --ignored --test-threads=1`"]
    async fn bounded_polls_walk_a_backlog_one_batch_at_a_time() {
        let pool = connect().await;
        let line_id = "TEST-NOTIFIER-DB224-LINE";
        let cursor_name = "TEST-NOTIFIER-DB224-CURSOR";
        cleanup_line_history(&pool, line_id).await;

        let mut ids = Vec::new();
        for severity in [
            common::Severity::GoodService,
            common::Severity::SevereDelays,
            common::Severity::GoodService,
        ] {
            let id: i64 = sqlx::query_scalar(
                "INSERT INTO line_status_history (line_id, statuses, computed_at) \
                 VALUES ($1, $2, NOW()) RETURNING id",
            )
            .bind(line_id)
            .bind(status_json(severity))
            .fetch_one(&pool)
            .await
            .expect("seed history row");
            ids.push(id);
        }
        let since = ids[0] - 1;

        let (first, first_window) = poll_line_candidates(&pool, since, 2)
            .await
            .expect("first batch");
        assert_eq!(
            first_window,
            PollWindow {
                observed_max_id: ids[2],
                read_through: Some(ids[1]),
            },
            "a full batch reports where it stopped, and the head it saw"
        );
        assert_eq!(
            first.iter().map(|c| c.id).collect::<Vec<_>>(),
            vec![ids[1]],
            "only the batch's own transition (good -> severe)"
        );

        // A cursor whose proposal (the head) has already aged.
        sqlx::query("DELETE FROM notifier_cursor WHERE name = $1")
            .bind(cursor_name)
            .execute(&pool)
            .await
            .expect("clear fixture cursor");
        let now = Utc::now();
        let grace = chrono::Duration::seconds(120);
        sqlx::query(
            "INSERT INTO notifier_cursor (name, last_processed_id, pending_id, pending_observed_at) \
             VALUES ($1, $2, $3, $4)",
        )
        .bind(cursor_name)
        .bind(since)
        .bind(ids[2])
        .bind(now - chrono::Duration::hours(1))
        .execute(&pool)
        .await
        .expect("seed cursor");
        let cursor = read_cursor(&pool, cursor_name).await.expect("read");
        let promoted = advance_cursor_with_grace_bounded(
            &pool,
            cursor_name,
            &cursor,
            first_window,
            now,
            grace,
        )
        .await
        .expect("first advance");
        assert_eq!(
            promoted, ids[1],
            "never promoted past what this cycle actually read"
        );
        let cursor = read_cursor(&pool, cursor_name).await.expect("read");
        assert_eq!(cursor.pending_id, Some(ids[2]), "the rest stays pending");

        let (second, second_window) = poll_line_candidates(&pool, cursor.last_processed_id, 2)
            .await
            .expect("second batch");
        assert_eq!(second_window.read_through, None, "the backlog is drained");
        assert_eq!(second.len(), 1);
        assert_eq!(second[0].id, ids[2]);
        assert_eq!(
            second[0].previous_rank,
            severity_rank(common::Severity::SevereDelays),
            "the batch boundary keeps the previous row via the anchor"
        );
        let promoted = advance_cursor_with_grace_bounded(
            &pool,
            cursor_name,
            &cursor,
            second_window,
            now,
            grace,
        )
        .await
        .expect("second advance");
        assert_eq!(
            promoted, ids[2],
            "the already-aged proposal completes on the very next cycle"
        );

        sqlx::query("DELETE FROM notifier_cursor WHERE name = $1")
            .bind(cursor_name)
            .execute(&pool)
            .await
            .ok();
        cleanup_line_history(&pool, line_id).await;
    }

    /// DB2-26: reading a cursor and "advancing" it to the values it already
    /// holds must not rewrite the row (same `xmin`); a real change must.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                read_and_unchanged_advance_do_not_rewrite_the_cursor_row -- --ignored \
                --test-threads=1`"]
    async fn read_and_unchanged_advance_do_not_rewrite_the_cursor_row() {
        let pool = connect().await;
        let cursor_name = "TEST-NOTIFIER-DB226-CURSOR";
        sqlx::query("DELETE FROM notifier_cursor WHERE name = $1")
            .bind(cursor_name)
            .execute(&pool)
            .await
            .expect("clear fixture cursor");
        let xmin = || async {
            sqlx::query_scalar::<_, String>(
                "SELECT xmin::text FROM notifier_cursor WHERE name = $1",
            )
            .bind(cursor_name)
            .fetch_one(&pool)
            .await
            .expect("xmin")
        };
        let grace = chrono::Duration::seconds(120);
        let t0 = Utc::now();

        let fresh = read_cursor(&pool, cursor_name)
            .await
            .expect("first read inserts");
        assert_eq!(fresh.last_processed_id, 0);
        let created = xmin().await;
        let reread = read_cursor(&pool, cursor_name).await.expect("second read");
        assert_eq!(reread.last_processed_id, 0);
        assert_eq!(xmin().await, created, "a read must not rewrite the row");

        advance_cursor_with_grace(&pool, cursor_name, &reread, 50, t0, grace)
            .await
            .expect("propose 50");
        let proposed = read_cursor(&pool, cursor_name).await.expect("read");
        assert_eq!(proposed.pending_id, Some(50));
        let after_proposal = xmin().await;
        assert_ne!(after_proposal, created, "a real change is written");

        // Same observation, still inside the grace window: nothing changes.
        advance_cursor_with_grace(
            &pool,
            cursor_name,
            &proposed,
            50,
            t0 + chrono::Duration::seconds(60),
            grace,
        )
        .await
        .expect("unchanged advance");
        assert_eq!(
            xmin().await,
            after_proposal,
            "an advance that stores the same values must not rewrite the row"
        );

        sqlx::query("DELETE FROM notifier_cursor WHERE name = $1")
            .bind(cursor_name)
            .execute(&pool)
            .await
            .ok();
    }

    /// Finding H2's direct regression test: repeatedly calling
    /// `advance_cursor_with_grace` at the REAL deployed cadence
    /// (`poll_interval_secs=60`) with a proposal that never changes must
    /// still eventually promote once `cursor_grace_seconds=120` has elapsed
    /// SINCE THE PROPOSAL FIRST APPEARED -- not "since this function was
    /// last called." Pre-fix, `pending_observed_at` was unconditionally
    /// re-stamped to `now` on every call regardless of whether
    /// `observed_max_id` changed, so consecutive 60s-apart calls always
    /// measured exactly 60s of age against the 120s grace threshold and NEVER
    /// promoted -- `last_processed_id` froze forever at 0 on a fresh deploy,
    /// exactly as this test seeds it. Runs ten full 60s ticks (far more than
    /// the two ticks needed) to also demonstrate the promoted state is
    /// stable/idempotent once reached, not a one-shot fluke.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                notifier_cursor_stuck_at_zero_is_the_h2_regression_this_fix_closes -- --ignored \
                --test-threads=1`"]
    async fn notifier_cursor_stuck_at_zero_is_the_h2_regression_this_fix_closes() {
        let pool = connect().await;
        let cursor_name = "TEST-NOTIFIER-H2-STUCK-CURSOR";
        sqlx::query("DELETE FROM notifier_cursor WHERE name = $1")
            .bind(cursor_name)
            .execute(&pool)
            .await
            .ok();

        let poll_interval = chrono::Duration::seconds(60); // config.rs's real default
        let grace = chrono::Duration::seconds(120); // config.rs's real default
        let t0 = Utc::now();

        let mut cursor = read_cursor(&pool, cursor_name).await.expect("read cursor");
        assert_eq!(cursor.last_processed_id, 0, "a fresh deploy starts at 0");

        // A stable observed_max_id of 100 for every tick -- e.g. a line
        // whose severity hasn't changed again since the one transition row
        // that put it there, or a train that has stopped generating fresh
        // `train_movement_events` rows. This is the ordinary, common case,
        // not a contrived edge case.
        const OBSERVED_MAX_ID: i64 = 100;

        // Tick 0 is the FIRST cycle ever to observe the value (at t0) -- it
        // can only ever propose, never promote, since nothing was pending
        // before. Ticks 1..=9 are nine further 60s-apart polls of the exact
        // same value, matching real deployed cadence.
        let mut promoted_on_tick = None;
        for tick in 0..10i64 {
            let now = t0 + poll_interval * tick as i32;
            let last_processed_id =
                advance_cursor_with_grace(&pool, cursor_name, &cursor, OBSERVED_MAX_ID, now, grace)
                    .await
                    .unwrap_or_else(|err| panic!("advance on tick {tick} failed: {err}"));
            cursor = read_cursor(&pool, cursor_name)
                .await
                .expect("re-read cursor");

            if last_processed_id == OBSERVED_MAX_ID && promoted_on_tick.is_none() {
                promoted_on_tick = Some(tick);
            }
            if let Some(first_tick) = promoted_on_tick {
                assert_eq!(
                    last_processed_id, OBSERVED_MAX_ID,
                    "tick {tick}: once promoted (at tick {first_tick}), the watermark must stay \
                     promoted on every later tick -- not flap back down"
                );
            } else {
                assert_eq!(
                    last_processed_id, 0,
                    "tick {tick}: must not promote before the proposal (first observed at t0) has \
                     aged the full `cursor_grace_seconds`"
                );
            }
        }

        assert_eq!(
            promoted_on_tick,
            Some(2),
            "the proposal was first observed at tick 0 (t0); by tick 2 (t0+120s) it has been \
             stable for exactly `cursor_grace_seconds`, so it must promote THEN. Before this fix, \
             `pending_observed_at` was re-stamped to `now` on every tick regardless of whether the \
             value changed, so consecutive 60s-apart ticks always measured only 60s of age against \
             the 120s grace threshold -- last_processed_id would still be 0 here, frozen forever, \
             which is Finding H2 exactly."
        );

        sqlx::query("DELETE FROM notifier_cursor WHERE name = $1")
            .bind(cursor_name)
            .execute(&pool)
            .await
            .ok();
    }

    /// H2, second pass (services review SVC-01): on a busy table the
    /// observed maximum moves on EVERY poll. The first H2 fix still replaced
    /// the proposal (restarting its grace window) whenever the observed
    /// value changed, so under continuous inserts `last_processed_id` never
    /// promoted at all -- and this test used to assert exactly that as
    /// intended behaviour. The grace window only protects rows BELOW a
    /// proposal, so an unpromoted proposal is now held fixed while newer
    /// rows arrive: it promotes once it has aged `grace`, and the newest
    /// observation becomes the next proposal on the following cycle.
    ///
    /// Polls at the real deployed cadence (60s interval, 120s grace) with a
    /// new row arriving every interval, and asserts the watermark keeps
    /// advancing (never more than grace + two intervals behind the head),
    /// only ever to a value that had been proposed at least `grace` earlier.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                advance_cursor_with_grace_promotes_under_continuous_inserts \
                -- --ignored --test-threads=1`"]
    async fn advance_cursor_with_grace_promotes_under_continuous_inserts() {
        let pool = connect().await;
        let cursor_name = "TEST-NOTIFIER-CONTINUOUS-CURSOR";
        sqlx::query("DELETE FROM notifier_cursor WHERE name = $1")
            .bind(cursor_name)
            .execute(&pool)
            .await
            .ok();

        let poll_interval = chrono::Duration::seconds(60);
        let grace = chrono::Duration::seconds(120);
        let t0 = Utc::now();

        let mut cursor = read_cursor(&pool, cursor_name).await.expect("read cursor");
        // Every value observed so far, with the time it was first observed.
        let mut observed: Vec<(i64, DateTime<Utc>)> = Vec::new();
        let mut promotions = Vec::new();
        let mut previous_last = 0;

        for tick in 0..=20i64 {
            let now = t0 + poll_interval * tick as i32;
            // A new row lands in every single poll interval.
            let observed_max_id = 100 + tick * 10;
            observed.push((observed_max_id, now));
            let last_processed_id =
                advance_cursor_with_grace(&pool, cursor_name, &cursor, observed_max_id, now, grace)
                    .await
                    .unwrap_or_else(|err| panic!("advance on tick {tick} failed: {err}"));
            cursor = read_cursor(&pool, cursor_name)
                .await
                .expect("re-read cursor");

            assert!(
                last_processed_id >= previous_last,
                "tick {tick}: the watermark must never move backwards"
            );
            if last_processed_id != previous_last {
                // Safety: only a value first observed at least `grace` ago
                // may be promoted.
                let first_seen = observed
                    .iter()
                    .find(|(id, _)| *id == last_processed_id)
                    .map_or_else(
                        || panic!("tick {tick}: promoted an id never observed"),
                        |(_, at)| *at,
                    );
                assert!(
                    now - first_seen >= grace,
                    "tick {tick}: promoted {last_processed_id} only {}s after it was first \
                     observed (grace is {}s)",
                    (now - first_seen).num_seconds(),
                    grace.num_seconds()
                );
                promotions.push(tick);
            }
            // Liveness: once warmed up, the watermark trails the head by at
            // most grace + two poll intervals.
            if tick >= 4 {
                let lag_ticks = (observed_max_id - last_processed_id) / 10;
                assert!(
                    lag_ticks <= 4,
                    "tick {tick}: watermark {last_processed_id} is {lag_ticks} polls behind the \
                     head {observed_max_id}; under continuous inserts it must keep promoting"
                );
            }
            previous_last = last_processed_id;
        }

        assert_eq!(
            promotions.first(),
            Some(&2),
            "the first proposal (tick 0) must promote as soon as it has aged the 120s grace, at \
             tick 2, even though a newer row arrived in every interval since"
        );
        assert!(
            promotions.len() >= 6,
            "the watermark must keep promoting under continuous inserts, got promotions at \
             {promotions:?}"
        );

        sqlx::query("DELETE FROM notifier_cursor WHERE name = $1")
            .bind(cursor_name)
            .execute(&pool)
            .await
            .ok();
    }

    /// Finding 6, the property that actually matters: a row that becomes
    /// visible AFTER a higher id was already observed is still picked up,
    /// because the cursor is still behind it while the proposal ages.
    ///
    /// Inserts the "late" row with a LOWER id than an already-observed one by
    /// exploiting the same mechanic the real bug does -- an open transaction
    /// holds its id until commit -- and asserts the next poll (run from the
    /// cursor's own `last_processed_id`, not from the observed maximum) still
    /// returns it. Under the pre-fix "MAX(id) observed" watermark the cursor
    /// would already be past this row and it would never be seen again.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                a_late_committing_lower_id_row_is_still_polled_inside_the_grace_window \
                -- --ignored --test-threads=1`"]
    async fn a_late_committing_lower_id_row_is_still_polled_inside_the_grace_window() {
        let pool = connect().await;
        let cursor_name = "TEST-NOTIFIER-LATECOMMIT-CURSOR";
        let line_id = "TEST-NOTIFIER-LATECOMMIT-LINE";
        sqlx::query("DELETE FROM notifier_cursor WHERE name = $1")
            .bind(cursor_name)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM line_status_history WHERE line_id = $1")
            .bind(line_id)
            .execute(&pool)
            .await
            .ok();

        let grace = chrono::Duration::seconds(120);
        let cursor = read_cursor(&pool, cursor_name).await.expect("read cursor");

        // A transaction that has taken its id but has NOT committed yet --
        // exactly the writer the old watermark lost.
        let mut slow_tx = pool.begin().await.expect("begin the slow writer");
        let late_id: i64 = sqlx::query_scalar(
            "INSERT INTO line_status_history (line_id, statuses, computed_at) \
             VALUES ($1, $2, NOW()) RETURNING id",
        )
        .bind(line_id)
        .bind(status_json(common::Severity::GoodService))
        .fetch_one(&mut *slow_tx)
        .await
        .expect("the slow writer takes its id");

        // Meanwhile a LATER transaction commits, and a cycle observes it.
        let visible_id: i64 = sqlx::query_scalar(
            "INSERT INTO line_status_history (line_id, statuses, computed_at) \
             VALUES ($1, $2, NOW()) RETURNING id",
        )
        .bind(line_id)
        .bind(status_json(common::Severity::MinorDelays))
        .fetch_one(&pool)
        .await
        .expect("the fast writer commits immediately");
        assert!(
            visible_id > late_id,
            "the still-uncommitted row must hold the LOWER id for this test to mean anything"
        );

        let (
            _,
            PollWindow {
                observed_max_id, ..
            },
        ) = poll_line_candidates(&pool, cursor.last_processed_id, TEST_POLL_BATCH_ROWS)
            .await
            .expect("first poll");
        assert!(
            observed_max_id >= visible_id,
            "the cycle observes the committed, higher id"
        );
        let advanced = advance_cursor_with_grace(
            &pool,
            cursor_name,
            &cursor,
            observed_max_id,
            Utc::now(),
            grace,
        )
        .await
        .expect("advance");
        assert!(
            advanced < late_id,
            "the real watermark must still be BEHIND the row that had not committed yet -- this \
             is precisely what 'MAX(id) observed' got wrong"
        );

        // The slow writer finally commits, out of id order.
        slow_tx
            .commit()
            .await
            .expect("the slow writer commits late");

        let after = read_cursor(&pool, cursor_name)
            .await
            .expect("re-read cursor");
        let (candidates, _) =
            poll_line_candidates(&pool, after.last_processed_id, TEST_POLL_BATCH_ROWS)
                .await
                .expect("second poll");
        assert!(
            candidates.iter().any(|c| c.id == visible_id)
                || poll_line_candidates(&pool, after.last_processed_id, TEST_POLL_BATCH_ROWS)
                    .await
                    .expect("re-poll")
                    .1
                    .observed_max_id
                    >= late_id,
            "the late row is inside the still-unpassed range, so a later cycle sees it"
        );
        let (
            _,
            PollWindow {
                observed_max_id: observed_after,
                ..
            },
        ) = poll_line_candidates(&pool, after.last_processed_id, TEST_POLL_BATCH_ROWS)
            .await
            .expect("third poll");
        assert!(
            observed_after >= late_id,
            "the late-committing row is still within this poll's range and is therefore evaluated \
             -- under the pre-fix watermark the cursor was already past it for ever"
        );

        sqlx::query("DELETE FROM line_status_history WHERE line_id = $1")
            .bind(line_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM notifier_cursor WHERE name = $1")
            .bind(cursor_name)
            .execute(&pool)
            .await
            .ok();
    }

    #[tokio::test]
    #[ignore = "requires a live database; see the plan's Global Constraints for the \
                DATABASE_URL incantation, then run with `cargo test -p notifier \
                push_subscriptions_round_trip_and_self_cleanup_on_delete -- --ignored --test-threads=1`"]
    async fn push_subscriptions_round_trip_and_self_cleanup_on_delete() {
        // Mirrors users.rs's own session_round_trip_creates_looks_up_and_deletes
        // shape -- this is the automated half of the 404/410 self-cleanup
        // path Task 5/6 exercise for real; Task 10's manual pass confirms
        // the real HTTP 404/410 trigger, this confirms the DB side of
        // "delete on expired" alone.
        let pool = connect().await;
        seed_user(&pool, "TEST-NOTIFIER-CLEANUP-USER").await;

        sqlx::query(
            "INSERT INTO push_subscriptions (user_id, endpoint, p256dh, auth, created_at, last_seen_at) \
             VALUES ($1, $2, $3, $4, NOW(), NOW())",
        )
        .bind("TEST-NOTIFIER-CLEANUP-USER")
        .bind("https://push.example/ep-cleanup-test")
        .bind("p256dh")
        .bind("auth")
        .execute(&pool)
        .await
        .expect("seed subscription");

        let subscriptions = push_subscriptions_for_user(&pool, "TEST-NOTIFIER-CLEANUP-USER")
            .await
            .expect("list");
        let seeded = subscriptions
            .iter()
            .find(|s| s.endpoint == "https://push.example/ep-cleanup-test")
            .expect("seeded row must be listed");

        delete_push_subscription(&pool, seeded.id)
            .await
            .expect("delete");

        let remaining: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM push_subscriptions WHERE endpoint = $1")
                .bind("https://push.example/ep-cleanup-test")
                .fetch_one(&pool)
                .await
                .expect("count after delete");
        assert_eq!(
            remaining, 0,
            "delete_push_subscription must actually remove the row"
        );

        sqlx::query("DELETE FROM users WHERE id = $1")
            .bind("TEST-NOTIFIER-CLEANUP-USER")
            .execute(&pool)
            .await
            .expect("cleanup fixture user");
    }

    /// DS-144: a leg saved before its train had a timetable stored no
    /// stations, and neither did its subscription's pins. The skip check's
    /// leg list and the push copy's journey context read the leg's route
    /// from its train instead of skipping it or naming nothing.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                a_leg_with_no_stations_of_its_own_reads_its_trains_route \
                -- --ignored --test-threads=1`"]
    async fn a_leg_with_no_stations_of_its_own_reads_its_trains_route() {
        let pool = connect().await;
        let user_id = "TEST-DS144-NOTIFIER-USER";
        let service_date: chrono::NaiveDate = "2026-09-22".parse().unwrap();
        sqlx::query("DELETE FROM users WHERE id = $1")
            .bind(user_id)
            .execute(&pool)
            .await
            .expect("clear a stale fixture user");
        seed_user(&pool, user_id).await;
        let trains_id: i64 = sqlx::query_scalar(
            "INSERT INTO trains (train_uid, service_date, origin_crs, destination_crs) \
             VALUES ('TEST-DS144-NOTIFIER-UID', $1, 'PAD', 'WOK') \
             ON CONFLICT (train_uid, service_date) DO UPDATE SET origin_crs = 'PAD' \
             RETURNING id",
        )
        .bind(service_date)
        .fetch_one(&pool)
        .await
        .expect("seed a trains row with a route");
        let subscription_id: i64 = sqlx::query_scalar(
            "INSERT INTO train_subscriptions (user_id, service_date, trains_id, resolution_status) \
             VALUES ($1, $2, $3, 'resolved') RETURNING id",
        )
        .bind(user_id)
        .bind(service_date)
        .bind(trains_id)
        .fetch_one(&pool)
        .await
        .expect("seed a subscription with no pins");
        let journey_id: i64 =
            sqlx::query_scalar("INSERT INTO journeys (user_id) VALUES ($1) RETURNING id")
                .bind(user_id)
                .fetch_one(&pool)
                .await
                .expect("seed journey");
        let journey_leg_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, service_date, train_subscription_id, match_mode) \
             VALUES ($1, 1, $2, $3, 'manual') RETURNING id",
        )
        .bind(journey_id)
        .bind(service_date)
        .bind(subscription_id)
        .fetch_one(&pool)
        .await
        .expect("seed a leg with no stations");

        let legs = list_committed_legs_for_today(&pool, service_date)
            .await
            .expect("list_committed_legs_for_today");
        let found = legs
            .iter()
            .find(|leg| leg.journey_leg_id == journey_leg_id)
            .expect("a leg with no stations of its own is still checked");
        assert_eq!(found.origin_crs, "PAD");
        assert_eq!(found.destination_crs, "WOK");

        let context = journey_leg_for_train_subscription(&pool, subscription_id)
            .await
            .expect("query")
            .expect("a journey leg");
        assert_eq!(context.origin_crs.as_deref(), Some("PAD"));
        assert_eq!(context.destination_crs.as_deref(), Some("WOK"));
        assert_eq!(context.journey_destination_crs.as_deref(), Some("WOK"));

        sqlx::query("DELETE FROM users WHERE id = $1")
            .bind(user_id)
            .execute(&pool)
            .await
            .expect("cleanup fixture user (cascades the journey and subscription)");
        sqlx::query("DELETE FROM trains WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .expect("cleanup fixture train");
    }

    #[tokio::test]
    #[ignore = "requires a live database with Phase 1's journeys/journey_legs tables \
                already migrated; run with `DATABASE_URL=... cargo test -p notifier \
                list_committed_legs_for_today_finds_a_bound_leg_with_a_live_sample \
                -- --ignored --test-threads=1`"]
    async fn list_committed_legs_for_today_finds_a_bound_leg_with_a_live_sample() {
        let pool = connect().await;
        let service_date: chrono::NaiveDate = "2026-09-22".parse().unwrap();
        seed_user(&pool, "TEST-SKIP-LEG-USER").await;

        let trains_id: i64 = sqlx::query_scalar(
            "INSERT INTO trains (train_uid, service_date, origin_crs) \
             VALUES ('TEST-SKIP-LEG-UID', $1, 'PAD') RETURNING id",
        )
        .bind(service_date)
        .fetch_one(&pool)
        .await
        .expect("seed trains row");

        let tracked_train_id: i64 = sqlx::query_scalar(
            "INSERT INTO train_subscriptions \
                (user_id, service_date, pin_origin_crs, pin_scheduled_departure, trains_id, resolution_status) \
             VALUES ($1, $2, 'RDG', $3, $4, 'resolved') RETURNING id",
        )
        .bind("TEST-SKIP-LEG-USER")
        .bind(service_date)
        .bind(service_date.and_hms_opt(9, 0, 0).unwrap().and_utc())
        .bind(trains_id)
        .fetch_one(&pool)
        .await
        .expect("seed train_subscriptions row");

        let journey_id: i64 = sqlx::query_scalar(
            "INSERT INTO journeys (user_id, custom_name) VALUES ($1, NULL) RETURNING id",
        )
        .bind("TEST-SKIP-LEG-USER")
        .fetch_one(&pool)
        .await
        .expect("seed journeys row");

        let journey_leg_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, origin_crs, destination_crs, service_date, train_subscription_id, match_mode) \
             VALUES ($1, 1, 'RDG', 'WOK', $2, $3, 'manual') RETURNING id",
        )
        .bind(journey_id)
        .bind(service_date)
        .bind(tracked_train_id)
        .fetch_one(&pool)
        .await
        .expect("seed journey_legs row");

        let legs = list_committed_legs_for_today(&pool, service_date)
            .await
            .expect("list_committed_legs_for_today");
        let found = legs
            .iter()
            .find(|leg| leg.journey_leg_id == journey_leg_id)
            .expect("the seeded leg must be returned");
        let public_id: String = sqlx::query_scalar("SELECT public_id FROM journeys WHERE id = $1")
            .bind(journey_id)
            .fetch_one(&pool)
            .await
            .expect("read journeys.public_id");
        assert_eq!(found.journey_public_id, public_id);
        let leg_public_id: String =
            sqlx::query_scalar("SELECT public_id FROM journey_legs WHERE id = $1")
                .bind(journey_leg_id)
                .fetch_one(&pool)
                .await
                .expect("read journey_legs.public_id");
        assert_eq!(found.journey_leg_public_id, leg_public_id);
        assert!(
            found.journey_leg_public_id.starts_with("l_")
                && found.journey_leg_public_id.len() == 34,
            "the opaque id is l_ and 32 hex digits, got {}",
            found.journey_leg_public_id
        );
        assert!(
            found.journey_public_id.starts_with("j_") && found.journey_public_id.len() == 34,
            "the opaque id is j_ and 32 hex digits, got {}",
            found.journey_public_id
        );
        assert_eq!(found.origin_crs, "RDG");
        assert_eq!(found.destination_crs, "WOK");
        assert_eq!(found.trains_id, trains_id);
        assert_eq!(found.train_origin_crs.as_deref(), Some("PAD"));

        sqlx::query("DELETE FROM journey_legs WHERE id = $1")
            .bind(journey_leg_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journeys WHERE id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM train_subscriptions WHERE id = $1")
            .bind(tracked_train_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM trains WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        cleanup_user_skip(&pool, "TEST-SKIP-LEG-USER").await;
    }

    /// 2026-10-08: trains can be tracked 28 days ahead (was 7). A far
    /// tracked train gets no early notification: the skip check only polls
    /// legs dated `today`, and train notifications come only from movement
    /// events, which a train 20 days out has none of.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                a_train_tracked_20_days_ahead_is_not_notified_early -- --ignored --test-threads=1`"]
    async fn a_train_tracked_20_days_ahead_is_not_notified_early() {
        let pool = connect().await;
        let user_id = "TEST-FAR-PIN-USER";
        let uid = "TEST-FAR-PIN-UID";
        sqlx::query("DELETE FROM trains WHERE train_uid = $1")
            .bind(uid)
            .execute(&pool)
            .await
            .expect("pre-clean trains");
        cleanup_user_skip(&pool, user_id).await;
        seed_user(&pool, user_id).await;
        let today: chrono::NaiveDate = common::zone::london_date(Utc::now());
        let far = today + chrono::Duration::days(20);

        let trains_id: i64 = sqlx::query_scalar(
            "INSERT INTO trains (train_uid, service_date, origin_crs) \
             VALUES ($1, $2, 'PAD') RETURNING id",
        )
        .bind(uid)
        .bind(far)
        .fetch_one(&pool)
        .await
        .expect("seed trains row");
        let tracked_train_id: i64 = sqlx::query_scalar(
            "INSERT INTO train_subscriptions \
                (user_id, service_date, pin_origin_crs, pin_scheduled_departure, trains_id, resolution_status) \
             VALUES ($1, $2, 'PAD', $3, $4, 'schedule_matched') RETURNING id",
        )
        .bind(user_id)
        .bind(far)
        .bind(far.and_hms_opt(9, 0, 0).unwrap().and_utc())
        .bind(trains_id)
        .fetch_one(&pool)
        .await
        .expect("seed train_subscriptions row");
        let journey_id: i64 = sqlx::query_scalar(
            "INSERT INTO journeys (user_id, custom_name) VALUES ($1, NULL) RETURNING id",
        )
        .bind(user_id)
        .fetch_one(&pool)
        .await
        .expect("seed journeys row");
        let journey_leg_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, origin_crs, destination_crs, service_date, train_subscription_id, match_mode) \
             VALUES ($1, 1, 'PAD', 'RDG', $2, $3, 'manual') RETURNING id",
        )
        .bind(journey_id)
        .bind(far)
        .bind(tracked_train_id)
        .fetch_one(&pool)
        .await
        .expect("seed journey_legs row");

        let legs = list_committed_legs_for_today(&pool, today)
            .await
            .expect("list_committed_legs_for_today");
        assert!(
            !legs.iter().any(|leg| leg.journey_leg_id == journey_leg_id),
            "a leg 20 days ahead is not skip-checked today"
        );
        let (candidates, _) = poll_train_candidates(&pool, 0, 0, TRAIN_POLL_BATCH_ROWS)
            .await
            .expect("poll_train_candidates");
        assert!(
            !candidates
                .iter()
                .any(|candidate| candidate.tracked_train_id == tracked_train_id),
            "no movement event, so no train notification"
        );

        sqlx::query("DELETE FROM journey_legs WHERE id = $1")
            .bind(journey_leg_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journeys WHERE id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM train_subscriptions WHERE id = $1")
            .bind(tracked_train_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM trains WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        cleanup_user_skip(&pool, user_id).await;
    }

    async fn cleanup_user_skip(pool: &PgPool, user_id: &str) {
        sqlx::query("DELETE FROM journey_leg_notification_state WHERE user_id = $1")
            .bind(user_id)
            .execute(pool)
            .await
            .ok();
        sqlx::query("DELETE FROM users WHERE id = $1")
            .bind(user_id)
            .execute(pool)
            .await
            .ok();
    }

    #[tokio::test]
    #[ignore = "requires a live database with Phase 1's journeys/journey_legs tables \
                already migrated; run with `DATABASE_URL=... cargo test -p notifier \
                skip_notification_state_round_trips -- --ignored --test-threads=1`"]
    async fn skip_notification_state_round_trips() {
        let pool = connect().await;
        seed_user(&pool, "TEST-SKIP-STATE-USER").await;
        let journey_id: i64 = sqlx::query_scalar(
            "INSERT INTO journeys (user_id, custom_name) VALUES ($1, NULL) RETURNING id",
        )
        .bind("TEST-SKIP-STATE-USER")
        .fetch_one(&pool)
        .await
        .expect("seed journeys row");
        let journey_leg_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_legs (journey_id, leg_order, origin_crs, destination_crs, service_date, match_mode) \
             VALUES ($1, 1, 'RDG', 'WOK', '2026-09-22', 'unmatched') RETURNING id",
        )
        .bind(journey_id)
        .fetch_one(&pool)
        .await
        .expect("seed journey_legs row");

        assert_eq!(
            skip_notification_state(&pool, "TEST-SKIP-STATE-USER", journey_leg_id)
                .await
                .expect("read before any write"),
            None
        );

        let now = Utc::now();
        upsert_skip_notification_state(&pool, "TEST-SKIP-STATE-USER", journey_leg_id, true, now)
            .await
            .expect("first upsert");
        assert_eq!(
            skip_notification_state(&pool, "TEST-SKIP-STATE-USER", journey_leg_id)
                .await
                .expect("read after first upsert"),
            Some(true)
        );

        upsert_skip_notification_state(&pool, "TEST-SKIP-STATE-USER", journey_leg_id, false, now)
            .await
            .expect("second upsert (resolved)");
        assert_eq!(
            skip_notification_state(&pool, "TEST-SKIP-STATE-USER", journey_leg_id)
                .await
                .expect("read after second upsert"),
            Some(false)
        );

        sqlx::query("DELETE FROM journey_legs WHERE id = $1")
            .bind(journey_leg_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journeys WHERE id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .ok();
        cleanup_user_skip(&pool, "TEST-SKIP-STATE-USER").await;
    }

    /// The push copy's journey context: the leg's POSITION (not its
    /// `leg_order`, which has gaps after a delete), station names for the
    /// leg, and the LAST leg's destination for "your journey to ...".
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                journey_leg_context_names_the_leg_and_the_journey_end -- --ignored --test-threads=1`"]
    async fn journey_leg_context_names_the_leg_and_the_journey_end() {
        let pool = connect().await;
        let user_id = "TEST-JOURNEY-LEG-CONTEXT-USER";
        seed_user(&pool, user_id).await;
        sqlx::query(
            "INSERT INTO stations (crs, name) VALUES ('ZZB', 'Test Change'), ('ZZD', 'Test End') \
             ON CONFLICT (crs) DO NOTHING",
        )
        .execute(&pool)
        .await
        .expect("seed stations");
        let trains_id: i64 = sqlx::query_scalar(
            "INSERT INTO trains (train_uid, service_date) VALUES ('TEST-JLC-UID', DATE '2026-09-22') \
             RETURNING id",
        )
        .fetch_one(&pool)
        .await
        .expect("seed trains row");
        let subscription_id: i64 = sqlx::query_scalar(
            "INSERT INTO train_subscriptions (user_id, trains_id, service_date) \
             VALUES ($1, $2, DATE '2026-09-22') RETURNING id",
        )
        .bind(user_id)
        .bind(trains_id)
        .fetch_one(&pool)
        .await
        .expect("seed subscription");
        let journey_id: i64 = sqlx::query_scalar(
            "INSERT INTO journeys (user_id, custom_name) VALUES ($1, NULL) RETURNING id",
        )
        .bind(user_id)
        .fetch_one(&pool)
        .await
        .expect("seed journey");
        sqlx::query(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, origin_crs, destination_crs, service_date, match_mode, \
                 train_subscription_id) \
             VALUES ($1, 2, 'ZZA', 'ZZB', DATE '2026-09-22', 'unmatched', NULL), \
                    ($1, 5, 'zzb', 'ZZC', DATE '2026-09-22', 'manual', $2), \
                    ($1, 7, 'ZZC', 'ZZD', DATE '2026-09-22', 'unmatched', NULL)",
        )
        .bind(journey_id)
        .bind(subscription_id)
        .execute(&pool)
        .await
        .expect("seed legs");

        let context = journey_leg_for_train_subscription(&pool, subscription_id)
            .await
            .expect("query")
            .expect("a journey leg");
        let public_id: String = sqlx::query_scalar("SELECT public_id FROM journeys WHERE id = $1")
            .bind(journey_id)
            .fetch_one(&pool)
            .await
            .expect("read journeys.public_id");
        assert_eq!(context.journey_public_id, public_id);
        assert_eq!(context.leg_position, 2);
        assert_eq!(context.total_legs, 3);
        assert_eq!(context.origin_name.as_deref(), Some("Test Change"));
        assert_eq!(context.destination_name, None);
        assert_eq!(context.journey_destination_crs.as_deref(), Some("ZZD"));
        assert_eq!(
            context.journey_destination_name.as_deref(),
            Some("Test End")
        );

        sqlx::query("DELETE FROM journeys WHERE id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM train_subscriptions WHERE id = $1")
            .bind(subscription_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM trains WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM stations WHERE crs IN ('ZZB', 'ZZD')")
            .execute(&pool)
            .await
            .ok();
        cleanup_user_skip(&pool, user_id).await;
    }

    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                poll_train_candidates_fans_out_one_trains_id_to_every_subscriber \
                -- --ignored --test-threads=1`"]
    async fn poll_train_candidates_fans_out_one_trains_id_to_every_subscriber() {
        let pool = connect().await;
        let service_date: chrono::NaiveDate = "2026-09-06".parse().unwrap();
        let trains_id = sqlx::query_scalar::<_, i64>(
            "INSERT INTO trains (train_uid, service_date) VALUES ('TEST-FANOUT-UID', $1) \
             RETURNING id",
        )
        .bind(service_date)
        .fetch_one(&pool)
        .await
        .expect("seed trains row");

        for user_id in ["TEST-FANOUT-USER-A", "TEST-FANOUT-USER-B"] {
            sqlx::query("INSERT INTO users (id, name) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING")
                .bind(user_id)
                .bind(user_id)
                .execute(&pool)
                .await
                .expect("seed fixture user");
            sqlx::query(
                "INSERT INTO train_subscriptions \
                    (user_id, service_date, pin_origin_crs, pin_scheduled_departure, trains_id, resolution_status) \
                 VALUES ($1, $2, 'EUS', $3, $4, 'resolved')",
            )
            .bind(user_id)
            .bind(service_date)
            .bind(service_date.and_hms_opt(19, 15, 0).unwrap().and_utc())
            .bind(trains_id)
            .execute(&pool)
            .await
            .expect("seed a subscription pointing at the shared train");
        }

        let (event_id,): (i64,) = sqlx::query_as(
            "INSERT INTO train_movement_events (trains_id, dedup_key, msg_type, raw_body) \
             VALUES ($1, 'test-fanout-dedup', '0003', '{}'::jsonb) RETURNING id",
        )
        .bind(trains_id)
        .fetch_one(&pool)
        .await
        .expect("seed a movement event for the shared train");
        sqlx::query(
            "INSERT INTO train_current_state (trains_id, status, delay_minutes) VALUES ($1, 'en_route', 20)",
        )
        .bind(trains_id)
        .execute(&pool)
        .await
        .expect("seed current state showing a real delay");

        let (
            candidates,
            PollWindow {
                observed_max_id: max_id,
                ..
            },
        ) = poll_train_candidates(&pool, event_id - 1, 15, TEST_POLL_BATCH_ROWS)
            .await
            .expect("poll_train_candidates");
        assert_eq!(max_id, event_id);
        assert_eq!(
            candidates.len(),
            2,
            "one physical train's delay must notify BOTH of its independent subscribers"
        );
        assert!(candidates.iter().all(|c| c.trains_id == trains_id));

        sqlx::query("DELETE FROM train_subscriptions WHERE trains_id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM trains WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        for user_id in ["TEST-FANOUT-USER-A", "TEST-FANOUT-USER-B"] {
            sqlx::query("DELETE FROM users WHERE id = $1")
                .bind(user_id)
                .execute(&pool)
                .await
                .ok();
        }
    }

    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                candidates_for_trains_id_excludes_a_deactivated_subscription \
                -- --ignored --test-threads=1`"]
    async fn candidates_for_trains_id_excludes_a_deactivated_subscription() {
        // 2026-09 review finding (Medium), the notifier-side half of the
        // "Change train" orphan-subscription fix: `journeys::
        // set_leg_train_subscription` (crates/api) now sets
        // `notifications_enabled = FALSE` on a leg's old subscription once
        // it becomes unreferenced. This pins down that this query actually
        // honours that flag -- before this fix, the column was never
        // consulted here at all, so a "deactivated" subscription would
        // still generate notifications forever.
        let pool = connect().await;
        let service_date: chrono::NaiveDate = "2026-09-06".parse().unwrap();
        let trains_id = sqlx::query_scalar::<_, i64>(
            "INSERT INTO trains (train_uid, service_date) VALUES ('TEST-DISABLED-SUB-UID', $1) \
             RETURNING id",
        )
        .bind(service_date)
        .fetch_one(&pool)
        .await
        .expect("seed trains row");

        for user_id in [
            "TEST-DISABLED-SUB-USER-ENABLED",
            "TEST-DISABLED-SUB-USER-DISABLED",
        ] {
            sqlx::query("INSERT INTO users (id, name) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING")
                .bind(user_id)
                .bind(user_id)
                .execute(&pool)
                .await
                .expect("seed fixture user");
        }
        sqlx::query(
            "INSERT INTO train_subscriptions \
                (user_id, service_date, pin_origin_crs, pin_scheduled_departure, trains_id, resolution_status) \
             VALUES ($1, $2, 'EUS', $3, $4, 'resolved')",
        )
        .bind("TEST-DISABLED-SUB-USER-ENABLED")
        .bind(service_date)
        .bind(service_date.and_hms_opt(19, 15, 0).unwrap().and_utc())
        .bind(trains_id)
        .execute(&pool)
        .await
        .expect("seed the still-enabled subscription");
        let (disabled_id,): (i64,) = sqlx::query_as(
            "INSERT INTO train_subscriptions \
                (user_id, service_date, pin_origin_crs, pin_scheduled_departure, trains_id, resolution_status, notifications_enabled) \
             VALUES ($1, $2, 'EUS', $3, $4, 'resolved', FALSE) RETURNING id",
        )
        .bind("TEST-DISABLED-SUB-USER-DISABLED")
        .bind(service_date)
        .bind(service_date.and_hms_opt(19, 15, 0).unwrap().and_utc())
        .bind(trains_id)
        .fetch_one(&pool)
        .await
        .expect("seed the deactivated (orphaned) subscription");

        sqlx::query(
            "INSERT INTO train_current_state (trains_id, status, delay_minutes) VALUES ($1, 'en_route', 20)",
        )
        .bind(trains_id)
        .execute(&pool)
        .await
        .expect("seed current state showing a real delay");

        let candidates = candidates_for_trains_id(&pool, trains_id, 15)
            .await
            .expect("candidates_for_trains_id");
        assert_eq!(
            candidates.len(),
            1,
            "the deactivated subscription must not produce a candidate"
        );
        assert_eq!(candidates[0].user_id, "TEST-DISABLED-SUB-USER-ENABLED");
        assert!(
            candidates.iter().all(|c| c.tracked_train_id != disabled_id),
            "the deactivated subscription's own id must not appear at all"
        );

        sqlx::query("DELETE FROM train_current_state WHERE trains_id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM train_subscriptions WHERE trains_id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM trains WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        for user_id in [
            "TEST-DISABLED-SUB-USER-ENABLED",
            "TEST-DISABLED-SUB-USER-DISABLED",
        ] {
            sqlx::query("DELETE FROM users WHERE id = $1")
                .bind(user_id)
                .execute(&pool)
                .await
                .ok();
        }
    }

    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                candidates_for_trains_id_notifies_a_user_once_per_train \
                -- --ignored --test-threads=1`"]
    async fn candidates_for_trains_id_notifies_a_user_once_per_train() {
        // A pin tracked on its own that resolved to the same train as one
        // of the user's journey legs: two live subscriptions, one push, on
        // the journey leg's subscription.
        let pool = connect().await;
        let service_date: chrono::NaiveDate = "2026-09-06".parse().unwrap();
        let user_id = "TEST-ONCE-PER-TRAIN-USER";
        let trains_id = sqlx::query_scalar::<_, i64>(
            "INSERT INTO trains (train_uid, service_date) VALUES ('TEST-ONCE-PER-TRAIN-UID', $1) \
             RETURNING id",
        )
        .bind(service_date)
        .fetch_one(&pool)
        .await
        .expect("seed trains row");
        sqlx::query("INSERT INTO users (id, name) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING")
            .bind(user_id)
            .bind(user_id)
            .execute(&pool)
            .await
            .expect("seed fixture user");
        let mut subscription_ids = Vec::new();
        for _ in 0..2 {
            let (id,): (i64,) = sqlx::query_as(
                "INSERT INTO train_subscriptions \
                    (user_id, service_date, pin_origin_crs, pin_scheduled_departure, trains_id, resolution_status) \
                 VALUES ($1, $2, 'EUS', $3, $4, 'resolved') RETURNING id",
            )
            .bind(user_id)
            .bind(service_date)
            .bind(service_date.and_hms_opt(19, 15, 0).unwrap().and_utc())
            .bind(trains_id)
            .fetch_one(&pool)
            .await
            .expect("seed a subscription on the shared train");
            subscription_ids.push(id);
        }
        // The NEWER subscription is the journey leg's, so the pick is by
        // the leg, not by age.
        let journey_leg_subscription = subscription_ids[1];
        let (journey_id,): (i64,) =
            sqlx::query_as("INSERT INTO journeys (user_id) VALUES ($1) RETURNING id")
                .bind(user_id)
                .fetch_one(&pool)
                .await
                .expect("seed journey");
        sqlx::query(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, origin_crs, destination_crs, service_date, \
                 train_subscription_id, match_mode) \
             VALUES ($1, 1, 'EUS', 'MAN', $2, $3, 'manual')",
        )
        .bind(journey_id)
        .bind(service_date)
        .bind(journey_leg_subscription)
        .execute(&pool)
        .await
        .expect("seed journey leg");
        sqlx::query(
            "INSERT INTO train_current_state (trains_id, status, delay_minutes) VALUES ($1, 'en_route', 20)",
        )
        .bind(trains_id)
        .execute(&pool)
        .await
        .expect("seed current state showing a real delay");

        let candidates = candidates_for_trains_id(&pool, trains_id, 15)
            .await
            .expect("candidates_for_trains_id");
        let journey_leg_subscription_public_id: String =
            sqlx::query_scalar("SELECT public_id FROM train_subscriptions WHERE id = $1")
                .bind(journey_leg_subscription)
                .fetch_one(&pool)
                .await
                .expect("read train_subscriptions.public_id");

        sqlx::query("DELETE FROM journeys WHERE user_id = $1")
            .bind(user_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM train_current_state WHERE trains_id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM train_subscriptions WHERE trains_id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM trains WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM users WHERE id = $1")
            .bind(user_id)
            .execute(&pool)
            .await
            .ok();

        assert_eq!(candidates.len(), 1, "one push per user per train");
        assert_eq!(candidates[0].tracked_train_id, journey_leg_subscription);
        assert_eq!(
            candidates[0].tracked_train_public_id,
            journey_leg_subscription_public_id
        );
        assert!(
            candidates[0].tracked_train_public_id.starts_with("t_")
                && candidates[0].tracked_train_public_id.len() == 34,
            "the opaque id is t_ and 32 hex digits, got {}",
            candidates[0].tracked_train_public_id
        );
    }

    /// DS-970: the train query reads only columns the notifier's own role is
    /// granted. `train_subscriptions` is column-granted to it (`service_date`
    /// is INSERT-only), and Postgres reports a missing column privilege as
    /// "permission denied for table `train_subscriptions`", which stopped every
    /// train push once the finished-leg check selected `ts.service_date`.
    /// The other DB tests seed and read through one pool (the owner, or an
    /// `--observe`d role with table-wide SELECT), so none could see it: this
    /// seeds as `DATABASE_URL` and reads as `DATABASE_URL_NOTIFIER`, which
    /// the narrowed per-service run (`--narrow notifier`, no `--observe`)
    /// sets to the role holding exactly ds-core's grants. Skipped where
    /// that variable is unset (the superuser and owner passes).
    #[tokio::test]
    #[ignore = "requires a live database; run under ds-core's scripts/test-postgres-roles.py \
                --mode per-service --narrow notifier (DATABASE_URL_NOTIFIER)"]
    async fn the_train_query_runs_as_the_narrowed_notifier_role() {
        let Ok(notifier_url) = std::env::var("DATABASE_URL_NOTIFIER") else {
            eprintln!("DATABASE_URL_NOTIFIER is unset: not a per-service run, skipping");
            return;
        };
        let owner = connect().await;
        let notifier = PgPoolOptions::new()
            .connect(&notifier_url)
            .await
            .expect("connect as the notifier role");
        let service_date: chrono::NaiveDate = "2026-09-06".parse().unwrap();
        // A rerun on a kept database must start clean: clear a previous
        // run's rows (a failed run leaves them), then again at the end.
        clear_narrowed_role_fixture(&owner).await;
        let trains_id = sqlx::query_scalar::<_, i64>(
            "INSERT INTO trains (train_uid, service_date) VALUES ('TEST-NARROW-ROLE-UID', $1) \
             RETURNING id",
        )
        .bind(service_date)
        .fetch_one(&owner)
        .await
        .expect("seed trains row");
        let user_id = "TEST-NARROW-ROLE-USER";
        sqlx::query("INSERT INTO users (id, name) VALUES ($1, $1) ON CONFLICT (id) DO NOTHING")
            .bind(user_id)
            .execute(&owner)
            .await
            .expect("seed fixture user");
        // A pin with no journey leg: the finished-leg check's second branch.
        sqlx::query(
            "INSERT INTO train_subscriptions \
                (user_id, service_date, pin_origin_crs, pin_scheduled_departure, trains_id, \
                 resolution_status) \
             VALUES ($1, $2, 'EUS', $3, $4, 'resolved')",
        )
        .bind(user_id)
        .bind(service_date)
        .bind(service_date.and_hms_opt(19, 15, 0).unwrap().and_utc())
        .bind(trains_id)
        .execute(&owner)
        .await
        .expect("seed the pin subscription");
        sqlx::query(
            "INSERT INTO train_current_state (trains_id, status, delay_minutes) \
             VALUES ($1, 'en_route', 20)",
        )
        .bind(trains_id)
        .execute(&owner)
        .await
        .expect("seed current state showing a real delay");

        let candidates = candidates_for_trains_id(&notifier, trains_id, 15).await;
        clear_narrowed_role_fixture(&owner).await;

        let candidates =
            candidates.expect("the train query must run under the notifier's own grants");
        assert_eq!(candidates.len(), 1, "the pin's rider is still to be told");
        assert_eq!(candidates[0].user_id, user_id);
    }

    /// Deletes what `the_train_query_runs_as_the_narrowed_notifier_role`
    /// seeds, children first, so the test can run again on the same database.
    async fn clear_narrowed_role_fixture(owner: &PgPool) {
        for sql in [
            "DELETE FROM train_current_state WHERE trains_id IN \
                (SELECT id FROM trains WHERE train_uid = 'TEST-NARROW-ROLE-UID')",
            "DELETE FROM train_subscriptions WHERE user_id = 'TEST-NARROW-ROLE-USER'",
            "DELETE FROM trains WHERE train_uid = 'TEST-NARROW-ROLE-UID'",
            "DELETE FROM users WHERE id = 'TEST-NARROW-ROLE-USER'",
        ] {
            sqlx::query(sql)
                .execute(owner)
                .await
                .expect("clear the narrowed-role fixture");
        }
    }

    /// DS-955: the train-level cancellation and delay pushes stop for a
    /// subscriber whose train has already reported at their own stop.
    /// Fixture: a train EUS -> STG with three subscribers: A rides EUS to
    /// MKC, B has the same leg but its outcome is already recorded
    /// (`journey_legs.final_recorded_at`), C rides on to STG.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                candidates_for_trains_id_stops_once_the_train_has_reached_the_leg_destination \
                -- --ignored --test-threads=1`"]
    #[expect(clippy::too_many_lines, reason = "one end-to-end fixture")]
    async fn candidates_for_trains_id_stops_once_the_train_has_reached_the_leg_destination() {
        const USERS: [&str; 3] = [
            "TEST-LEG-DONE-USER-A",
            "TEST-LEG-DONE-USER-B",
            "TEST-LEG-DONE-USER-C",
        ];
        let pool = connect().await;
        let service_date: chrono::NaiveDate = "2026-09-06".parse().unwrap();
        let trains_id = sqlx::query_scalar::<_, i64>(
            "INSERT INTO trains (train_uid, service_date) VALUES ('TEST-LEG-DONE-UID', $1) \
             RETURNING id",
        )
        .bind(service_date)
        .fetch_one(&pool)
        .await
        .expect("seed trains row");

        let mut subscriptions = Vec::new();
        for (user_id, destination) in USERS.iter().zip(["MKC", "MKC", "STG"]) {
            sqlx::query("INSERT INTO users (id, name) VALUES ($1, $1) ON CONFLICT (id) DO NOTHING")
                .bind(user_id)
                .execute(&pool)
                .await
                .expect("seed fixture user");
            let (subscription_id,): (i64,) = sqlx::query_as(
                "INSERT INTO train_subscriptions \
                    (user_id, service_date, pin_origin_crs, pin_scheduled_departure, trains_id, resolution_status) \
                 VALUES ($1, $2, 'EUS', $3, $4, 'resolved') RETURNING id",
            )
            .bind(user_id)
            .bind(service_date)
            .bind(service_date.and_hms_opt(19, 15, 0).unwrap().and_utc())
            .bind(trains_id)
            .fetch_one(&pool)
            .await
            .expect("seed subscription");
            let (journey_id,): (i64,) =
                sqlx::query_as("INSERT INTO journeys (user_id) VALUES ($1) RETURNING id")
                    .bind(user_id)
                    .fetch_one(&pool)
                    .await
                    .expect("seed journey");
            sqlx::query(
                "INSERT INTO journey_legs \
                    (journey_id, leg_order, origin_crs, destination_crs, service_date, \
                     train_subscription_id, match_mode) \
                 VALUES ($1, 1, 'EUS', $2, $3, $4, 'manual')",
            )
            .bind(journey_id)
            .bind(destination)
            .bind(service_date)
            .bind(subscription_id)
            .execute(&pool)
            .await
            .expect("seed journey leg");
            subscriptions.push(subscription_id);
        }
        // B's outcome was recorded by the api's sweep.
        sqlx::query(
            "UPDATE journey_legs SET final_arrival_delay_minutes = 20, \
                    final_train_cancelled = FALSE, final_recorded_at = now() \
             WHERE train_subscription_id = $1",
        )
        .bind(subscriptions[1])
        .execute(&pool)
        .await
        .expect("record B's leg outcome");

        // Control: before the train reaches MKC, a cancellation and a delay
        // both reach A and C. B's leg is recorded, so it is already done.
        set_state(&pool, trains_id, "cancelled", 0).await;
        let before_cancel = candidate_users(&pool, trains_id).await;
        set_state(&pool, trains_id, "en_route", 20).await;
        let before_delay = candidate_users(&pool, trains_id).await;
        // Reporting at another station (Watford) is not arriving at MKC.
        event(&pool, trains_id, "DEPARTURE", "EUS", 60).await;
        event(&pool, trains_id, "ARRIVAL", "WFJ", 40).await;
        let after_other_stop = candidate_users(&pool, trains_id).await;

        // ARRIVAL at MKC: A is home; C still rides.
        event(&pool, trains_id, "ARRIVAL", "MKC", 20).await;
        let after_arrival_delay = candidate_users(&pool, trains_id).await;
        set_state(&pool, trains_id, "cancelled", 0).await;
        let after_arrival_cancel = candidate_users(&pool, trains_id).await;

        sqlx::query("DELETE FROM train_movement_events WHERE trains_id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journeys WHERE user_id = ANY($1)")
            .bind(USERS.as_slice())
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM train_current_state WHERE trains_id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM train_subscriptions WHERE trains_id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM trains WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM users WHERE id = ANY($1)")
            .bind(USERS.as_slice())
            .execute(&pool)
            .await
            .ok();

        let a_and_c = vec![USERS[0].to_string(), USERS[2].to_string()];
        let c_only = vec![USERS[2].to_string()];
        assert_eq!(
            before_cancel, a_and_c,
            "a cancellation before arrival pushes"
        );
        assert_eq!(before_delay, a_and_c, "a delay before arrival pushes");
        assert_eq!(
            after_other_stop, a_and_c,
            "reaching another stop is not arriving"
        );
        assert_eq!(
            after_arrival_delay, c_only,
            "no delay push after A's arrival"
        );
        assert_eq!(
            after_arrival_cancel, c_only,
            "no cancellation push after A's arrival"
        );
    }

    async fn set_state(pool: &PgPool, trains_id: i64, status: &str, delay: i32) {
        sqlx::query("DELETE FROM train_current_state WHERE trains_id = $1")
            .bind(trains_id)
            .execute(pool)
            .await
            .expect("clear state");
        sqlx::query(
            "INSERT INTO train_current_state (trains_id, status, delay_minutes) \
             VALUES ($1, $2, $3)",
        )
        .bind(trains_id)
        .bind(status)
        .bind(delay)
        .execute(pool)
        .await
        .expect("seed state");
    }

    async fn candidate_users(pool: &PgPool, trains_id: i64) -> Vec<String> {
        let mut users: Vec<String> = candidates_for_trains_id(pool, trains_id, 15)
            .await
            .expect("candidates_for_trains_id")
            .into_iter()
            .map(|c| c.user_id)
            .collect();
        users.sort();
        users
    }

    /// A TRUST movement `minutes_ago` whole minutes before this minute began
    /// (so two events of equal `minutes_ago` share a timestamp).
    async fn event(pool: &PgPool, trains_id: i64, kind: &str, crs: &str, minutes_ago: i32) {
        sqlx::query(
            "INSERT INTO train_movement_events \
                (trains_id, dedup_key, msg_type, event_type, loc_crs, actual_timestamp, raw_body) \
             VALUES ($1, $2, '0003', $3, $4, date_trunc('minute', now()) - make_interval(mins => $5), '{}'::jsonb)",
        )
        .bind(trains_id)
        .bind(format!("test-leg-done-{kind}-{crs}-{minutes_ago}"))
        .bind(kind)
        .bind(crs)
        .bind(minutes_ago)
        .execute(pool)
        .await
        .expect("seed movement event");
    }

    /// A train, a user, one subscription and its legs `(origin, destination)`
    /// (no scheduled departure, so only movements finish a leg).
    async fn seed_rider(
        pool: &PgPool,
        uid: &str,
        user_id: &str,
        legs: &[(&str, &str)],
    ) -> (i64, i64) {
        let service_date: chrono::NaiveDate = "2026-09-06".parse().unwrap();
        let trains_id = sqlx::query_scalar::<_, i64>(
            "INSERT INTO trains (train_uid, service_date) VALUES ($1, $2) RETURNING id",
        )
        .bind(uid)
        .bind(service_date)
        .fetch_one(pool)
        .await
        .expect("seed trains row");
        sqlx::query("INSERT INTO users (id, name) VALUES ($1, $1) ON CONFLICT (id) DO NOTHING")
            .bind(user_id)
            .execute(pool)
            .await
            .expect("seed fixture user");
        let (subscription_id,): (i64,) = sqlx::query_as(
            "INSERT INTO train_subscriptions \
                (user_id, service_date, pin_origin_crs, pin_scheduled_departure, trains_id, resolution_status) \
             VALUES ($1, $2, $3, $4, $5, 'resolved') RETURNING id",
        )
        .bind(user_id)
        .bind(service_date)
        .bind(legs[0].0)
        .bind(None::<DateTime<Utc>>)
        .bind(trains_id)
        .fetch_one(pool)
        .await
        .expect("seed subscription");
        let (journey_id,): (i64,) =
            sqlx::query_as("INSERT INTO journeys (user_id) VALUES ($1) RETURNING id")
                .bind(user_id)
                .fetch_one(pool)
                .await
                .expect("seed journey");
        for (order, (origin, destination)) in legs.iter().enumerate() {
            sqlx::query(
                "INSERT INTO journey_legs \
                    (journey_id, leg_order, origin_crs, destination_crs, service_date, \
                     train_subscription_id, match_mode) \
                 VALUES ($1, $2, $3, $4, $5, $6, 'manual')",
            )
            .bind(journey_id)
            .bind(i32::try_from(order).unwrap() + 1)
            .bind(origin)
            .bind(destination)
            .bind(service_date)
            .bind(subscription_id)
            .execute(pool)
            .await
            .expect("seed journey leg");
        }
        (trains_id, subscription_id)
    }

    async fn drop_rider(pool: &PgPool, trains_id: i64, user_id: &str) {
        for sql in [
            "DELETE FROM train_movement_events WHERE trains_id = $1",
            "DELETE FROM train_current_state WHERE trains_id = $1",
            "DELETE FROM train_subscriptions WHERE trains_id = $1",
            "DELETE FROM trains WHERE id = $1",
        ] {
            sqlx::query(sql).bind(trains_id).execute(pool).await.ok();
        }
        for sql in [
            "DELETE FROM journeys WHERE user_id = $1",
            "DELETE FROM users WHERE id = $1",
        ] {
            sqlx::query(sql).bind(user_id).execute(pool).await.ok();
        }
    }

    /// A TRUST movement booked at `planned`, reported a minute ago.
    async fn planned_event(
        pool: &PgPool,
        trains_id: i64,
        kind: &str,
        crs: &str,
        planned: DateTime<Utc>,
    ) {
        sqlx::query(
            "INSERT INTO train_movement_events \
                (trains_id, dedup_key, msg_type, event_type, loc_crs, planned_timestamp, \
                 actual_timestamp, raw_body) \
             VALUES ($1, $2, '0003', $3, $4, $5, now() - interval '1 minute', '{}'::jsonb)",
        )
        .bind(trains_id)
        .bind(format!("test-picked-call-{kind}-{crs}-{planned}"))
        .bind(kind)
        .bind(crs)
        .bind(planned)
        .execute(pool)
        .await
        .expect("seed movement event");
    }

    /// distant-signal#490: a train that calls at the leg's destination twice,
    /// ZNA 09:00, ZNB 09:30 to 10:05, ZNA 10:17, ZNB 10:30 (UK time). Whether
    /// its report at the first ZNB call finishes a ZNA to ZNB leg depends on the
    /// arrival the leg stores as picked; the second always does.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                candidates_for_trains_id_ends_a_leg_at_the_call_picked \
                -- --ignored --test-threads=1`"]
    async fn candidates_for_trains_id_ends_a_leg_at_the_call_picked() {
        const UID: &str = "TPICK1";
        let pool = connect().await;
        let user = "TEST-LEG-PICKED-USER";
        let day: chrono::NaiveDate = "2026-09-06".parse().unwrap();
        // In September UK time is an hour ahead of UTC.
        let at = |hour: u32, minute: u32| day.and_hms_opt(hour - 1, minute, 0).unwrap().and_utc();
        let clear = async || {
            for sql in [
                "DELETE FROM schedule_calling_points_full WHERE uid = 'TPICK1'",
                "DELETE FROM tiploc_crs WHERE tiploc IN ('TPICKA', 'TPICKB')",
            ] {
                sqlx::query(sql).execute(&pool).await.expect("clear");
            }
        };
        clear().await;
        for sql in [
            "INSERT INTO tiploc_crs (tiploc, crs, station_name, stanox, source_sequence) \
             VALUES ('TPICKA', 'ZNA', 'Picked A', '00000', 0), \
                    ('TPICKB', 'ZNB', 'Picked B', '00000', 0)",
            "INSERT INTO schedule_calling_points_full \
                (service_date, uid, seq, tiploc, kind, booked_arrival, booked_departure, day_offset) \
             VALUES ('2026-09-06', 'TPICK1', 0, 'TPICKA', 'origin', NULL, '09:00', 0), \
                    ('2026-09-06', 'TPICK1', 1, 'TPICKB', 'intermediate', '09:30', '10:05', 0), \
                    ('2026-09-06', 'TPICK1', 2, 'TPICKA', 'intermediate', '10:15', '10:17', 0), \
                    ('2026-09-06', 'TPICK1', 3, 'TPICKB', 'terminate', '10:30', NULL, 0)",
        ] {
            sqlx::query(sql)
                .execute(&pool)
                .await
                .expect("seed timetable");
        }

        let mut seen = Vec::new();
        for (case, picked) in [
            ("the second call", Some(at(10, 30))),
            ("the second call, since retimed", Some(at(10, 24))),
            ("the first call", Some(at(9, 30))),
            ("another train's time", Some(at(15, 0))),
            ("nothing stored", None),
        ] {
            let (trains_id, _) = seed_rider(&pool, UID, user, &[("ZNA", "ZNB")]).await;
            sqlx::query(
                "UPDATE journey_legs SET booked_arrival = $2 \
                 WHERE journey_id IN (SELECT id FROM journeys WHERE user_id = $1)",
            )
            .bind(user)
            .bind(picked)
            .execute(&pool)
            .await
            .expect("store the call picked");
            set_state(&pool, trains_id, "cancelled", 0).await;
            planned_event(&pool, trains_id, "DEPARTURE", "ZNA", at(9, 0)).await;
            planned_event(&pool, trains_id, "ARRIVAL", "ZNB", at(9, 30)).await;
            // Past halfway between the two arrivals, but still the first call's.
            planned_event(&pool, trains_id, "DEPARTURE", "ZNB", at(10, 5)).await;
            planned_event(&pool, trains_id, "DEPARTURE", "ZNA", at(10, 17)).await;
            let after_first = !candidate_users(&pool, trains_id).await.is_empty();
            planned_event(&pool, trains_id, "ARRIVAL", "ZNB", at(10, 30)).await;
            let after_second = !candidate_users(&pool, trains_id).await.is_empty();
            drop_rider(&pool, trains_id, user).await;
            seen.push((case, after_first, after_second));
        }
        clear().await;

        assert_eq!(
            seen,
            [
                ("the second call", true, false),
                ("the second call, since retimed", true, false),
                ("the first call", false, false),
                ("another train's time", false, false),
                ("nothing stored", false, false),
            ],
            "(the call stored, still pushed after the first call, and after the second)"
        );
    }

    /// A train that calls at the leg's destination before the rider boards, and
    /// again after: ZQD 10:09, ZQA 10:15, ZQD 10:21 (UK time). The call picked
    /// was the second, at 10:12 before the train was retimed by nine minutes,
    /// so the stored time is now nearer to the first.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                candidates_for_trains_id_never_ends_a_leg_before_boarding \
                -- --ignored --test-threads=1`"]
    async fn candidates_for_trains_id_never_ends_a_leg_before_boarding() {
        let pool = connect().await;
        let user = "TEST-LEG-BEFORE-USER";
        let at = |time: &str| -> DateTime<Utc> {
            format!("2026-09-06T{time}:00+01:00").parse().unwrap()
        };
        let clear = async || {
            for sql in [
                "DELETE FROM schedule_calling_points_full WHERE uid = 'TBEFO1'",
                "DELETE FROM tiploc_crs WHERE tiploc IN ('TBEFOA', 'TBEFOD')",
            ] {
                sqlx::query(sql).execute(&pool).await.expect("clear");
            }
        };
        clear().await;
        for sql in [
            "INSERT INTO tiploc_crs (tiploc, crs, station_name, stanox, source_sequence) \
             VALUES ('TBEFOA', 'ZQA', 'Before A', '00000', 0), \
                    ('TBEFOD', 'ZQD', 'Before D', '00000', 0)",
            "INSERT INTO schedule_calling_points_full \
                (service_date, uid, seq, tiploc, kind, booked_arrival, booked_departure, day_offset) \
             VALUES ('2026-09-06', 'TBEFO1', 0, 'TBEFOD', 'origin', NULL, '10:09', 0), \
                    ('2026-09-06', 'TBEFO1', 1, 'TBEFOA', 'intermediate', '10:14', '10:15', 0), \
                    ('2026-09-06', 'TBEFO1', 2, 'TBEFOD', 'terminate', '10:21', NULL, 0)",
        ] {
            sqlx::query(sql)
                .execute(&pool)
                .await
                .expect("seed timetable");
        }
        let (trains_id, _) = seed_rider(&pool, "TBEFO1", user, &[("ZQA", "ZQD")]).await;
        sqlx::query(
            "UPDATE journey_legs SET booked_arrival = $2 \
             WHERE journey_id IN (SELECT id FROM journeys WHERE user_id = $1)",
        )
        .bind(user)
        .bind(at("10:12"))
        .execute(&pool)
        .await
        .expect("store the call picked");
        set_state(&pool, trains_id, "cancelled", 0).await;
        planned_event(&pool, trains_id, "DEPARTURE", "ZQD", at("10:09")).await;
        let before_boarding = candidate_users(&pool, trains_id).await;
        planned_event(&pool, trains_id, "DEPARTURE", "ZQA", at("10:15")).await;
        let riding = candidate_users(&pool, trains_id).await;
        planned_event(&pool, trains_id, "ARRIVAL", "ZQD", at("10:21")).await;
        let arrived = candidate_users(&pool, trains_id).await;
        drop_rider(&pool, trains_id, user).await;
        clear().await;

        let mine = vec![user.to_string()];
        assert_eq!(before_boarding, mine, "the rider has not boarded yet");
        assert_eq!(riding, mine);
        assert!(arrived.is_empty(), "the second call finishes the leg");
    }

    /// A leg on a train that calls at its destination once ends there however
    /// far the train was retimed since its call was picked.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                candidates_for_trains_id_ends_a_leg_at_the_only_call \
                -- --ignored --test-threads=1`"]
    async fn candidates_for_trains_id_ends_a_leg_at_the_only_call() {
        let pool = connect().await;
        let user = "TEST-LEG-ONLY-USER";
        let picked: DateTime<Utc> = "2026-09-06T08:50:00Z".parse().unwrap();
        let now_booked: DateTime<Utc> = "2026-09-06T08:30:00Z".parse().unwrap();
        for sql in [
            "DELETE FROM schedule_calling_points_full WHERE uid = 'TONLY1'",
            "INSERT INTO tiploc_crs (tiploc, crs, station_name, stanox, source_sequence) \
             VALUES ('TONLYA', 'ZOA', 'Only A', '00000', 0), \
                    ('TONLYB', 'ZOB', 'Only B', '00000', 0) ON CONFLICT (tiploc) DO NOTHING",
            "INSERT INTO schedule_calling_points_full \
                (service_date, uid, seq, tiploc, kind, booked_arrival, booked_departure, day_offset) \
             VALUES ('2026-09-06', 'TONLY1', 0, 'TONLYA', 'origin', NULL, '09:00', 0), \
                    ('2026-09-06', 'TONLY1', 1, 'TONLYB', 'terminate', '09:30', NULL, 0)",
        ] {
            sqlx::query(sql)
                .execute(&pool)
                .await
                .expect("seed timetable");
        }
        let (trains_id, _) = seed_rider(&pool, "TONLY1", user, &[("ZOA", "ZOB")]).await;
        sqlx::query(
            "UPDATE journey_legs SET booked_arrival = $2 \
             WHERE journey_id IN (SELECT id FROM journeys WHERE user_id = $1)",
        )
        .bind(user)
        .bind(picked)
        .execute(&pool)
        .await
        .expect("store the call picked");
        set_state(&pool, trains_id, "cancelled", 0).await;
        event(&pool, trains_id, "DEPARTURE", "ZOA", 40).await;
        let riding = candidate_users(&pool, trains_id).await;
        planned_event(&pool, trains_id, "ARRIVAL", "ZOB", now_booked).await;
        let arrived = candidate_users(&pool, trains_id).await;
        drop_rider(&pool, trains_id, user).await;
        for sql in [
            "DELETE FROM schedule_calling_points_full WHERE uid = 'TONLY1'",
            "DELETE FROM tiploc_crs WHERE tiploc IN ('TONLYA', 'TONLYB')",
        ] {
            sqlx::query(sql).execute(&pool).await.expect("clear");
        }

        assert_eq!(riding, vec![user.to_string()]);
        assert!(arrived.is_empty(), "the arrival finishes the leg");
    }

    /// A loop service (WAT -> KNG -> ... -> WAT, one UID) and a rider
    /// KNG -> WAT: the first WAT departure, before they board, does not
    /// finish the leg, even with the api's same-day recorded outcome; the
    /// final arrival does.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                candidates_for_trains_id_loop_leg_finishes_only_at_the_final_arrival \
                -- --ignored --test-threads=1`"]
    async fn candidates_for_trains_id_loop_leg_finishes_only_at_the_final_arrival() {
        let pool = connect().await;
        let user = "TEST-LEG-LOOP-USER";
        let (trains_id, _) = seed_rider(&pool, "TEST-LEG-LOOP-UID", user, &[("KNG", "WAT")]).await;
        // The api's sweep recorded the leg the same (London) day.
        sqlx::query(
            "UPDATE journey_legs SET final_arrival_delay_minutes = 0, final_train_cancelled = FALSE, \
                    final_recorded_at = now(), \
                    service_date = (now() AT TIME ZONE 'Europe/London')::date \
             WHERE journey_id IN (SELECT id FROM journeys WHERE user_id = $1)",
        )
        .bind(user)
        .execute(&pool)
        .await
        .expect("record the leg today");
        sqlx::query("UPDATE trains SET origin_crs = 'WAT' WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .expect("the loop starts at WAT");
        set_state(&pool, trains_id, "cancelled", 0).await;
        let mine = vec![user.to_string()];

        event(&pool, trains_id, "DEPARTURE", "WAT", 90).await;
        let at_loop_start = candidate_users(&pool, trains_id).await;
        // The train calls at KNG on the way out, then departs with the rider.
        event(&pool, trains_id, "ARRIVAL", "KNG", 70).await;
        event(&pool, trains_id, "DEPARTURE", "KNG", 65).await;
        let on_board = candidate_users(&pool, trains_id).await;
        // The train comes back to WAT: the final arrival.
        event(&pool, trains_id, "ARRIVAL", "WAT", 5).await;
        let arrived = candidate_users(&pool, trains_id).await;
        drop_rider(&pool, trains_id, user).await;

        assert_eq!(
            at_loop_start, mine,
            "the first WAT departure is not the rider's arrival"
        );
        assert_eq!(
            on_board, mine,
            "riding, with a same-day recorded outcome, still pushes"
        );
        assert!(arrived.is_empty(), "the final arrival finishes the leg");
    }

    /// One subscription, two legs (EUS -> MKC then MKC -> STG): the rider
    /// stays live after the MKC arrival, the push copy names the second leg,
    /// and the rider finishes at STG.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                candidates_for_trains_id_keeps_a_multi_leg_rider_until_the_last_leg \
                -- --ignored --test-threads=1`"]
    async fn candidates_for_trains_id_keeps_a_multi_leg_rider_until_the_last_leg() {
        let pool = connect().await;
        let user = "TEST-LEG-MULTI-USER";
        let (trains_id, subscription_id) = seed_rider(
            &pool,
            "TEST-LEG-MULTI-UID",
            user,
            &[("EUS", "MKC"), ("MKC", "STG")],
        )
        .await;
        set_state(&pool, trains_id, "cancelled", 0).await;
        let mine = vec![user.to_string()];

        event(&pool, trains_id, "DEPARTURE", "EUS", 60).await;
        let before_mkc = candidate_users(&pool, trains_id).await;
        let leg_before = context_leg(&pool, subscription_id).await;
        event(&pool, trains_id, "ARRIVAL", "MKC", 30).await;
        let after_mkc = candidate_users(&pool, trains_id).await;
        // Leg 1 is finished: the push copy names leg 2, as the delay is
        // judged at its destination.
        let leg_after = context_leg(&pool, subscription_id).await;
        event(&pool, trains_id, "DEPARTURE", "MKC", 28).await;
        let riding_leg_two = candidate_users(&pool, trains_id).await;
        event(&pool, trains_id, "ARRIVAL", "STG", 5).await;
        set_state(&pool, trains_id, "cancelled", 0).await;
        let after_stg = candidate_users(&pool, trains_id).await;
        drop_rider(&pool, trains_id, user).await;

        assert_eq!(before_mkc, mine);
        assert_eq!(leg_before, (1, Some("EUS".into()), Some("MKC".into())));
        assert_eq!(leg_after, (2, Some("MKC".into()), Some("STG".into())));
        assert_eq!(after_mkc, mine, "leg 2 (MKC -> STG) is still running");
        assert_eq!(riding_leg_two, mine, "riding leg 2");
        assert!(
            after_stg.is_empty(),
            "the STG arrival finishes the last leg"
        );
    }

    /// The leg the push copy describes: `(leg position, origin, destination)`.
    async fn context_leg(
        pool: &PgPool,
        subscription_id: i64,
    ) -> (i64, Option<String>, Option<String>) {
        let leg = journey_leg_for_train_subscription(pool, subscription_id)
            .await
            .expect("journey_leg_for_train_subscription")
            .expect("a leg");
        (leg.leg_position, leg.origin_crs, leg.destination_crs)
    }

    /// A leg that never saw a departure report from its origin finishes on
    /// its scheduled departure as the lower bound; an arrival before that
    /// does not count. A destination that reports only a DEPARTURE finishes
    /// a normal leg; a same-minute hop (departure and arrival in one
    /// minute) finishes too.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                candidates_for_trains_id_finishes_on_scheduled_bound_destination_departure_and_same_minute \
                -- --ignored --test-threads=1`"]
    async fn candidates_for_trains_id_finishes_on_scheduled_bound_destination_departure_and_same_minute()
     {
        let pool = connect().await;
        let user = "TEST-LEG-BOUND-USER";
        let mine = vec![user.to_string()];

        // 1. No origin report, a scheduled departure 30 minutes ago.
        let (trains_id, subscription_id) =
            seed_rider(&pool, "TEST-LEG-BOUND-UID", user, &[("EUS", "MKC")]).await;
        set_state(&pool, trains_id, "cancelled", 0).await;
        sqlx::query(
            "UPDATE train_subscriptions SET pin_scheduled_departure = now() - interval '30 minutes' \
             WHERE id = $1",
        )
        .bind(subscription_id)
        .execute(&pool)
        .await
        .expect("schedule the departure");
        event(&pool, trains_id, "ARRIVAL", "MKC", 60).await; // the train's previous visit
        let before_bound = candidate_users(&pool, trains_id).await;
        event(&pool, trains_id, "ARRIVAL", "MKC", 5).await;
        let after_bound = candidate_users(&pool, trains_id).await;
        drop_rider(&pool, trains_id, user).await;

        // 2. The destination reports only a DEPARTURE.
        let (trains_id, _) = seed_rider(&pool, "TEST-LEG-BOUND-UID", user, &[("EUS", "MKC")]).await;
        set_state(&pool, trains_id, "cancelled", 0).await;
        event(&pool, trains_id, "DEPARTURE", "EUS", 60).await;
        let riding = candidate_users(&pool, trains_id).await;
        event(&pool, trains_id, "DEPARTURE", "MKC", 20).await;
        let after_destination_departure = candidate_users(&pool, trains_id).await;
        drop_rider(&pool, trains_id, user).await;

        // 3. Departure and arrival in the same minute.
        let (trains_id, _) = seed_rider(&pool, "TEST-LEG-BOUND-UID", user, &[("EUS", "MKC")]).await;
        set_state(&pool, trains_id, "cancelled", 0).await;
        event(&pool, trains_id, "DEPARTURE", "EUS", 10).await;
        event(&pool, trains_id, "ARRIVAL", "MKC", 10).await;
        let same_minute = candidate_users(&pool, trains_id).await;
        drop_rider(&pool, trains_id, user).await;

        assert_eq!(
            before_bound, mine,
            "an arrival before the scheduled departure is not this ride"
        );
        assert!(
            after_bound.is_empty(),
            "an arrival after the scheduled departure finishes it"
        );
        assert_eq!(riding, mine);
        assert!(
            after_destination_departure.is_empty(),
            "a DEPARTURE at the destination finishes a normal leg"
        );
        assert!(same_minute.is_empty(), "a same-minute hop finishes");
    }

    /// The two exclusions on a DEPARTURE at the destination: the train's own
    /// origin, and the leg's own origin. Each is guarded alone (the other
    /// does not hold in its case).
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                candidates_for_trains_id_a_departure_does_not_finish_a_train_or_leg_origin \
                -- --ignored --test-threads=1`"]
    async fn candidates_for_trains_id_a_departure_does_not_finish_a_train_or_leg_origin() {
        let pool = connect().await;
        let user = "TEST-LEG-EXCL-USER";
        let mine = vec![user.to_string()];

        // The train's origin: a loop train WAT -> ... -> WAT, a rider
        // KNG -> WAT with a scheduled bound and no report at KNG. The WAT
        // DEPARTURE after the bound is the start of the run, not the
        // rider's arrival; the final ARRIVAL is.
        let (trains_id, subscription_id) =
            seed_rider(&pool, "TEST-LEG-EXCL-UID", user, &[("KNG", "WAT")]).await;
        sqlx::query("UPDATE trains SET origin_crs = 'WAT' WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .expect("origin");
        sqlx::query(
            "UPDATE train_subscriptions SET pin_scheduled_departure = now() - interval '120 minutes' \
             WHERE id = $1",
        )
        .bind(subscription_id)
        .execute(&pool)
        .await
        .expect("schedule");
        set_state(&pool, trains_id, "cancelled", 0).await;
        event(&pool, trains_id, "DEPARTURE", "WAT", 100).await;
        let train_origin_departure = candidate_users(&pool, trains_id).await;
        event(&pool, trains_id, "ARRIVAL", "WAT", 5).await;
        let final_arrival = candidate_users(&pool, trains_id).await;
        drop_rider(&pool, trains_id, user).await;

        // The leg's own origin: a leg KNG -> KNG on a train that starts
        // at WAT. Its departure from KNG is not its arrival at KNG.
        let (trains_id, _) = seed_rider(&pool, "TEST-LEG-EXCL-UID", user, &[("KNG", "KNG")]).await;
        sqlx::query("UPDATE trains SET origin_crs = 'WAT' WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .expect("origin");
        set_state(&pool, trains_id, "cancelled", 0).await;
        event(&pool, trains_id, "DEPARTURE", "KNG", 50).await;
        let leg_origin_departure = candidate_users(&pool, trains_id).await;
        event(&pool, trains_id, "ARRIVAL", "KNG", 5).await;
        let leg_origin_arrival = candidate_users(&pool, trains_id).await;
        drop_rider(&pool, trains_id, user).await;

        assert_eq!(
            train_origin_departure, mine,
            "the train's own origin departure"
        );
        assert!(final_arrival.is_empty(), "the final ARRIVAL finishes");
        assert_eq!(leg_origin_departure, mine, "the leg's own origin departure");
        assert!(leg_origin_arrival.is_empty(), "the ARRIVAL finishes");
    }

    /// `final_recorded_at` is trusted only once the service date is before
    /// London's yesterday: after midnight, a leg of yesterday's service
    /// recorded at its origin departure is still riding.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                candidates_for_trains_id_trusts_a_recorded_leg_only_two_days_on \
                -- --ignored --test-threads=1`"]
    async fn candidates_for_trains_id_trusts_a_recorded_leg_only_two_days_on() {
        let pool = connect().await;
        let user = "TEST-LEG-RECORDED-USER";
        let (trains_id, _) =
            seed_rider(&pool, "TEST-LEG-RECORDED-UID", user, &[("EUS", "MKC")]).await;
        set_state(&pool, trains_id, "cancelled", 0).await;
        let mut seen = Vec::new();
        for days_ago in [0, 1, 2] {
            sqlx::query(
                "UPDATE journey_legs SET final_arrival_delay_minutes = 0, \
                        final_train_cancelled = FALSE, final_recorded_at = now(), \
                        service_date = (now() AT TIME ZONE 'Europe/London')::date - $2::int \
                 WHERE journey_id IN (SELECT id FROM journeys WHERE user_id = $1)",
            )
            .bind(user)
            .bind(days_ago)
            .execute(&pool)
            .await
            .expect("record the leg");
            seen.push(candidate_users(&pool, trains_id).await);
        }
        drop_rider(&pool, trains_id, user).await;

        assert_eq!(
            seen[0],
            vec![user.to_string()],
            "today's service is running"
        );
        assert_eq!(
            seen[1],
            vec![user.to_string()],
            "yesterday's may still run past midnight"
        );
        assert!(
            seen[2].is_empty(),
            "two days on, the recorded outcome is trusted"
        );
    }

    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                poll_forward_queue_returns_distinct_touched_trains_ids -- --ignored --test-threads=1`"]
    async fn poll_forward_queue_returns_distinct_touched_trains_ids() {
        let pool = connect().await;
        let service_date: chrono::NaiveDate = "2026-09-06".parse().unwrap();
        let trains_id = sqlx::query_scalar::<_, i64>(
            "INSERT INTO trains (train_uid, service_date) VALUES ('TEST-FORWARD-QUEUE-UID', $1) RETURNING id",
        )
        .bind(service_date)
        .fetch_one(&pool)
        .await
        .expect("seed trains row");

        let (queue_id,): (i64,) = sqlx::query_as(
            "INSERT INTO notifier_forward_queue (trains_id, event_summary) VALUES ($1, 'en_route at WAT') RETURNING id",
        )
        .bind(trains_id)
        .fetch_one(&pool)
        .await
        .expect("seed a forward-queue row");

        let (
            touched,
            PollWindow {
                observed_max_id: max_id,
                ..
            },
        ) = poll_forward_queue(&pool, queue_id - 1, TEST_POLL_BATCH_ROWS)
            .await
            .expect("poll_forward_queue");
        assert_eq!(touched, vec![trains_id]);
        assert_eq!(max_id, queue_id);

        let (
            touched_again,
            PollWindow {
                observed_max_id: max_id_again,
                ..
            },
        ) = poll_forward_queue(&pool, max_id, TEST_POLL_BATCH_ROWS)
            .await
            .expect("poll_forward_queue again from the new watermark");
        assert_eq!(touched_again, [] as [i64; 0]);
        assert_eq!(max_id_again, max_id);

        sqlx::query("DELETE FROM notifier_forward_queue WHERE id = $1")
            .bind(queue_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM trains WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
    }

    /// DS-425: the gauges count only what the cursor has not passed, and
    /// the prune deletes only consumed rows past the retention window.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                forward_queue_prune -- --ignored --test-threads=1`"]
    async fn forward_queue_prune_deletes_only_old_consumed_rows_and_the_stats_skip_them() {
        let pool = connect().await;
        let trains_id = sqlx::query_scalar::<_, i64>(
            "INSERT INTO trains (train_uid, service_date) VALUES ('TEST-FWDQ-PRUNE-UID', '2026-08-31') RETURNING id",
        )
        .fetch_one(&pool)
        .await
        .expect("seed trains row");
        let now: DateTime<Utc> = "2026-11-10T12:00:00Z".parse().unwrap();
        let mut ids = Vec::new();
        // old+consumed, new+consumed, old+unconsumed.
        for created in [
            "2026-10-10T12:00:00Z",
            "2026-11-10T11:00:00Z",
            "2026-10-11T12:00:00Z",
        ] {
            let id: i64 = sqlx::query_scalar(
                "INSERT INTO notifier_forward_queue (trains_id, event_summary, created_at) \
                 VALUES ($1, 'x', $2) RETURNING id",
            )
            .bind(trains_id)
            .bind(created.parse::<DateTime<Utc>>().unwrap())
            .fetch_one(&pool)
            .await
            .expect("seed a forward-queue row");
            ids.push(id);
        }
        let saved: Option<i64> = sqlx::query_scalar(
            "SELECT last_processed_id FROM notifier_cursor WHERE name = 'notifier_forward_queue'",
        )
        .fetch_optional(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO notifier_cursor (name, last_processed_id) VALUES ('notifier_forward_queue', $1) \
             ON CONFLICT (name) DO UPDATE SET last_processed_id = EXCLUDED.last_processed_id",
        )
        .bind(ids[1])
        .execute(&pool)
        .await
        .unwrap();

        let stats = forward_queue_stats(&pool).await.unwrap();
        let pruned = prune_consumed_forward_queue(&pool, now, FORWARD_QUEUE_CONSUMED_KEEP)
            .await
            .unwrap();
        let left: Vec<i64> = sqlx::query_scalar(
            "SELECT id FROM notifier_forward_queue WHERE trains_id = $1 ORDER BY id",
        )
        .bind(trains_id)
        .fetch_all(&pool)
        .await
        .unwrap();

        match saved {
            Some(id) => {
                sqlx::query("UPDATE notifier_cursor SET last_processed_id = $1 WHERE name = 'notifier_forward_queue'")
                    .bind(id)
                    .execute(&pool)
                    .await
                    .unwrap();
            }
            None => {
                sqlx::query("DELETE FROM notifier_cursor WHERE name = 'notifier_forward_queue'")
                    .execute(&pool)
                    .await
                    .unwrap();
            }
        }
        sqlx::query("DELETE FROM trains WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .unwrap();

        assert!(stats.rows >= 1, "the unconsumed row counts");
        assert_eq!(
            stats
                .oldest_created_at
                .map(|t| t <= "2026-10-11T12:00:00Z".parse::<DateTime<Utc>>().unwrap()),
            Some(true),
            "the oldest unconsumed row, not the consumed one from 2026-10-10"
        );
        assert!(pruned >= 1);
        assert_eq!(left, vec![ids[1], ids[2]], "only the old consumed row went");
    }

    #[test]
    fn forward_queue_oldest_age_is_zero_when_empty_or_in_the_future() {
        let now: DateTime<Utc> = "2026-10-09T12:00:00Z".parse().unwrap();
        let at = |oldest: Option<&str>| ForwardQueueStats {
            rows: 1,
            oldest_created_at: oldest.map(|t| t.parse().unwrap()),
        };
        assert_eq!(at(None).oldest_age_seconds(now), 0);
        assert_eq!(at(Some("2026-10-09T12:00:05Z")).oldest_age_seconds(now), 0);
        assert_eq!(
            at(Some("2026-09-09T11:00:00Z")).oldest_age_seconds(now),
            30 * 86_400 + 3_600
        );
    }

    #[test]
    fn forward_queue_stats_publish_both_gauges() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let now: DateTime<Utc> = "2026-10-09T12:00:00Z".parse().unwrap();
        metrics::with_local_recorder(&recorder, || {
            register_forward_queue_metrics();
            publish_forward_queue_stats(
                &ForwardQueueStats {
                    rows: 315,
                    oldest_created_at: Some("2026-10-09T11:59:00Z".parse().unwrap()),
                },
                now,
            );
        });
        let rendered = handle.render();
        assert!(
            rendered
                .lines()
                .any(|l| l == "distant_signal_notifier_forward_queue_rows 315"),
            "{rendered}"
        );
        assert!(
            rendered
                .lines()
                .any(|l| l == "distant_signal_notifier_forward_queue_oldest_age_seconds 60"),
            "{rendered}"
        );
    }

    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                forward_queue_stats_counts_rows_and_finds_the_oldest -- --ignored --test-threads=1`"]
    async fn forward_queue_stats_counts_rows_and_finds_the_oldest() {
        let pool = connect().await;
        let trains_id = sqlx::query_scalar::<_, i64>(
            "INSERT INTO trains (train_uid, service_date) VALUES ('TEST-FWDQ-STATS-UID', '2026-08-30') RETURNING id",
        )
        .fetch_one(&pool)
        .await
        .expect("seed trains row");
        let before = forward_queue_stats(&pool).await.expect("stats before");
        let oldest: DateTime<Utc> = "2000-01-01T00:00:00Z".parse().unwrap();
        sqlx::query(
            "INSERT INTO notifier_forward_queue (trains_id, event_summary, created_at) \
             VALUES ($1, 'old', $2), ($1, 'new', now())",
        )
        .bind(trains_id)
        .bind(oldest)
        .execute(&pool)
        .await
        .expect("seed two forward-queue rows");

        let after = forward_queue_stats(&pool).await.expect("stats after");
        sqlx::query("DELETE FROM trains WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .expect("delete the train (cascades to its queue rows)");

        assert_eq!(after.rows, before.rows + 2);
        assert_eq!(after.oldest_created_at, Some(oldest));
    }

    /// A `tracing_subscriber::Layer` counting `sqlx`'s own per-query
    /// tracing events (target `"sqlx::query"`, emitted once per executed
    /// statement -- see `sqlx-core`'s `logger.rs`). Used below to prove
    /// `poll_train_candidates` never does a per-train existence check for
    /// trains with zero subscribers -- a plain "are the right candidates
    /// returned" assertion can't distinguish a join-filtered single query
    /// from N wasted round trips that all correctly return nothing.
    struct SqlxQueryCounter(std::sync::Arc<std::sync::atomic::AtomicUsize>);

    impl<S: tracing::Subscriber> tracing_subscriber::layer::Layer<S> for SqlxQueryCounter {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if event.metadata().target() == "sqlx::query" {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
    }

    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                poll_train_candidates_never_queries_trains_without_subscribers \
                -- --ignored --test-threads=1`"]
    async fn poll_train_candidates_never_queries_trains_without_subscribers() {
        use tracing_subscriber::layer::SubscriberExt;

        let pool = connect().await;
        let service_date: chrono::NaiveDate = "2026-09-06".parse().unwrap();
        const UNSUBSCRIBED_COUNT: i64 = 20;

        // Defensive: clear any leftovers from a previously-aborted run.
        sqlx::query("DELETE FROM train_movement_events WHERE dedup_key LIKE 'test-nosub-%'")
            .execute(&pool)
            .await
            .ok();
        sqlx::query(
            "DELETE FROM trains WHERE train_uid LIKE 'TEST-NOSUB-%' OR train_uid = 'TEST-NOSUB-SUBSCRIBED-UID'",
        )
        .execute(&pool)
        .await
        .ok();
        sqlx::query("DELETE FROM users WHERE id = 'TEST-NOSUB-SUBSCRIBER'")
            .execute(&pool)
            .await
            .ok();

        // One train WITH a subscriber -- must still produce a candidate.
        let subscribed_trains_id: i64 = sqlx::query_scalar(
            "INSERT INTO trains (train_uid, service_date) VALUES ('TEST-NOSUB-SUBSCRIBED-UID', $1) \
             RETURNING id",
        )
        .bind(service_date)
        .fetch_one(&pool)
        .await
        .expect("seed subscribed train");

        sqlx::query("INSERT INTO users (id, name) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING")
            .bind("TEST-NOSUB-SUBSCRIBER")
            .bind("TEST-NOSUB-SUBSCRIBER")
            .execute(&pool)
            .await
            .expect("seed fixture user");

        sqlx::query(
            "INSERT INTO train_subscriptions \
                (user_id, service_date, pin_origin_crs, pin_scheduled_departure, trains_id, resolution_status) \
             VALUES ($1, $2, 'EUS', $3, $4, 'resolved')",
        )
        .bind("TEST-NOSUB-SUBSCRIBER")
        .bind(service_date)
        .bind(service_date.and_hms_opt(19, 15, 0).unwrap().and_utc())
        .bind(subscribed_trains_id)
        .execute(&pool)
        .await
        .expect("seed a subscription for the subscribed train");

        sqlx::query(
            "INSERT INTO train_current_state (trains_id, status, delay_minutes) VALUES ($1, 'en_route', 20)",
        )
        .bind(subscribed_trains_id)
        .execute(&pool)
        .await
        .expect("seed current state showing a real delay");

        let (subscribed_event_id,): (i64,) = sqlx::query_as(
            "INSERT INTO train_movement_events (trains_id, dedup_key, msg_type, raw_body) \
             VALUES ($1, 'test-nosub-subscribed', '0003', '{}'::jsonb) RETURNING id",
        )
        .bind(subscribed_trains_id)
        .fetch_one(&pool)
        .await
        .expect("seed a movement event for the subscribed train");

        // Twenty trains with movement events but ZERO subscribers -- these
        // must never be looked up individually.
        let mut unsubscribed_trains_ids = Vec::new();
        for i in 0..UNSUBSCRIBED_COUNT {
            let trains_id: i64 = sqlx::query_scalar(
                "INSERT INTO trains (train_uid, service_date) VALUES ($1, $2) RETURNING id",
            )
            .bind(format!("TEST-NOSUB-UID-{i}"))
            .bind(service_date)
            .fetch_one(&pool)
            .await
            .expect("seed an unsubscribed train");
            unsubscribed_trains_ids.push(trains_id);

            sqlx::query(
                "INSERT INTO train_movement_events (trains_id, dedup_key, msg_type, raw_body) \
                 VALUES ($1, $2, '0003', '{}'::jsonb)",
            )
            .bind(trains_id)
            .bind(format!("test-nosub-{i}"))
            .execute(&pool)
            .await
            .expect("seed a movement event for an unsubscribed train");
        }

        let since_id = subscribed_event_id - 1;

        let query_count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let subscriber = tracing_subscriber::registry().with(SqlxQueryCounter(query_count.clone()));
        let guard = tracing::subscriber::set_default(subscriber);
        let (
            candidates,
            PollWindow {
                observed_max_id: max_id,
                ..
            },
        ) = poll_train_candidates(&pool, since_id, 15, TEST_POLL_BATCH_ROWS)
            .await
            .expect("poll_train_candidates");
        drop(guard);

        assert_eq!(
            candidates.len(),
            1,
            "only the trains_id with a real subscriber must produce a candidate"
        );
        assert_eq!(candidates[0].trains_id, subscribed_trains_id);
        assert!(max_id > since_id);

        let observed = query_count.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            observed < 10,
            "poll_train_candidates must not do a per-train round trip for each of the {UNSUBSCRIBED_COUNT} \
             unsubscribed trains -- observed {observed} sqlx queries for one subscribed train \
             plus {UNSUBSCRIBED_COUNT} unsubscribed ones"
        );

        sqlx::query("DELETE FROM train_movement_events WHERE dedup_key LIKE 'test-nosub-%'")
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM train_subscriptions WHERE trains_id = $1")
            .bind(subscribed_trains_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM train_current_state WHERE trains_id = $1")
            .bind(subscribed_trains_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM trains WHERE id = $1")
            .bind(subscribed_trains_id)
            .execute(&pool)
            .await
            .ok();
        for trains_id in unsubscribed_trains_ids {
            sqlx::query("DELETE FROM trains WHERE id = $1")
                .bind(trains_id)
                .execute(&pool)
                .await
                .ok();
        }
        sqlx::query("DELETE FROM users WHERE id = 'TEST-NOSUB-SUBSCRIBER'")
            .execute(&pool)
            .await
            .ok();
    }
}

/// The two-stage recurrence sweep's DB layer -- mint (stage 1) and
/// commit-check (stage 2). A separate module from `mod tests` above
/// (mirroring `decision.rs`'s own `tests`/`skip_notification_tests`/
/// `sweep_tests` three-way split), not because these tests need different
/// machinery, but to keep this plan's own addition reviewable as one
/// self-contained unit.
#[cfg(test)]
#[expect(
    clippy::too_many_lines,
    reason = "test code: scenario tests read top to bottom"
)]
mod sweep_tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;

    async fn connect() -> PgPool {
        let database_url =
            std::env::var("DATABASE_URL").expect("DATABASE_URL must be set to run this test");
        PgPoolOptions::new()
            .connect(&database_url)
            .await
            .expect("connect to postgres")
    }

    async fn seed_user(pool: &PgPool, user_id: &str) {
        sqlx::query("INSERT INTO users (id, name) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING")
            .bind(user_id)
            .bind(user_id)
            .execute(pool)
            .await
            .expect("seed fixture user");
    }

    async fn cleanup_user(pool: &PgPool, user_id: &str) {
        sqlx::query("DELETE FROM journey_leg_notification_state WHERE user_id = $1")
            .bind(user_id)
            .execute(pool)
            .await
            .ok();
        sqlx::query("DELETE FROM users WHERE id = $1")
            .bind(user_id)
            .execute(pool)
            .await
            .ok();
    }

    /// Finding 3's regression test: once a template's occurrence for a date
    /// has been explicitly discarded by its owner, the sweep must not mint
    /// it again.
    ///
    /// Reproduces the real sequence: the sweep mints today's occurrence, the
    /// user deletes it (which `api::data::journeys::delete_journey` now
    /// records as a `journey_template_skipped_dates` tombstone -- simulated
    /// here by the same INSERT that function performs, since this crate
    /// cannot call it), and the next tick runs. Before this fix the mint
    /// guard was purely "does a journey from this template have a leg on this
    /// date," which the delete had just made false again -- so the occurrence
    /// came straight back, within the hour, along with its auto-commit and
    /// its notifications. Also asserts the tombstone is DATE-scoped: tomorrow
    /// still mints.
    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                a_discarded_occurrence_is_not_reminted_by_the_next_sweep_tick \
                -- --ignored --test-threads=1`"]
    async fn a_discarded_occurrence_is_not_reminted_by_the_next_sweep_tick() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-SKIPDAY-USER";
        seed_user(&pool, user_id).await;
        let today: chrono::NaiveDate = "2026-09-25".parse().unwrap();
        let tomorrow = today.succ_opt().expect("a next day exists");

        let template_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates (user_id, custom_name, station_buffer_minutes, days_of_week) \
             VALUES ($1, 'Test Skip Day Template', 17, 127) RETURNING id",
        )
        .bind(user_id)
        .fetch_one(&pool)
        .await
        .expect("seed journey_templates row");
        sqlx::query(
            "INSERT INTO journey_template_legs \
                (template_id, leg_order, origin_crs, destination_crs, depart_after) \
             VALUES ($1, 1, 'RDG', 'WOK', '09:00:00')",
        )
        .bind(template_id)
        .execute(&pool)
        .await
        .expect("seed journey_template_legs row");

        let journey_id = materialize_due_template_occurrence(&pool, template_id, user_id, today)
            .await
            .expect("first materialize call")
            .expect("the first call must mint a journey");
        // The occurrence keeps its own copy of the station buffer
        // (regular journeys §5.1).
        let buffer: Option<i16> =
            sqlx::query_scalar("SELECT station_buffer_minutes FROM journeys WHERE id = $1")
                .bind(journey_id)
                .fetch_one(&pool)
                .await
                .expect("read the buffer");
        assert_eq!(buffer, Some(17));

        // The user discards today's occurrence. This is exactly what
        // `journeys::delete_journey` does, in one transaction: tombstone the
        // (template, date) pair, then delete the journey.
        sqlx::query(
            "INSERT INTO journey_template_skipped_dates (template_id, service_date) \
             VALUES ($1, $2) ON CONFLICT DO NOTHING",
        )
        .bind(template_id)
        .bind(today)
        .execute(&pool)
        .await
        .expect("record the skip tombstone");
        sqlx::query("DELETE FROM journeys WHERE id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .expect("delete the occurrence");

        let reminted = materialize_due_template_occurrence(&pool, template_id, user_id, today)
            .await
            .expect("the post-delete materialize call must not error");
        assert_eq!(
            reminted, None,
            "a deleted occurrence must stay deleted -- re-minting it is what made the user get \
             pushes again, within the hour, for a journey they had explicitly thrown away"
        );
        let journeys_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM journeys WHERE source_template_id = $1")
                .bind(template_id)
                .fetch_one(&pool)
                .await
                .expect("count journeys");
        assert_eq!(journeys_count, 0, "and no journeys row may exist for it");

        let tomorrows = materialize_due_template_occurrence(&pool, template_id, user_id, tomorrow)
            .await
            .expect("tomorrow's materialize call");
        assert!(
            tomorrows.is_some(),
            "skipping TODAY must not suppress tomorrow's occurrence of the same commute -- the \
             tombstone is scoped to (template_id, service_date)"
        );

        sqlx::query("DELETE FROM journeys WHERE source_template_id = $1")
            .bind(template_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journey_template_skipped_dates WHERE template_id = $1")
            .bind(template_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journey_templates WHERE id = $1")
            .bind(template_id)
            .execute(&pool)
            .await
            .ok(); // cascades journey_template_legs
        cleanup_user(&pool, user_id).await;
    }

    /// Finding 4's regression test: when the leg has already been committed
    /// by someone else, `auto_commit_leg_to_train` must leave NO subscription
    /// behind.
    ///
    /// Reproduces the real race: the user picks a train by hand
    /// (`POST /Journeys/{j}/legs/{l}/train`, which sets `match_mode =
    /// 'manual'`) at the same moment as a sweep tick. Before this fix the
    /// sweep created its subscription FIRST and only then discovered its own
    /// `UPDATE ... AND match_mode = 'unmatched'` had affected zero rows -- so
    /// the subscription stayed, referenced by nothing, and
    /// `candidates_for_trains_id`'s per-subscriber fan-out kept sending that
    /// user delay/cancellation pushes for a train they never chose to track.
    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                a_lost_auto_commit_race_leaves_no_orphaned_subscription \
                -- --ignored --test-threads=1`"]
    async fn a_lost_auto_commit_race_leaves_no_orphaned_subscription() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-ORPHAN-USER";
        seed_user(&pool, user_id).await;
        let service_date: chrono::NaiveDate = "2026-09-25".parse().unwrap();

        let auto_trains_id =
            find_or_create_train(&pool, "TEST-SWEEP-ORPHAN-AUTO-UID", service_date)
                .await
                .expect("the train the sweep would have chosen");
        let manual_trains_id =
            find_or_create_train(&pool, "TEST-SWEEP-ORPHAN-MANUAL-UID", service_date)
                .await
                .expect("the train the user chose by hand");
        let manual_subscription_id =
            create_subscription_for_train(&pool, manual_trains_id, user_id)
                .await
                .expect("the user's own manual subscription");

        let journey_id: i64 = sqlx::query_scalar(
            "INSERT INTO journeys (user_id, custom_name) VALUES ($1, NULL) RETURNING id",
        )
        .bind(user_id)
        .fetch_one(&pool)
        .await
        .expect("seed journeys row");
        // Already 'manual': the user won the race, exactly as
        // `set_leg_train_subscription` would have left it.
        let journey_leg_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, origin_crs, destination_crs, service_date, \
                 train_subscription_id, match_mode) \
             VALUES ($1, 1, 'RDG', 'WOK', $2, $3, 'manual') RETURNING id",
        )
        .bind(journey_id)
        .bind(service_date)
        .bind(manual_subscription_id)
        .fetch_one(&pool)
        .await
        .expect("seed an already-committed journey_legs row");

        let outcome = auto_commit_leg_to_train(&pool, journey_leg_id, auto_trains_id, user_id)
            .await
            .expect("auto_commit_leg_to_train must not error on the no-op path");
        assert_eq!(
            outcome, None,
            "committing an already-committed leg must report the no-op, not a success"
        );

        let orphans: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM train_subscriptions WHERE user_id = $1 AND trains_id = $2",
        )
        .bind(user_id)
        .bind(auto_trains_id)
        .fetch_one(&pool)
        .await
        .expect("count subscriptions for the train the sweep tried to commit");
        assert_eq!(
            orphans, 0,
            "the subscription created inside the rolled-back transaction must be gone -- leaving \
             it behind is what kept pushing notifications for a train the user never chose"
        );

        let (still_manual, still_pointed_at): (String, Option<i64>) = sqlx::query_as(
            "SELECT match_mode, train_subscription_id FROM journey_legs WHERE id = $1",
        )
        .bind(journey_leg_id)
        .fetch_one(&pool)
        .await
        .expect("read the leg back");
        assert_eq!(still_manual, "manual", "the user's own pick must survive");
        assert_eq!(still_pointed_at, Some(manual_subscription_id));

        // And the user's pre-existing subscription for the OTHER train must
        // not have been rolled back either -- the CTE only SELECTs an
        // existing row, so there is nothing of theirs to undo.
        let manual_still_there: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM train_subscriptions WHERE id = $1")
                .bind(manual_subscription_id)
                .fetch_one(&pool)
                .await
                .expect("count the manual subscription");
        assert_eq!(manual_still_there, 1);

        sqlx::query("DELETE FROM journeys WHERE id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM train_subscriptions WHERE user_id = $1")
            .bind(user_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM trains WHERE id IN ($1, $2)")
            .bind(auto_trains_id)
            .bind(manual_trains_id)
            .execute(&pool)
            .await
            .ok();
        cleanup_user(&pool, user_id).await;
    }

    /// Finding 4's other half: when the commit really does happen, the
    /// subscription is committed with it and the leg comes out `'auto'`.
    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                a_won_auto_commit_persists_both_the_subscription_and_the_leg \
                -- --ignored --test-threads=1`"]
    async fn a_won_auto_commit_persists_both_the_subscription_and_the_leg() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-COMMITTX-USER";
        seed_user(&pool, user_id).await;
        let service_date: chrono::NaiveDate = "2026-09-25".parse().unwrap();

        let trains_id = find_or_create_train(&pool, "TEST-SWEEP-COMMITTX-UID", service_date)
            .await
            .expect("find_or_create_train");
        let journey_id: i64 = sqlx::query_scalar(
            "INSERT INTO journeys (user_id, custom_name) VALUES ($1, NULL) RETURNING id",
        )
        .bind(user_id)
        .fetch_one(&pool)
        .await
        .expect("seed journeys row");
        let journey_leg_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, origin_crs, destination_crs, service_date, match_mode) \
             VALUES ($1, 1, 'RDG', 'WOK', $2, 'unmatched') RETURNING id",
        )
        .bind(journey_id)
        .bind(service_date)
        .fetch_one(&pool)
        .await
        .expect("seed an unmatched journey_legs row");

        let tracking_id = auto_commit_leg_to_train(&pool, journey_leg_id, trains_id, user_id)
            .await
            .expect("auto_commit_leg_to_train")
            .expect("an unmatched leg must be committed");

        let (match_mode, train_subscription_id): (String, Option<i64>) = sqlx::query_as(
            "SELECT match_mode, train_subscription_id FROM journey_legs WHERE id = $1",
        )
        .bind(journey_leg_id)
        .fetch_one(&pool)
        .await
        .expect("read the leg back");
        assert_eq!(match_mode, "auto");
        assert_eq!(train_subscription_id, Some(tracking_id));
        let subscriptions: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM train_subscriptions WHERE id = $1")
                .bind(tracking_id)
                .fetch_one(&pool)
                .await
                .expect("count the committed subscription");
        assert_eq!(
            subscriptions, 1,
            "the transaction must have COMMITTED the subscription, not rolled it back"
        );

        sqlx::query("DELETE FROM journeys WHERE id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM train_subscriptions WHERE user_id = $1")
            .bind(user_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM trains WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        cleanup_user(&pool, user_id).await;
    }

    /// DS-144: the CIF enrichment gives a bare `trains` row its route and,
    /// on the same transaction, the NULL codes of the train legs and the
    /// NULL pins saved before it had one, without overwriting a set value.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                find_or_create_train_with_cif_schedule_fills_routeless_legs_and_pins \
                -- --ignored --test-threads=1`"]
    async fn find_or_create_train_with_cif_schedule_fills_routeless_legs_and_pins() {
        let pool = connect().await;
        let train_uid = "TEST-DS144-CIF-UID";
        let service_date: chrono::NaiveDate = "2026-09-25".parse().unwrap();
        let user_id = "TEST-DS144-CIF-USER";
        sqlx::query("DELETE FROM users WHERE id = $1")
            .bind(user_id)
            .execute(&pool)
            .await
            .expect("clear a stale fixture user");
        seed_user(&pool, user_id).await;
        sqlx::query("DELETE FROM schedule_destination_departures WHERE train_uid = $1")
            .bind(train_uid)
            .execute(&pool)
            .await
            .expect("clear stale CIF rows");
        let trains_id = find_or_create_train(&pool, train_uid, service_date)
            .await
            .expect("a bare trains row");
        let subscription_id: i64 = sqlx::query_scalar(
            "INSERT INTO train_subscriptions (user_id, service_date, trains_id) \
             VALUES ($1, $2, $3) RETURNING id",
        )
        .bind(user_id)
        .bind(service_date)
        .bind(trains_id)
        .fetch_one(&pool)
        .await
        .expect("seed a subscription with no pins");
        let journey_id: i64 =
            sqlx::query_scalar("INSERT INTO journeys (user_id) VALUES ($1) RETURNING id")
                .bind(user_id)
                .fetch_one(&pool)
                .await
                .expect("seed journey");
        // The leg boards at WOK (its own choice) and has no destination.
        let leg_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, origin_crs, service_date, train_subscription_id, match_mode) \
             VALUES ($1, 1, 'WOK', $2, $3, 'manual') RETURNING id",
        )
        .bind(journey_id)
        .bind(service_date)
        .bind(subscription_id)
        .fetch_one(&pool)
        .await
        .expect("seed a leg with no destination");
        sqlx::query(
            "INSERT INTO schedule_destination_departures \
                (service_date, destination_crs, scheduled, day_offset, train_uid, origin_crs, \
                 true_origin_crs, destination_arrival, destination_arrival_day_offset) \
             VALUES ($1, 'BSK', '09:05:00', 0, $2, 'RDG', 'RDG', '09:58:00', 0)",
        )
        .bind(service_date)
        .bind(train_uid)
        .execute(&pool)
        .await
        .expect("seed the CIF schedule");

        let enriched = find_or_create_train_with_cif_schedule(&pool, train_uid, service_date)
            .await
            .expect("find_or_create_train_with_cif_schedule");
        assert_eq!(enriched, trains_id);

        let leg: (Option<String>, Option<String>) =
            sqlx::query_as("SELECT origin_crs, destination_crs FROM journey_legs WHERE id = $1")
                .bind(leg_id)
                .fetch_one(&pool)
                .await
                .expect("read the leg back");
        assert_eq!(
            leg,
            (Some("WOK".to_string()), Some("BSK".to_string())),
            "the leg's own boarding point stays; its missing end is the terminus"
        );
        let pins: (Option<String>, Option<String>, Option<DateTime<Utc>>) = sqlx::query_as(
            "SELECT pin_origin_crs, pin_destination_crs, pin_scheduled_departure \
             FROM train_subscriptions WHERE id = $1",
        )
        .bind(subscription_id)
        .fetch_one(&pool)
        .await
        .expect("read the pins back");
        assert_eq!(
            pins,
            (
                Some("RDG".to_string()),
                Some("BSK".to_string()),
                crate::london_to_utc(service_date.and_hms_opt(9, 5, 0).unwrap()),
            )
        );

        sqlx::query("DELETE FROM users WHERE id = $1")
            .bind(user_id)
            .execute(&pool)
            .await
            .expect("cleanup fixture user (cascades the journey and subscription)");
        sqlx::query("DELETE FROM trains WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .expect("cleanup fixture train");
        sqlx::query("DELETE FROM schedule_destination_departures WHERE train_uid = $1")
            .bind(train_uid)
            .execute(&pool)
            .await
            .expect("cleanup CIF rows");
    }

    /// Finding 5's unit-level regression test for the enrichment itself:
    /// `find_or_create_train_with_cif_schedule` must copy CIF's own true
    /// origin, booked departure and TERMINUS onto the shared `trains` row,
    /// and `create_subscription_for_train` must then carry them into the
    /// subscription's `pin_*` columns.
    ///
    /// The terminus assertion is the load-bearing one: the seeded schedule
    /// has the flattened table's ordinary several-rows-per-train shape
    /// (RDG->WOK, RDG->BSK, WOK->BSK), so "the destination of the first row"
    /// would be wrong -- the terminus is the latest resolvable arrival.
    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                find_or_create_train_with_cif_schedule_writes_the_true_origin_and_terminus \
                -- --ignored --test-threads=1`"]
    async fn find_or_create_train_with_cif_schedule_writes_the_true_origin_and_terminus() {
        let pool = connect().await;
        let train_uid = "TEST-CIF-ENRICH-UID";
        let service_date: chrono::NaiveDate = "2026-09-25".parse().unwrap();
        let user_id = "TEST-CIF-ENRICH-USER";
        seed_user(&pool, user_id).await;
        sqlx::query("DELETE FROM schedule_destination_departures WHERE train_uid = $1")
            .bind(train_uid)
            .execute(&pool)
            .await
            .ok();

        sqlx::query(
            "INSERT INTO schedule_destination_departures \
                (service_date, destination_crs, scheduled, day_offset, train_uid, origin_crs, \
                 true_origin_crs, destination_arrival, destination_arrival_day_offset) \
             VALUES ($1, 'WOK', '09:05:00', 0, $2, 'RDG', 'RDG', '09:25:00', 0), \
                    ($1, 'BSK', '09:05:00', 0, $2, 'RDG', 'RDG', '09:58:00', 0), \
                    ($1, 'BSK', '09:26:00', 0, $2, 'WOK', 'RDG', '09:58:00', 0)",
        )
        .bind(service_date)
        .bind(train_uid)
        .execute(&pool)
        .await
        .expect("seed a realistic multi-row CIF shape for one train");

        let trains_id = find_or_create_train_with_cif_schedule(&pool, train_uid, service_date)
            .await
            .expect("find_or_create_train_with_cif_schedule");

        let (origin_crs, destination_crs, scheduled_departure): (
            Option<String>,
            Option<String>,
            Option<DateTime<Utc>>,
        ) = sqlx::query_as(
            "SELECT origin_crs, destination_crs, scheduled_departure FROM trains WHERE id = $1",
        )
        .bind(trains_id)
        .fetch_one(&pool)
        .await
        .expect("read the trains row back");
        assert_eq!(
            origin_crs.as_deref(),
            Some("RDG"),
            "the true origin is the row whose origin_crs IS its true_origin_crs, not the \
             WOK->BSK leg of the same schedule"
        );
        assert_eq!(
            destination_crs.as_deref(),
            Some("BSK"),
            "the terminus is the latest resolvable arrival (09:58 BSK), not the first row's WOK"
        );
        assert_eq!(
            scheduled_departure,
            crate::london_to_utc(service_date.and_hms_opt(9, 5, 0).unwrap()),
            "the booked departure is stored as a real UTC instant"
        );

        let tracking_id = create_subscription_for_train(&pool, trains_id, user_id)
            .await
            .expect("create_subscription_for_train");
        let (pin_origin_crs, pin_destination_crs): (Option<String>, Option<String>) =
            sqlx::query_as(
                "SELECT pin_origin_crs, pin_destination_crs FROM train_subscriptions WHERE id = $1",
            )
            .bind(tracking_id)
            .fetch_one(&pool)
            .await
            .expect("read the subscription back");
        assert_eq!(pin_origin_crs.as_deref(), Some("RDG"));
        assert_eq!(
            pin_destination_crs.as_deref(),
            Some("BSK"),
            "skip_check::leg_is_skipped matches Darwin by this column -- NULL here (the pre-fix \
             behavior of the bare find_or_create_train) means skip detection can never fire"
        );

        sqlx::query("DELETE FROM train_subscriptions WHERE id = $1")
            .bind(tracking_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM trains WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM schedule_destination_departures WHERE train_uid = $1")
            .bind(train_uid)
            .execute(&pool)
            .await
            .ok();
        cleanup_user(&pool, user_id).await;
    }

    /// DB2-9: the CIF enrichment must leave `schedule_matched_at` NULL, or
    /// the api's reconciliation sweep (`WHERE schedule_matched_at IS NULL`)
    /// never gives the row its calling points.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                find_or_create_train_with_cif_schedule_leaves_schedule_matched_at_null \
                -- --ignored --test-threads=1`"]
    async fn find_or_create_train_with_cif_schedule_leaves_schedule_matched_at_null() {
        let pool = connect().await;
        let train_uid = "TEST-CIF-DB29-UID";
        let service_date: chrono::NaiveDate = "2001-09-25".parse().unwrap();
        let cleanup = || async {
            sqlx::query("DELETE FROM trains WHERE train_uid = $1")
                .bind(train_uid)
                .execute(&pool)
                .await
                .ok();
            sqlx::query("DELETE FROM schedule_destination_departures WHERE train_uid = $1")
                .bind(train_uid)
                .execute(&pool)
                .await
                .ok();
        };
        cleanup().await;
        sqlx::query(
            "INSERT INTO schedule_destination_departures \
                (service_date, destination_crs, scheduled, day_offset, train_uid, origin_crs, \
                 true_origin_crs, destination_arrival, destination_arrival_day_offset) \
             VALUES ($1, 'WOK', '09:05:00', 0, $2, 'RDG', 'RDG', '09:25:00', 0)",
        )
        .bind(service_date)
        .bind(train_uid)
        .execute(&pool)
        .await
        .expect("seed CIF");

        let trains_id = find_or_create_train_with_cif_schedule(&pool, train_uid, service_date)
            .await
            .expect("first call creates the row");
        let again = find_or_create_train_with_cif_schedule(&pool, train_uid, service_date)
            .await
            .expect("second call finds it");
        assert_eq!(trains_id, again);

        let (origin_crs, matched_at): (Option<String>, Option<DateTime<Utc>>) =
            sqlx::query_as("SELECT origin_crs, schedule_matched_at FROM trains WHERE id = $1")
                .bind(trains_id)
                .fetch_one(&pool)
                .await
                .expect("read back");
        assert_eq!(origin_crs.as_deref(), Some("RDG"));
        assert_eq!(
            matched_at, None,
            "schedule_matched_at is the api's 'fully matched' marker; the notifier must not set it"
        );
        cleanup().await;
    }

    /// DB2-7 (notifier copy): a repeat call on an already-complete row must
    /// not rewrite it (same `xmin`), while a bare row still gets filled.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                find_or_create_train_with_cif_schedule_does_not_rewrite_a_complete_row \
                -- --ignored --test-threads=1`"]
    async fn find_or_create_train_with_cif_schedule_does_not_rewrite_a_complete_row() {
        let pool = connect().await;
        let train_uid = "TEST-CIF-DB27-UID";
        let service_date: chrono::NaiveDate = "2001-09-26".parse().unwrap();
        let cleanup = || async {
            sqlx::query("DELETE FROM trains WHERE train_uid = $1")
                .bind(train_uid)
                .execute(&pool)
                .await
                .ok();
            sqlx::query("DELETE FROM schedule_destination_departures WHERE train_uid = $1")
                .bind(train_uid)
                .execute(&pool)
                .await
                .ok();
        };
        cleanup().await;
        // A bare row, as the plain find_or_create_train leaves it.
        let bare_id = find_or_create_train(&pool, train_uid, service_date)
            .await
            .expect("bare row");
        sqlx::query(
            "INSERT INTO schedule_destination_departures \
                (service_date, destination_crs, scheduled, day_offset, train_uid, origin_crs, \
                 true_origin_crs, destination_arrival, destination_arrival_day_offset) \
             VALUES ($1, 'WOK', '09:05:00', 0, $2, 'RDG', 'RDG', '09:25:00', 0)",
        )
        .bind(service_date)
        .bind(train_uid)
        .execute(&pool)
        .await
        .expect("seed CIF");

        let xmin = |id: i64| {
            let pool = pool.clone();
            async move {
                sqlx::query_scalar::<_, String>("SELECT xmin::text FROM trains WHERE id = $1")
                    .bind(id)
                    .fetch_one(&pool)
                    .await
                    .expect("xmin")
            }
        };

        let filled_id = find_or_create_train_with_cif_schedule(&pool, train_uid, service_date)
            .await
            .expect("fills the bare row");
        assert_eq!(filled_id, bare_id);
        let (origin_crs, destination_crs): (Option<String>, Option<String>) =
            sqlx::query_as("SELECT origin_crs, destination_crs FROM trains WHERE id = $1")
                .bind(bare_id)
                .fetch_one(&pool)
                .await
                .expect("read back");
        assert_eq!(origin_crs.as_deref(), Some("RDG"));
        assert_eq!(destination_crs.as_deref(), Some("WOK"));

        let before = xmin(bare_id).await;
        let again = find_or_create_train_with_cif_schedule(&pool, train_uid, service_date)
            .await
            .expect("repeat call");
        assert_eq!(again, bare_id);
        assert_eq!(
            xmin(bare_id).await,
            before,
            "a complete row must be returned without being rewritten"
        );
        cleanup().await;
    }

    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                materialize_due_template_occurrence_is_idempotent_on_a_second_call \
                -- --ignored --test-threads=1`"]
    async fn materialize_due_template_occurrence_is_idempotent_on_a_second_call() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-MINT-USER";
        seed_user(&pool, user_id).await;
        let today: chrono::NaiveDate = "2026-09-23".parse().unwrap();

        let template_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates (user_id, custom_name, days_of_week) \
             VALUES ($1, 'Test Mint Template', 127) RETURNING id",
        )
        .bind(user_id)
        .fetch_one(&pool)
        .await
        .expect("seed journey_templates row");

        sqlx::query(
            "INSERT INTO journey_template_legs \
                (template_id, leg_order, origin_crs, destination_crs, depart_after) \
             VALUES ($1, 1, 'RDG', 'WOK', '09:00:00')",
        )
        .bind(template_id)
        .execute(&pool)
        .await
        .expect("seed journey_template_legs row");

        let first = materialize_due_template_occurrence(&pool, template_id, user_id, today)
            .await
            .expect("first materialize call");
        let journey_id = first.expect("the first call must mint a journey");

        let second = materialize_due_template_occurrence(&pool, template_id, user_id, today)
            .await
            .expect("second materialize call");
        assert_eq!(
            second, None,
            "a second call for the same template/day must be an idempotent no-op"
        );

        let journeys_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM journeys WHERE source_template_id = $1")
                .bind(template_id)
                .fetch_one(&pool)
                .await
                .expect("count journeys");
        assert_eq!(
            journeys_count, 1,
            "exactly one journeys row must exist after two calls"
        );

        let legs_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM journey_legs WHERE journey_id = $1")
                .bind(journey_id)
                .fetch_one(&pool)
                .await
                .expect("count journey_legs");
        assert_eq!(
            legs_count, 1,
            "exactly one journey_legs row must exist after two calls"
        );

        sqlx::query("DELETE FROM journey_legs WHERE journey_id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journeys WHERE id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journey_template_legs WHERE template_id = $1")
            .bind(template_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journey_templates WHERE id = $1")
            .bind(template_id)
            .execute(&pool)
            .await
            .ok();
        cleanup_user(&pool, user_id).await;
    }

    /// Regular journeys R3: a weekday with a different time mints that
    /// weekday's variant legs and only those; every other day mints the
    /// template's own legs and none of the variants. A notifier that read
    /// every leg would mint both sets into one journey (the reason this
    /// build ships before any api writes a variant leg). The variant legs
    /// sit after the template's own while ds-core keeps the old
    /// `(template_id, leg_order)` key, and are minted numbered from 1. The
    /// Sundays are the 2026 and 2027 clock changes: the legs keep their
    /// London clock times, and Sunday is ISO weekday 7.
    #[tokio::test]
    #[ignore = "requires a live database with ds-core v0.13.0's migrations; \
                run with `DATABASE_URL=... cargo test -p notifier \
                materialize_picks_the_weekdays_variant_legs -- --ignored --test-threads=1`"]
    async fn materialize_picks_the_weekdays_variant_legs() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-DAY-OVERRIDES-USER";
        seed_user(&pool, user_id).await;
        let template_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates (user_id, custom_name, days_of_week) \
             VALUES ($1, 'Test Day Overrides Template', 127) RETURNING id",
        )
        .bind(user_id)
        .fetch_one(&pool)
        .await
        .expect("seed journey_templates row");
        let t = |s: &str| chrono::NaiveTime::parse_from_str(s, "%H:%M").unwrap();
        // (variant, leg_order, origin, destination, depart_after)
        let legs: [(Option<i16>, i32, &str, &str, &str); 5] = [
            (None, 1, "GLD", "WOK", "08:00"),
            (None, 2, "WOK", "WAT", "08:30"),
            (Some(5), 3, "GLD", "WOK", "07:00"),
            (Some(5), 4, "WOK", "WAT", "07:30"),
            (Some(7), 5, "GLD", "WAT", "10:15"),
        ];
        for (variant, order, origin, destination, depart_after) in legs {
            sqlx::query(
                "INSERT INTO journey_template_legs \
                    (template_id, leg_order, origin_crs, destination_crs, depart_after, variant_weekday) \
                 VALUES ($1, $2, $3, $4, $5, $6)",
            )
            .bind(template_id)
            .bind(order)
            .bind(origin)
            .bind(destination)
            .bind(t(depart_after))
            .bind(variant)
            .execute(&pool)
            .await
            .expect("seed journey_template_legs row");
        }

        let base = vec![(1, "GLD", "WOK", t("08:00")), (2, "WOK", "WAT", t("08:30"))];
        let cases = [
            // A Friday: the Friday legs.
            (
                "2026-11-13",
                vec![(1, "GLD", "WOK", t("07:00")), (2, "WOK", "WAT", t("07:30"))],
            ),
            // A Thursday and a Saturday: the template's own.
            ("2026-11-12", base.clone()),
            ("2026-11-14", base.clone()),
            // The October 2026 and March 2027 clock changes, both Sundays.
            ("2026-10-25", vec![(1, "GLD", "WAT", t("10:15"))]),
            ("2027-03-28", vec![(1, "GLD", "WAT", t("10:15"))]),
            // The Monday after: the template's own again.
            ("2027-03-29", base.clone()),
        ];
        let mut minted = Vec::new();
        for (date, want) in cases {
            let date: chrono::NaiveDate = date.parse().unwrap();
            let journey_id = materialize_due_template_occurrence(&pool, template_id, user_id, date)
                .await
                .expect("materialize call")
                .expect("the call must mint a journey");
            minted.push(journey_id);
            let got: Vec<(i32, String, String, chrono::NaiveTime, chrono::NaiveDate)> =
                sqlx::query_as(
                    "SELECT leg_order, origin_crs, destination_crs, depart_after, service_date \
                     FROM journey_legs WHERE journey_id = $1 ORDER BY leg_order",
                )
                .bind(journey_id)
                .fetch_all(&pool)
                .await
                .expect("read back the minted legs");
            let got: Vec<_> = got
                .iter()
                .map(|(order, origin, destination, depart_after, service_date)| {
                    assert_eq!(*service_date, date);
                    (*order, origin.as_str(), destination.as_str(), *depart_after)
                })
                .collect();
            assert_eq!(got, want, "{date}");
        }

        for journey_id in minted {
            sqlx::query("DELETE FROM journey_legs WHERE journey_id = $1")
                .bind(journey_id)
                .execute(&pool)
                .await
                .ok();
            sqlx::query("DELETE FROM journeys WHERE id = $1")
                .bind(journey_id)
                .execute(&pool)
                .await
                .ok();
        }
        sqlx::query("DELETE FROM journey_templates WHERE id = $1")
            .bind(template_id)
            .execute(&pool)
            .await
            .ok(); // cascades journey_template_legs
        cleanup_user(&pool, user_id).await;
    }

    /// M4 regression (2026-09 security/bug review, Repeater Signal): this
    /// INSERT used to omit `window_searched` entirely, silently defaulting
    /// to the schema's own `FALSE`
    /// (`20260925090000_journey_legs_window_searched.sql`), while
    /// `api::data::journey_templates::materialize_template`'s equivalent
    /// INSERT (the non-sweep "Run now" path for the exact same template
    /// shape) always wrote `TRUE`. A sweep-minted leg is exactly the same
    /// "always a search, never a direct pin/known-train pick" case that
    /// function's own `TRUE` is for -- so every template-sweep-minted leg
    /// had `JourneyLegCard.tsx`'s `hasWindow`/"Change train" gate
    /// permanently hidden, matched or not, with no way for the user to
    /// ever see it.
    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                materialize_due_template_occurrence_writes_window_searched_true \
                -- --ignored --test-threads=1`"]
    async fn materialize_due_template_occurrence_writes_window_searched_true() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-WINDOWSEARCHED-USER";
        seed_user(&pool, user_id).await;
        let today: chrono::NaiveDate = "2026-09-23".parse().unwrap();

        let template_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates (user_id, custom_name, days_of_week) \
             VALUES ($1, 'Test Window Searched Template', 127) RETURNING id",
        )
        .bind(user_id)
        .fetch_one(&pool)
        .await
        .expect("seed journey_templates row");

        // Every window bound left unset -- a deliberate "any train, any
        // time" search, the exact case whose "still a search" semantics
        // this finding is about (mirrors
        // `materialize_template_with_no_window_bounds_produces_a_fully_open_leg`'s
        // own regression test in `api::data::journey_templates`).
        sqlx::query(
            "INSERT INTO journey_template_legs (template_id, leg_order, origin_crs, destination_crs) \
             VALUES ($1, 1, 'RDG', 'WOK')",
        )
        .bind(template_id)
        .execute(&pool)
        .await
        .expect("seed journey_template_legs row");

        let journey_id = materialize_due_template_occurrence(&pool, template_id, user_id, today)
            .await
            .expect("materialize call")
            .expect("the call must mint a journey");

        let window_searched: bool =
            sqlx::query_scalar("SELECT window_searched FROM journey_legs WHERE journey_id = $1")
                .bind(journey_id)
                .fetch_one(&pool)
                .await
                .expect("read back the minted leg's window_searched");
        assert!(
            window_searched,
            "a sweep-minted leg must have window_searched = TRUE, matching api::materialize_template's \
             own INSERT, so \"Change train\" survives -- even though every window bound was left \
             unset here"
        );

        sqlx::query("DELETE FROM journey_legs WHERE journey_id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journeys WHERE id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journey_template_legs WHERE template_id = $1")
            .bind(template_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journey_templates WHERE id = $1")
            .bind(template_id)
            .execute(&pool)
            .await
            .ok();
        cleanup_user(&pool, user_id).await;
    }

    /// M12 regression (Repeater Signal, 2026-09-26), notifier half: the
    /// sweep's mint must read the template's name and legs under the
    /// template row lock, inside its own transaction. A concurrent edit
    /// (here: rename + replace legs, uncommitted and holding the row lock)
    /// must either be fully visible or fully invisible to the minted
    /// journey. Before the fix the legs were read against the pool before
    /// the transaction existed and the INSERT never waited on the row lock,
    /// so this minted the OLD leg immediately; a paused template was also
    /// still minted.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                materialize_due_template_occurrence_reads_the_template_under_its_row_lock \
                -- --ignored --test-threads=1`"]
    async fn materialize_due_template_occurrence_reads_the_template_under_its_row_lock() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-M12-LOCK-USER";
        seed_user(&pool, user_id).await;
        let today: chrono::NaiveDate = "2026-09-23".parse().unwrap();

        let template_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates (user_id, custom_name, days_of_week) \
             VALUES ($1, 'Old Name', 127) RETURNING id",
        )
        .bind(user_id)
        .fetch_one(&pool)
        .await
        .expect("seed journey_templates row");
        sqlx::query(
            "INSERT INTO journey_template_legs (template_id, leg_order, origin_crs, destination_crs) \
             VALUES ($1, 1, 'RDG', 'WOK')",
        )
        .bind(template_id)
        .execute(&pool)
        .await
        .expect("seed journey_template_legs row");

        // A paused template is not minted, even though the caller (the
        // sweep) listed it as due before it was paused.
        sqlx::query("UPDATE journey_templates SET active = FALSE WHERE id = $1")
            .bind(template_id)
            .execute(&pool)
            .await
            .expect("pause template");
        let paused = materialize_due_template_occurrence(&pool, template_id, user_id, today)
            .await
            .expect("materialize a paused template");
        assert_eq!(paused, None, "a paused template must not be minted");
        sqlx::query("UPDATE journey_templates SET active = TRUE WHERE id = $1")
            .bind(template_id)
            .execute(&pool)
            .await
            .expect("resume template");

        // A concurrent replace_template-shaped edit holding the row lock.
        let mut editor = pool.begin().await.expect("begin editor tx");
        sqlx::query("UPDATE journey_templates SET custom_name = 'New Name' WHERE id = $1")
            .bind(template_id)
            .execute(&mut *editor)
            .await
            .expect("rename under lock");
        sqlx::query("DELETE FROM journey_template_legs WHERE template_id = $1")
            .bind(template_id)
            .execute(&mut *editor)
            .await
            .expect("delete old legs");
        sqlx::query(
            "INSERT INTO journey_template_legs (template_id, leg_order, origin_crs, destination_crs) \
             VALUES ($1, 1, 'RDG', 'PAD')",
        )
        .bind(template_id)
        .execute(&mut *editor)
        .await
        .expect("insert new leg");

        let mint_pool = pool.clone();
        let mint = tokio::spawn(async move {
            materialize_due_template_occurrence(&mint_pool, template_id, user_id, today).await
        });
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert!(
            !mint.is_finished(),
            "the mint must wait for the template row lock instead of reading around it"
        );
        editor.commit().await.expect("commit editor tx");

        let journey_id = mint
            .await
            .expect("join mint task")
            .expect("mint")
            .expect("the mint must produce a journey");
        let name: Option<String> =
            sqlx::query_scalar("SELECT custom_name FROM journeys WHERE id = $1")
                .bind(journey_id)
                .fetch_one(&pool)
                .await
                .expect("read minted name");
        let destinations: Vec<Option<String>> = sqlx::query_scalar(
            "SELECT destination_crs FROM journey_legs WHERE journey_id = $1 ORDER BY leg_order",
        )
        .bind(journey_id)
        .fetch_all(&pool)
        .await
        .expect("read minted legs");
        assert_eq!(name.as_deref(), Some("New Name"));
        assert_eq!(destinations, vec![Some("PAD".to_string())]);

        sqlx::query("DELETE FROM journey_legs WHERE journey_id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journeys WHERE id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journey_template_legs WHERE template_id = $1")
            .bind(template_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journey_templates WHERE id = $1")
            .bind(template_id)
            .execute(&pool)
            .await
            .ok();
        cleanup_user(&pool, user_id).await;
    }

    /// A template of `user_id`'s that runs every day, with one leg.
    async fn seed_daily_template(pool: &PgPool, user_id: &str) -> i64 {
        let template_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates (user_id, days_of_week) VALUES ($1, 127) RETURNING id",
        )
        .bind(user_id)
        .fetch_one(pool)
        .await
        .expect("seed journey_templates row");
        sqlx::query(
            "INSERT INTO journey_template_legs (template_id, leg_order, origin_crs, destination_crs) \
             VALUES ($1, 1, 'RDG', 'WOK')",
        )
        .bind(template_id)
        .execute(pool)
        .await
        .expect("seed journey_template_legs row");
        template_id
    }

    async fn journeys_of(pool: &PgPool, user_id: &str) -> Vec<i64> {
        sqlx::query_scalar("SELECT id FROM journeys WHERE user_id = $1 ORDER BY id")
            .bind(user_id)
            .fetch_all(pool)
            .await
            .expect("read journeys")
    }

    /// DS-1213: a mint that meets an account deletion gives way to it, and
    /// mints after all when the deletion is rolled back.
    #[tokio::test]
    #[ignore = "requires a live database: DATABASE_URL"]
    async fn a_mint_gives_way_to_an_account_deletion() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-DELETION-USER";
        let today: chrono::NaiveDate = "2026-09-23".parse().unwrap();
        for deleted in [false, true] {
            cleanup_user(&pool, user_id).await;
            seed_user(&pool, user_id).await;
            let template_id = seed_daily_template(&pool, user_id).await;
            // As the api's `account::delete_account` does, step by step.
            let mut tx = pool.begin().await.expect("begin the deletion");
            sqlx::query("SELECT id FROM users WHERE id = $1 FOR UPDATE")
                .bind(user_id)
                .execute(&mut *tx)
                .await
                .expect("lock the user");
            let (minted, ()) = tokio::join!(
                materialize_due_template_occurrence(&pool, template_id, user_id, today),
                async {
                    crate::drain_support::wait_for_lock_waiters(&pool, 1).await;
                    if deleted {
                        sqlx::query("DELETE FROM users WHERE id = $1")
                            .bind(user_id)
                            .execute(&mut *tx)
                            .await
                            .expect("the deletion is not the one to give way");
                        tx.commit().await.expect("commit the deletion");
                    } else {
                        // Past the first attempt's wait.
                        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                        tx.rollback().await.expect("roll the deletion back");
                    }
                }
            );
            let minted = minted.expect("not an error");
            let expected: Vec<i64> = minted.into_iter().collect();
            assert_eq!(minted.is_none(), deleted);
            assert_eq!(journeys_of(&pool, user_id).await, expected);
        }
    }

    /// Two notifiers and the api's "Run now" at the same moment: whoever is
    /// first makes the day's occurrence, and no mint makes another.
    #[tokio::test]
    #[ignore = "requires a live database: DATABASE_URL"]
    async fn two_mints_and_a_run_now_at_once_make_one_occurrence() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-AT-ONCE-USER";
        let today: chrono::NaiveDate = "2026-09-23".parse().unwrap();
        for run_now in [false, true] {
            cleanup_user(&pool, user_id).await;
            seed_user(&pool, user_id).await;
            let template_id = seed_daily_template(&pool, user_id).await;
            // As the api's `materialize_template` does, step by step.
            let mut tx = pool.begin().await.expect("begin Run now");
            sqlx::query("SELECT id FROM journey_templates WHERE id = $1 FOR UPDATE")
                .bind(template_id)
                .execute(&mut *tx)
                .await
                .expect("lock the template");
            let mint = || materialize_due_template_occurrence(&pool, template_id, user_id, today);
            let (one, two, ()) = tokio::join!(mint(), mint(), async {
                crate::drain_support::wait_for_lock_waiters(&pool, 2).await;
                // The wait for the template has no limit.
                tokio::time::sleep(std::time::Duration::from_millis(700)).await;
                if run_now {
                    sqlx::query(
                        "WITH j AS (INSERT INTO journeys (user_id, source_template_id) \
                                    VALUES ($1, $2) RETURNING id) \
                         INSERT INTO journey_legs (journey_id, leg_order, service_date, match_mode) \
                         SELECT id, 1, $3, 'unmatched' FROM j",
                    )
                    .bind(user_id)
                    .bind(template_id)
                    .bind(today)
                    .execute(&mut *tx)
                    .await
                    .expect("make the occurrence");
                }
                tx.commit().await.expect("commit Run now");
            });
            let minted: Vec<i64> = [one, two]
                .into_iter()
                .filter_map(|minted| minted.expect("not an error"))
                .collect();
            assert_eq!(minted.len(), usize::from(!run_now));
            assert_eq!(journeys_of(&pool, user_id).await.len(), 1);
        }
        cleanup_user(&pool, user_id).await;
    }

    #[tokio::test]
    #[ignore = "requires a live database with ds-core v0.12.0's migrations; \
                run with `DATABASE_URL=... cargo test -p notifier \
                the_mint_follows_the_recurrence_patterns -- --ignored --test-threads=1`"]
    async fn the_mint_follows_the_recurrence_patterns() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-PATTERN-USER";
        seed_user(&pool, user_id).await;
        // 2026-09-23 is a Wednesday, in the week of Monday 2026-09-21.
        let today: chrono::NaiveDate = "2026-09-23".parse().unwrap();

        let mut ids = Vec::new();
        // (kind, days, interval, anchor, extra date today)
        let cases: [(&str, i16, i16, Option<&str>, bool); 6] = [
            ("weekly", 4, 2, Some("2026-09-21"), false), // this week runs
            ("weekly", 4, 2, Some("2026-09-14"), false), // last week ran: not this one
            ("weekly", 1, 1, None, true),                // Mondays, plus today
            ("dates", 127, 1, None, true),               // only its dates: today
            ("dates", 127, 1, None, false),              // only its dates: not today
            ("cycle", 127, 1, None, true),               // unknown here: never
        ];
        for (kind, days, interval, anchor, extra) in cases {
            let id: i64 = sqlx::query_scalar(
                "INSERT INTO journey_templates \
                    (user_id, custom_name, days_of_week, recurrence_kind, interval_weeks, anchor_week) \
                 VALUES ($1, 'Pattern test', $2, $3, $4, $5::date) RETURNING id",
            )
            .bind(user_id)
            .bind(days)
            .bind(kind)
            .bind(interval)
            .bind(anchor)
            .fetch_one(&pool)
            .await
            .expect("seed template");
            sqlx::query(
                "INSERT INTO journey_template_legs \
                    (template_id, leg_order, origin_crs, destination_crs, depart_after) \
                 VALUES ($1, 1, 'RDG', 'WOK', '09:00:00')",
            )
            .bind(id)
            .execute(&pool)
            .await
            .expect("seed leg");
            if extra {
                sqlx::query(
                    "INSERT INTO journey_template_extra_dates (template_id, service_date) VALUES ($1, $2)",
                )
                .bind(id)
                .bind(today)
                .execute(&pool)
                .await
                .expect("seed extra date");
            }
            ids.push(id);
        }

        let due: Vec<i64> = due_templates_for(&pool, today)
            .await
            .expect("due_templates_for")
            .into_iter()
            .map(|t| t.id)
            .collect();
        let want = [true, false, true, true, false, false];
        for (id, want) in ids.iter().zip(want) {
            assert_eq!(due.contains(id), want, "template {id}");
        }
        // The mint refuses the unknown kind under the lock too.
        let minted = materialize_due_template_occurrence(&pool, ids[5], user_id, today)
            .await
            .expect("materialize");
        assert_eq!(minted, None, "a cycle template must never be minted");
        let minted = materialize_due_template_occurrence(&pool, ids[3], user_id, today)
            .await
            .expect("materialize");
        assert!(minted.is_some(), "a dates template mints on its date");

        for id in ids {
            sqlx::query("DELETE FROM journeys WHERE source_template_id = $1")
                .bind(id)
                .execute(&pool)
                .await
                .ok();
            sqlx::query("DELETE FROM journey_templates WHERE id = $1")
                .bind(id)
                .execute(&pool)
                .await
                .ok();
        }
        cleanup_user(&pool, user_id).await;
    }

    #[tokio::test]
    #[ignore = "requires a live database with ds-core v0.11.0's migrations; \
                run with `DATABASE_URL=... cargo test -p notifier \
                the_mint_skips_a_pause_and_time_away -- --ignored --test-threads=1`"]
    async fn the_mint_skips_a_pause_and_time_away() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-AWAY-USER";
        let other_user = "TEST-SWEEP-AWAY-OTHER";
        seed_user(&pool, user_id).await;
        seed_user(&pool, other_user).await;
        // 2026-09-23 is a Wednesday.
        let today: chrono::NaiveDate = "2026-09-23".parse().unwrap();
        let tomorrow = today.succ_opt().unwrap();

        let mut ids = Vec::new();
        for (owner, paused_until) in [
            (user_id, Some(tomorrow)),
            (user_id, None),
            (other_user, None),
            (other_user, Some(today)),
        ] {
            let id: i64 = sqlx::query_scalar(
                "INSERT INTO journey_templates (user_id, custom_name, days_of_week, paused_until) \
                 VALUES ($1, 'Away test', 127, $2) RETURNING id",
            )
            .bind(owner)
            .bind(paused_until)
            .fetch_one(&pool)
            .await
            .expect("seed template");
            sqlx::query(
                "INSERT INTO journey_template_legs \
                    (template_id, leg_order, origin_crs, destination_crs, depart_after) \
                 VALUES ($1, 1, 'RDG', 'WOK', '09:00:00')",
            )
            .bind(id)
            .execute(&pool)
            .await
            .expect("seed leg");
            ids.push(id);
        }
        // The first user is away today and tomorrow: both their templates.
        sqlx::query(
            "INSERT INTO user_away_periods (user_id, starts_on, ends_on) VALUES ($1, $2, $3)",
        )
        .bind(user_id)
        .bind(today)
        .bind(tomorrow)
        .execute(&pool)
        .await
        .expect("seed time away");

        let due: Vec<i64> = due_templates_for(&pool, today)
            .await
            .expect("due_templates_for")
            .into_iter()
            .map(|t| t.id)
            .collect();
        assert!(!due.contains(&ids[0]), "paused until tomorrow, and away");
        assert!(!due.contains(&ids[1]), "away");
        assert!(
            due.contains(&ids[2]),
            "someone else's time away doesn't apply"
        );
        // paused_until itself runs.
        assert!(due.contains(&ids[3]), "paused until today runs today");
        for id in [ids[0], ids[1]] {
            let minted = materialize_due_template_occurrence(&pool, id, user_id, today)
                .await
                .expect("materialize");
            assert_eq!(minted, None, "template {id} must not mint");
        }
        let minted = materialize_due_template_occurrence(&pool, ids[2], other_user, today)
            .await
            .expect("materialize");
        assert!(minted.is_some());

        for id in ids {
            sqlx::query("DELETE FROM journeys WHERE source_template_id = $1")
                .bind(id)
                .execute(&pool)
                .await
                .ok();
            sqlx::query("DELETE FROM journey_templates WHERE id = $1")
                .bind(id)
                .execute(&pool)
                .await
                .ok();
        }
        for owner in [user_id, other_user] {
            sqlx::query("DELETE FROM user_away_periods WHERE user_id = $1")
                .bind(owner)
                .execute(&pool)
                .await
                .ok();
            cleanup_user(&pool, owner).await;
        }
    }

    #[tokio::test]
    #[ignore = "requires a live database with every migration applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                the_mint_follows_the_shared_recurrence_rule -- --ignored --test-threads=1`"]
    async fn the_mint_follows_the_shared_recurrence_rule() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-RECURRENCE-USER";
        seed_user(&pool, user_id).await;
        // 2026-09-23 is a Wednesday.
        let today: chrono::NaiveDate = "2026-09-23".parse().unwrap();

        let mut ids = Vec::new();
        for name in ["Tombstoned", "WrongDay"] {
            let days: i16 = if name == "WrongDay" { 1 } else { 4 };
            let id: i64 = sqlx::query_scalar(
                "INSERT INTO journey_templates (user_id, custom_name, days_of_week) \
                 VALUES ($1, $2, $3) RETURNING id",
            )
            .bind(user_id)
            .bind(name)
            .bind(days)
            .fetch_one(&pool)
            .await
            .expect("seed template");
            sqlx::query(
                "INSERT INTO journey_template_legs \
                    (template_id, leg_order, origin_crs, destination_crs, depart_after) \
                 VALUES ($1, 1, 'RDG', 'WOK', '09:00:00')",
            )
            .bind(id)
            .execute(&pool)
            .await
            .expect("seed leg");
            ids.push(id);
        }
        let (tombstoned, wrong_day) = (ids[0], ids[1]);
        sqlx::query(
            "INSERT INTO journey_template_skipped_dates (template_id, service_date) VALUES ($1, $2)",
        )
        .bind(tombstoned)
        .bind(today)
        .execute(&pool)
        .await
        .expect("seed tombstone");

        let due: Vec<i64> = due_templates_for(&pool, today)
            .await
            .expect("due_templates_for")
            .into_iter()
            .map(|t| t.id)
            .collect();
        assert!(!due.contains(&tombstoned), "a tombstoned date is not due");
        assert!(!due.contains(&wrong_day));

        // Called directly for a date its rule doesn't include, the mint
        // refuses under the lock.
        for id in [tombstoned, wrong_day] {
            let minted = materialize_due_template_occurrence(&pool, id, user_id, today)
                .await
                .expect("materialize");
            assert_eq!(minted, None, "template {id} must not mint");
        }

        for id in ids {
            sqlx::query("DELETE FROM journey_templates WHERE id = $1")
                .bind(id)
                .execute(&pool)
                .await
                .ok();
        }
        cleanup_user(&pool, user_id).await;
    }

    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                due_templates_for_respects_days_of_week_active_and_date_range \
                -- --ignored --test-threads=1`"]
    async fn due_templates_for_respects_days_of_week_active_and_date_range() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-DUE-USER";
        seed_user(&pool, user_id).await;

        // 2026-09-23 is a Wednesday (weekday_bit = 4); 2026-09-21 is a
        // Monday (weekday_bit = 1) -- same convention decision.rs's own
        // weekday_bit tests use.
        let today: chrono::NaiveDate = "2026-09-23".parse().unwrap();
        let wednesday_bit: i16 = 4;
        let monday_bit: i16 = 1;

        let due_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates (user_id, custom_name, days_of_week, active) \
             VALUES ($1, 'Due', $2, TRUE) RETURNING id",
        )
        .bind(user_id)
        .bind(wednesday_bit)
        .fetch_one(&pool)
        .await
        .expect("seed due template");

        let inactive_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates (user_id, custom_name, days_of_week, active) \
             VALUES ($1, 'Inactive', $2, FALSE) RETURNING id",
        )
        .bind(user_id)
        .bind(wednesday_bit)
        .fetch_one(&pool)
        .await
        .expect("seed inactive template");

        let wrong_day_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates (user_id, custom_name, days_of_week, active) \
             VALUES ($1, 'WrongDay', $2, TRUE) RETURNING id",
        )
        .bind(user_id)
        .bind(monday_bit)
        .fetch_one(&pool)
        .await
        .expect("seed wrong-day template");

        let ended_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates (user_id, custom_name, days_of_week, active, ends_on) \
             VALUES ($1, 'Ended', $2, TRUE, $3) RETURNING id",
        )
        .bind(user_id)
        .bind(wednesday_bit)
        .bind(today.pred_opt().unwrap())
        .fetch_one(&pool)
        .await
        .expect("seed ended template");

        let due = due_templates_for(&pool, today)
            .await
            .expect("due_templates_for");
        let due_ids: Vec<i64> = due.iter().map(|t| t.id).collect();

        assert!(
            due_ids.contains(&due_id),
            "the active/right-weekday/in-range template must be due"
        );
        assert!(
            !due_ids.contains(&inactive_id),
            "an inactive template must not be due"
        );
        assert!(
            !due_ids.contains(&wrong_day_id),
            "a template without today's weekday bit set must not be due"
        );
        assert!(
            !due_ids.contains(&ended_id),
            "a template whose ends_on is before today must not be due"
        );

        for id in [due_id, inactive_id, wrong_day_id, ended_id] {
            sqlx::query("DELETE FROM journey_templates WHERE id = $1")
                .bind(id)
                .execute(&pool)
                .await
                .ok();
        }
        cleanup_user(&pool, user_id).await;
    }

    #[tokio::test]
    #[ignore = "requires a live database (ds-core v0.9.0's bank_holidays); run with \
                `DATABASE_URL=... cargo test -p notifier \
                due_templates_for_skips_the_owners_bank_holidays -- --ignored --test-threads=1`"]
    async fn due_templates_for_skips_the_owners_bank_holidays() {
        let pool = connect().await;
        let england = "TEST-SWEEP-BH-ENGLAND";
        let scotland = "TEST-SWEEP-BH-SCOTLAND";
        // Monday 13 April 2093, Easter Monday: a synthetic year, so no
        // other test's template (dated in 2026) can see these rows.
        let easter_monday: chrono::NaiveDate = "2093-04-13".parse().unwrap();
        let clean = |pool: PgPool| async move {
            sqlx::query("DELETE FROM bank_holidays WHERE holiday_date = '2093-04-13'")
                .execute(&pool)
                .await
                .ok();
            for user in [england, scotland] {
                sqlx::query("DELETE FROM journey_templates WHERE user_id = $1")
                    .bind(user)
                    .execute(&pool)
                    .await
                    .ok();
                cleanup_user(&pool, user).await;
            }
        };
        clean(pool.clone()).await;
        seed_user(&pool, england).await;
        seed_user(&pool, scotland).await;
        sqlx::query("UPDATE users SET bank_holiday_division = 'scotland' WHERE id = $1")
            .bind(scotland)
            .execute(&pool)
            .await
            .expect("set the division");
        let template = |user: &'static str, skip: bool| {
            let pool = pool.clone();
            async move {
                sqlx::query_scalar::<_, i64>(
                    "INSERT INTO journey_templates (user_id, days_of_week, skip_bank_holidays) \
                     VALUES ($1, 31, $2) RETURNING id",
                )
                .bind(user)
                .bind(skip)
                .fetch_one(&pool)
                .await
                .expect("seed template")
            }
        };
        let skips = template(england, true).await;
        let switched_off = template(england, false).await;
        let in_scotland = template(scotland, true).await;
        let due_ids = || {
            let pool = pool.clone();
            async move {
                due_templates_for(&pool, easter_monday)
                    .await
                    .expect("due_templates_for")
                    .into_iter()
                    .map(|t| t.id)
                    .collect::<Vec<i64>>()
            }
        };

        // No holidays known (the sync hasn't run): every one mints.
        let due = due_ids().await;
        assert!(
            [skips, switched_off, in_scotland]
                .iter()
                .all(|id| due.contains(id))
        );

        for division in ["england-and-wales", "northern-ireland"] {
            sqlx::query(
                "INSERT INTO bank_holidays (division, holiday_date, title, fetched_at) \
                 VALUES ($1, $2, 'Easter Monday', now())",
            )
            .bind(division)
            .bind(easter_monday)
            .execute(&pool)
            .await
            .expect("seed holiday");
        }
        let due = due_ids().await;
        assert!(!due.contains(&skips), "England and Wales by default");
        assert!(due.contains(&switched_off), "the switch is off");
        assert!(due.contains(&in_scotland), "not a holiday in Scotland");
        // The next day is no holiday.
        let tuesday = due_templates_for(&pool, easter_monday.succ_opt().unwrap())
            .await
            .expect("due_templates_for");
        assert!(tuesday.iter().any(|t| t.id == skips));

        clean(pool.clone()).await;
    }

    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                unmatched_auto_legs_for_commit_check_excludes_manual_mode_templates \
                -- --ignored --test-threads=1`"]
    async fn unmatched_auto_legs_for_commit_check_excludes_manual_mode_templates() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-COMMIT-CHECK-USER";
        seed_user(&pool, user_id).await;
        let today: chrono::NaiveDate = "2026-09-23".parse().unwrap();

        let auto_template_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates (user_id, custom_name, default_match_mode) \
             VALUES ($1, 'Auto Template', 'auto') RETURNING id",
        )
        .bind(user_id)
        .fetch_one(&pool)
        .await
        .expect("seed auto template");

        let manual_template_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates (user_id, custom_name, default_match_mode) \
             VALUES ($1, 'Manual Template', 'manual') RETURNING id",
        )
        .bind(user_id)
        .fetch_one(&pool)
        .await
        .expect("seed manual template");

        let auto_journey_id: i64 = sqlx::query_scalar(
            "INSERT INTO journeys (user_id, custom_name, source_template_id) \
             VALUES ($1, NULL, $2) RETURNING id",
        )
        .bind(user_id)
        .bind(auto_template_id)
        .fetch_one(&pool)
        .await
        .expect("seed auto journey");

        let manual_journey_id: i64 = sqlx::query_scalar(
            "INSERT INTO journeys (user_id, custom_name, source_template_id) \
             VALUES ($1, NULL, $2) RETURNING id",
        )
        .bind(user_id)
        .bind(manual_template_id)
        .fetch_one(&pool)
        .await
        .expect("seed manual journey");

        let auto_leg_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, origin_crs, destination_crs, service_date, depart_after, match_mode) \
             VALUES ($1, 1, 'RDG', 'WOK', $2, '09:00:00', 'unmatched') RETURNING id",
        )
        .bind(auto_journey_id)
        .bind(today)
        .fetch_one(&pool)
        .await
        .expect("seed auto leg");

        let manual_leg_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, origin_crs, destination_crs, service_date, depart_after, match_mode) \
             VALUES ($1, 1, 'RDG', 'WOK', $2, '09:00:00', 'unmatched') RETURNING id",
        )
        .bind(manual_journey_id)
        .bind(today)
        .fetch_one(&pool)
        .await
        .expect("seed manual leg");

        let legs = unmatched_auto_legs_for_commit_check(&pool, today)
            .await
            .expect("unmatched_auto_legs_for_commit_check");
        let leg_ids: Vec<i64> = legs.iter().map(|l| l.journey_leg_id).collect();
        assert!(
            leg_ids.contains(&auto_leg_id),
            "the auto-template's leg must be a commit-check candidate"
        );
        let auto_leg_public_id: String =
            sqlx::query_scalar("SELECT public_id FROM journey_legs WHERE id = $1")
                .bind(auto_leg_id)
                .fetch_one(&pool)
                .await
                .expect("read journey_legs.public_id");
        let found = legs
            .iter()
            .find(|l| l.journey_leg_id == auto_leg_id)
            .expect("the auto leg");
        assert_eq!(found.journey_leg_public_id, auto_leg_public_id);
        assert!(
            !leg_ids.contains(&manual_leg_id),
            "the manual-template's leg must be excluded"
        );

        sqlx::query("DELETE FROM journey_legs WHERE id IN ($1, $2)")
            .bind(auto_leg_id)
            .bind(manual_leg_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journeys WHERE id IN ($1, $2)")
            .bind(auto_journey_id)
            .bind(manual_journey_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journey_templates WHERE id IN ($1, $2)")
            .bind(auto_template_id)
            .bind(manual_template_id)
            .execute(&pool)
            .await
            .ok();
        cleanup_user(&pool, user_id).await;
    }

    /// Regular journeys R3: on a weekday with a different time, the pick
    /// reminder's "usual train" link follows that day's own usual
    /// itinerary, not the template's (whose usual train is at the other
    /// time). Other days follow the template's.
    #[tokio::test]
    #[ignore = "requires a live database with ds-core v0.15.0's migrations; \
                run with `DATABASE_URL=... cargo test -p notifier \
                the_reminder_reads_a_different_time_days_usual_itinerary -- --ignored --test-threads=1`"]
    async fn the_reminder_reads_a_different_time_days_usual_itinerary() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-DAY-OVERRIDE-REMINDER-USER";
        seed_user(&pool, user_id).await;
        let template_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates \
                (user_id, custom_name, default_match_mode, origin_crs, destination_crs, \
                 target_kind, target_time, usual_itinerary) \
             VALUES ($1, 'Day Override Reminder Template', 'manual', 'GLD', 'WAT', \
                     'depart_after', '08:00', '{}') RETURNING id",
        )
        .bind(user_id)
        .fetch_one(&pool)
        .await
        .expect("seed template");
        // Fridays have their own time and no usual train yet; Saturdays
        // their own time and usual train.
        for (weekday, itinerary) in [(5_i16, None), (6, Some("{}"))] {
            sqlx::query(
                "INSERT INTO journey_template_day_overrides \
                    (template_id, weekday, target_kind, target_time, usual_itinerary) \
                 VALUES ($1, $2, 'depart_after', '07:00', $3::jsonb)",
            )
            .bind(template_id)
            .bind(weekday)
            .bind(itinerary)
            .execute(&pool)
            .await
            .expect("seed day override");
        }
        // Thursday, Friday, Saturday.
        for (date, want) in [
            ("2026-11-12", true),
            ("2026-11-13", false),
            ("2026-11-14", true),
        ] {
            let date: chrono::NaiveDate = date.parse().unwrap();
            let journey_id: i64 = sqlx::query_scalar(
                "INSERT INTO journeys (user_id, source_template_id) VALUES ($1, $2) RETURNING id",
            )
            .bind(user_id)
            .bind(template_id)
            .fetch_one(&pool)
            .await
            .expect("seed journey");
            let leg_id: i64 = sqlx::query_scalar(
                "INSERT INTO journey_legs \
                    (journey_id, leg_order, origin_crs, destination_crs, service_date, match_mode) \
                 VALUES ($1, 1, 'GLD', 'WAT', $2, 'unmatched') RETURNING id",
            )
            .bind(journey_id)
            .bind(date)
            .fetch_one(&pool)
            .await
            .expect("seed leg");
            let legs = unmatched_manual_legs_for_reminder(&pool, date)
                .await
                .expect("unmatched_manual_legs_for_reminder");
            let leg = legs
                .iter()
                .find(|l| l.journey_leg_id == leg_id)
                .expect("the seeded leg is a reminder candidate");
            assert_eq!(leg.has_usual_itinerary, want, "{date}");
        }

        sqlx::query(
            "DELETE FROM journey_legs WHERE journey_id IN \
                (SELECT id FROM journeys WHERE source_template_id = $1)",
        )
        .bind(template_id)
        .execute(&pool)
        .await
        .ok();
        sqlx::query("DELETE FROM journeys WHERE source_template_id = $1")
            .bind(template_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journey_templates WHERE id = $1")
            .bind(template_id)
            .execute(&pool)
            .await
            .ok(); // cascades journey_template_day_overrides
        cleanup_user(&pool, user_id).await;
    }

    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                unmatched_auto_legs_for_commit_check_includes_a_fully_open_window_leg \
                -- --ignored --test-threads=1`"]
    async fn unmatched_auto_legs_for_commit_check_includes_a_fully_open_window_leg() {
        // Regression test: a template leg is allowed to carry NO time
        // window at all -- see `api::data::journey_templates::validate_template_leg`'s
        // own doc comment ("a template leg is never itself 'matched,' so
        // the ambiguity [requiring a window bound] exists to prevent for
        // an ordinary journey leg doesn't apply here"). A materialized leg
        // copies that verbatim, so `depart_after`/`depart_before`/
        // `arrive_after`/`arrive_before` can all genuinely be NULL on a
        // real `journey_legs` row under an `'auto'`-mode template.
        //
        // This query used to additionally require
        // `depart_after IS NOT NULL OR arrive_after IS NOT NULL`, which
        // meant such a leg was NEVER returned here -- and therefore never
        // auto-committed by the sweep at all, silently, forever. That
        // requirement is gone; this test proves a fully-open-window leg is
        // a real commit-check candidate now.
        let pool = connect().await;
        let user_id = "TEST-SWEEP-OPEN-WINDOW-COMMIT-CHECK-USER";
        seed_user(&pool, user_id).await;
        let today: chrono::NaiveDate = "2026-09-23".parse().unwrap();

        let auto_template_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates (user_id, custom_name, default_match_mode) \
             VALUES ($1, 'Open Window Auto Template', 'auto') RETURNING id",
        )
        .bind(user_id)
        .fetch_one(&pool)
        .await
        .expect("seed auto template");

        let auto_journey_id: i64 = sqlx::query_scalar(
            "INSERT INTO journeys (user_id, custom_name, source_template_id) \
             VALUES ($1, NULL, $2) RETURNING id",
        )
        .bind(user_id)
        .bind(auto_template_id)
        .fetch_one(&pool)
        .await
        .expect("seed auto journey");

        // No depart_after/depart_before/arrive_after/arrive_before bound
        // at all -- every one of the four stays NULL by omission.
        let open_leg_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, origin_crs, destination_crs, service_date, match_mode) \
             VALUES ($1, 1, 'RDG', 'WOK', $2, 'unmatched') RETURNING id",
        )
        .bind(auto_journey_id)
        .bind(today)
        .fetch_one(&pool)
        .await
        .expect("seed fully-open-window leg");

        let legs = unmatched_auto_legs_for_commit_check(&pool, today)
            .await
            .expect("unmatched_auto_legs_for_commit_check");
        let leg_ids: Vec<i64> = legs.iter().map(|l| l.journey_leg_id).collect();
        assert!(
            leg_ids.contains(&open_leg_id),
            "a leg with no time window at all must still be a commit-check candidate"
        );
        let open_leg = legs
            .iter()
            .find(|l| l.journey_leg_id == open_leg_id)
            .expect("the fully-open-window leg's own row");
        assert_eq!(open_leg.depart_after, None);
        assert_eq!(open_leg.depart_before, None);
        assert_eq!(open_leg.arrive_after, None);
        assert_eq!(open_leg.arrive_before, None);

        sqlx::query("DELETE FROM journey_legs WHERE id = $1")
            .bind(open_leg_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journeys WHERE id = $1")
            .bind(auto_journey_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journey_templates WHERE id = $1")
            .bind(auto_template_id)
            .execute(&pool)
            .await
            .ok();
        cleanup_user(&pool, user_id).await;
    }

    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                unmatched_auto_legs_for_commit_check_excludes_paused_templates \
                -- --ignored --test-threads=1`"]
    async fn unmatched_auto_legs_for_commit_check_excludes_paused_templates() {
        // Final-review Finding 1: a paused template's ('active = false')
        // already-minted 'unmatched' leg must NOT be a commit-check
        // candidate -- otherwise flipping the Pause toggle after today's
        // occurrence was already stamped is silently ignored by the sweep
        // and the leg gets auto-committed to a real train anyway. The
        // sibling `unmatched_auto_legs_for_commit_check_excludes_manual_mode_templates`
        // test above already covers the `active = true` (default) case
        // returning a row, so this test only adds the negative `active =
        // false` case.
        let pool = connect().await;
        let user_id = "TEST-SWEEP-PAUSED-COMMIT-CHECK-USER";
        seed_user(&pool, user_id).await;
        let today: chrono::NaiveDate = "2026-09-23".parse().unwrap();

        let paused_template_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates (user_id, custom_name, default_match_mode, active) \
             VALUES ($1, 'Paused Auto Template', 'auto', FALSE) RETURNING id",
        )
        .bind(user_id)
        .fetch_one(&pool)
        .await
        .expect("seed paused auto template");

        let paused_journey_id: i64 = sqlx::query_scalar(
            "INSERT INTO journeys (user_id, custom_name, source_template_id) \
             VALUES ($1, NULL, $2) RETURNING id",
        )
        .bind(user_id)
        .bind(paused_template_id)
        .fetch_one(&pool)
        .await
        .expect("seed paused journey");

        let paused_leg_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, origin_crs, destination_crs, service_date, depart_after, match_mode) \
             VALUES ($1, 1, 'RDG', 'WOK', $2, '09:00:00', 'unmatched') RETURNING id",
        )
        .bind(paused_journey_id)
        .bind(today)
        .fetch_one(&pool)
        .await
        .expect("seed paused leg");

        let legs = unmatched_auto_legs_for_commit_check(&pool, today)
            .await
            .expect("unmatched_auto_legs_for_commit_check");
        let leg_ids: Vec<i64> = legs.iter().map(|l| l.journey_leg_id).collect();
        assert!(
            !leg_ids.contains(&paused_leg_id),
            "a paused ('active = false') template's already-minted leg must be excluded \
             from the commit-check, even though it is still 'unmatched' and under an \
             'auto'-mode template"
        );

        sqlx::query("DELETE FROM journey_legs WHERE id = $1")
            .bind(paused_leg_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journeys WHERE id = $1")
            .bind(paused_journey_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journey_templates WHERE id = $1")
            .bind(paused_template_id)
            .execute(&pool)
            .await
            .ok();
        cleanup_user(&pool, user_id).await;
    }

    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                commit_leg_to_train_is_a_no_op_once_already_committed \
                -- --ignored --test-threads=1`"]
    async fn commit_leg_to_train_is_a_no_op_once_already_committed() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-COMMIT-USER";
        seed_user(&pool, user_id).await;
        let today: chrono::NaiveDate = "2026-09-23".parse().unwrap();

        let journey_id: i64 = sqlx::query_scalar(
            "INSERT INTO journeys (user_id, custom_name) VALUES ($1, NULL) RETURNING id",
        )
        .bind(user_id)
        .fetch_one(&pool)
        .await
        .expect("seed journey");

        let journey_leg_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, origin_crs, destination_crs, service_date, match_mode, \
                 booked_departure, booked_arrival) \
             VALUES ($1, 1, 'RDG', 'WOK', $2, 'unmatched', \
                     '2026-09-23T09:00:00Z', '2026-09-23T09:40:00Z') RETURNING id",
        )
        .bind(journey_id)
        .bind(today)
        .fetch_one(&pool)
        .await
        .expect("seed journey leg");

        let sub1_id: i64 = sqlx::query_scalar(
            "INSERT INTO train_subscriptions (user_id, service_date) VALUES ($1, $2) RETURNING id",
        )
        .bind(user_id)
        .bind(today)
        .fetch_one(&pool)
        .await
        .expect("seed first train_subscriptions row");

        let sub2_id: i64 = sqlx::query_scalar(
            "INSERT INTO train_subscriptions (user_id, service_date) VALUES ($1, $2) RETURNING id",
        )
        .bind(user_id)
        .bind(today)
        .fetch_one(&pool)
        .await
        .expect("seed second train_subscriptions row");

        let first_commit = commit_leg_to_train(&pool, journey_leg_id, sub1_id)
            .await
            .expect("first commit");
        assert!(first_commit, "the first commit must succeed");

        let second_commit = commit_leg_to_train(&pool, journey_leg_id, sub2_id)
            .await
            .expect("second commit attempt");
        assert!(
            !second_commit,
            "a second commit attempt on an already-committed leg must be a no-op"
        );

        let (train_subscription_id, match_mode, no_picked_call): (Option<i64>, String, bool) =
            sqlx::query_as(
                "SELECT train_subscription_id, match_mode, \
                        booked_departure IS NULL AND booked_arrival IS NULL \
                 FROM journey_legs WHERE id = $1",
            )
            .bind(journey_leg_id)
            .fetch_one(&pool)
            .await
            .expect("read leg after both commit attempts");
        assert_eq!(
            train_subscription_id,
            Some(sub1_id),
            "the FIRST train_subscription_id must survive a second commit attempt"
        );
        assert_eq!(match_mode, "auto");
        assert!(
            no_picked_call,
            "the times of a call picked on another train must go"
        );

        sqlx::query("DELETE FROM journey_legs WHERE id = $1")
            .bind(journey_leg_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journeys WHERE id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM train_subscriptions WHERE id IN ($1, $2)")
            .bind(sub1_id)
            .bind(sub2_id)
            .execute(&pool)
            .await
            .ok();
        cleanup_user(&pool, user_id).await;
    }

    /// Finding 4 (Low-severity, defense-in-depth): `commit_leg_to_train`
    /// must refuse to link a `train_subscription_id` owned by a DIFFERENT
    /// user than the journey leg's own owner, rather than silently writing
    /// the cross-user link (the latent IDOR this guard closes -- no current
    /// caller can trigger it, since `auto_commit_leg_to_train` always
    /// derives the subscription id from the same `user_id` as the leg, but
    /// nothing in `commit_leg_to_train`'s own signature enforced that).
    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                commit_leg_to_train_refuses_to_link_a_subscription_owned_by_a_different_user \
                -- --ignored --test-threads=1`"]
    async fn commit_leg_to_train_refuses_to_link_a_subscription_owned_by_a_different_user() {
        let pool = connect().await;
        let leg_owner = "TEST-SWEEP-IDOR-LEG-OWNER";
        let other_owner = "TEST-SWEEP-IDOR-OTHER-OWNER";
        seed_user(&pool, leg_owner).await;
        seed_user(&pool, other_owner).await;
        let today: chrono::NaiveDate = "2026-09-23".parse().unwrap();

        let journey_id: i64 = sqlx::query_scalar(
            "INSERT INTO journeys (user_id, custom_name) VALUES ($1, NULL) RETURNING id",
        )
        .bind(leg_owner)
        .fetch_one(&pool)
        .await
        .expect("seed journey");

        let journey_leg_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, origin_crs, destination_crs, service_date, match_mode) \
             VALUES ($1, 1, 'RDG', 'WOK', $2, 'unmatched') RETURNING id",
        )
        .bind(journey_id)
        .bind(today)
        .fetch_one(&pool)
        .await
        .expect("seed journey leg");

        // Owned by a DIFFERENT user than the leg's own journey.
        let other_users_subscription_id: i64 = sqlx::query_scalar(
            "INSERT INTO train_subscriptions (user_id, service_date) VALUES ($1, $2) RETURNING id",
        )
        .bind(other_owner)
        .bind(today)
        .fetch_one(&pool)
        .await
        .expect("seed the other user's train_subscriptions row");

        let result = commit_leg_to_train(&pool, journey_leg_id, other_users_subscription_id).await;
        assert!(
            result.is_err(),
            "linking a subscription owned by a different user must return an error, not a \
             silent no-op or a successful link"
        );

        let (train_subscription_id, match_mode): (Option<i64>, String) = sqlx::query_as(
            "SELECT train_subscription_id, match_mode FROM journey_legs WHERE id = $1",
        )
        .bind(journey_leg_id)
        .fetch_one(&pool)
        .await
        .expect("read leg after the refused commit attempt");
        assert_eq!(
            train_subscription_id, None,
            "the cross-user subscription must never have been written onto the leg"
        );
        assert_eq!(match_mode, "unmatched");

        sqlx::query("DELETE FROM journey_legs WHERE id = $1")
            .bind(journey_leg_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journeys WHERE id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM train_subscriptions WHERE id = $1")
            .bind(other_users_subscription_id)
            .execute(&pool)
            .await
            .ok();
        cleanup_user(&pool, leg_owner).await;
        cleanup_user(&pool, other_owner).await;
    }

    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                unmatched_notification_state_round_trips_without_clobbering_skip_state \
                -- --ignored --test-threads=1`"]
    async fn unmatched_notification_state_round_trips_without_clobbering_skip_state() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-UNMATCHED-STATE-USER";
        seed_user(&pool, user_id).await;
        let today: chrono::NaiveDate = "2026-09-23".parse().unwrap();

        let journey_id: i64 = sqlx::query_scalar(
            "INSERT INTO journeys (user_id, custom_name) VALUES ($1, NULL) RETURNING id",
        )
        .bind(user_id)
        .fetch_one(&pool)
        .await
        .expect("seed journey");

        let journey_leg_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, origin_crs, destination_crs, service_date, match_mode) \
             VALUES ($1, 1, 'RDG', 'WOK', $2, 'unmatched') RETURNING id",
        )
        .bind(journey_id)
        .bind(today)
        .fetch_one(&pool)
        .await
        .expect("seed journey leg");

        let now = Utc::now();
        upsert_skip_notification_state(&pool, user_id, journey_leg_id, true, now)
            .await
            .expect("seed a skip-state row via Phase 3's existing upsert");

        upsert_unmatched_notification_state(&pool, user_id, journey_leg_id, now)
            .await
            .expect("upsert_unmatched_notification_state");

        assert_eq!(
            skip_notification_state(&pool, user_id, journey_leg_id)
                .await
                .expect("read skip state after the unmatched upsert"),
            Some(true),
            "upsert_unmatched_notification_state must not clobber the existing skip-state row"
        );
        assert_eq!(
            unmatched_notification_state(&pool, user_id, journey_leg_id)
                .await
                .expect("read unmatched state"),
            Some(true)
        );

        sqlx::query("DELETE FROM journey_legs WHERE id = $1")
            .bind(journey_leg_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journeys WHERE id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .ok();
        cleanup_user(&pool, user_id).await;
    }
}

/// The "an app was connected" notice's queries (delegated-access spec
/// 2026-10-14 §5.3): which grants are due, and marking one sent. Run as the
/// notifier's own role in the per-service CI step, which proves its column
/// grants on `delegated_grants`.
#[cfg(test)]
mod token_notice_tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;

    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                -- --ignored --test-threads=1`"]
    async fn due_tokens_are_polled_until_marked() {
        let database_url = std::env::var("DATABASE_URL").expect("DATABASE_URL");
        let pool = PgPoolOptions::new()
            .connect(&database_url)
            .await
            .expect("connect");
        let user = "TEST-TOKEN-NOTICE-USER";
        sqlx::query("DELETE FROM users WHERE id = $1")
            .bind(user)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("INSERT INTO users (id, name) VALUES ($1, $1)")
            .bind(user)
            .execute(&pool)
            .await
            .expect("seed user");
        let mut ids = Vec::new();
        for (index, (created_at, revoked)) in [
            ("now()", false),
            ("now()", true),
            ("now() - INTERVAL '2 days'", false),
        ]
        .into_iter()
        .enumerate()
        {
            let id: i64 = sqlx::query_scalar(&format!(
                "INSERT INTO personal_api_tokens \
                     (user_id, name, token_hash, hint, scopes, created_at, expires_at, \
                      revoked_at, revoked_reason) \
                 VALUES ($1, 'Display', sha256(convert_to($1 || $2, 'UTF8')), 'AbC1', \
                         '{{lines:read}}', {created_at}, now() + INTERVAL '30 days', {}, {}) \
                 RETURNING id",
                if revoked { "now()" } else { "NULL" },
                if revoked { "'user'" } else { "NULL" },
            ))
            .bind(user)
            .bind(index.to_string())
            .fetch_one(&pool)
            .await
            .expect("seed token");
            ids.push(id);
        }
        let (fresh, revoked, stale) = (ids[0], ids[1], ids[2]);
        let due = |pool: PgPool| async move {
            poll_new_tokens(&pool, 10_000)
                .await
                .expect("poll")
                .into_iter()
                .filter(|token| token.user_id == user)
                .map(|token| token.id)
                .collect::<Vec<i64>>()
        };
        assert_eq!(
            due(pool.clone()).await,
            vec![stale],
            "the user's oldest first"
        );
        mark_token_notified(&pool, stale, Utc::now())
            .await
            .expect("mark");
        assert_eq!(due(pool.clone()).await, vec![fresh], "then the next one");
        mark_token_notified(&pool, fresh, Utc::now())
            .await
            .expect("mark");
        let after = due(pool.clone()).await;
        assert!(after.is_empty(), "{after:?}");
        assert!(!after.contains(&revoked));
        sqlx::query("DELETE FROM users WHERE id = $1")
            .bind(user)
            .execute(&pool)
            .await
            .ok();
    }
}

#[cfg(test)]
mod grant_notice_tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;

    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                -- --ignored --test-threads=1`"]
    async fn due_grants_are_polled_until_marked() {
        let database_url = std::env::var("DATABASE_URL").expect("DATABASE_URL");
        let pool = PgPoolOptions::new()
            .connect(&database_url)
            .await
            .expect("connect");
        let user = "TEST-GRANT-NOTICE-USER";
        sqlx::query("DELETE FROM users WHERE id = $1")
            .bind(user)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("INSERT INTO users (id, name) VALUES ($1, $1)")
            .bind(user)
            .execute(&pool)
            .await
            .expect("seed user");
        // One grant per client (one active grant per user and client).
        let mut ids = Vec::new();
        for (client, created_at, revoked) in [
            ("notice-fresh", "now()", false),
            ("notice-revoked", "now()", true),
            ("notice-stale", "now() - INTERVAL '2 days'", false),
        ] {
            let id: i64 = sqlx::query_scalar(&format!(
                "INSERT INTO delegated_grants \
                     (user_id, client, client_display_name, scopes, created_at, revoked_at, \
                      revoked_reason) \
                 VALUES ($1, $2, 'Assistant', '{{journeys:read}}', {created_at}, {}, {}) \
                 RETURNING id",
                if revoked { "now()" } else { "NULL" },
                if revoked { "'user'" } else { "NULL" },
            ))
            .bind(user)
            .bind(client)
            .fetch_one(&pool)
            .await
            .expect("seed grant");
            ids.push(id);
        }
        let (fresh, revoked, stale) = (ids[0], ids[1], ids[2]);
        let due = |pool: PgPool| async move {
            poll_new_grants(&pool, 10_000)
                .await
                .expect("poll")
                .into_iter()
                .filter(|grant| grant.user_id == user)
                .map(|grant| grant.id)
                .collect::<Vec<i64>>()
        };
        // No age cutoff, but one notice per user per cycle: the oldest.
        assert_eq!(
            due(pool.clone()).await,
            vec![stale],
            "a two-day-old grant is still due, and only one of the user's grants is"
        );
        mark_grant_notified(&pool, stale, Utc::now())
            .await
            .expect("mark");
        assert_eq!(due(pool.clone()).await, vec![fresh], "then the next one");
        mark_grant_notified(&pool, fresh, Utc::now())
            .await
            .expect("mark");
        // Each grant gets exactly one notice; a revoked grant gets none.
        let after = due(pool.clone()).await;
        assert!(after.is_empty(), "{after:?}");
        assert!(!after.contains(&revoked));
        sqlx::query("DELETE FROM users WHERE id = $1")
            .bind(user)
            .execute(&pool)
            .await
            .ok();
    }
}

/// Pure (no-DB) tests for how a history row's statuses become a rank and a
/// candidate. `worst_rank` once took `.min()` of `severity_rank` (higher is
/// worse), so a line's rank was its MILDEST status: escalations on an
/// already-disrupted line were never pushed, and adding a milder status to
/// one looked like an improvement.
#[cfg(test)]
mod line_rank_tests {
    use super::*;
    use common::Severity::{
        GoodService, Information, MinorDelays, NoReportedDisruption, PartClosure, PlannedClosure,
        SevereDelays,
    };

    const TFL_LINE: &str = "central";
    const TRANSIT_LINE: &str = "test-notifier:blue";

    fn status(severity: common::Severity) -> LineStatus {
        LineStatus {
            severity,
            reason: String::new(),
            validity: common::ValidityPeriod {
                from_date: Utc::now(),
                to_date: None,
                is_now: true,
            },
            disruption: None,
            data_quality: common::DataQuality::default(),
            sample_stats: None,
            sample_availability: common::SampleAvailability::NoCoverage,
            full_coverage_stats: None,
            full_coverage_availability: common::FullCoverageAvailability::NotEnabled,
        }
    }

    fn statuses(severities: &[common::Severity]) -> Vec<LineStatus> {
        severities.iter().copied().map(status).collect()
    }

    fn json(severities: &[common::Severity]) -> serde_json::Value {
        serde_json::to_value(statuses(severities)).expect("serialize fixture statuses")
    }

    /// `(previous_rank, new_rank)` of the candidate a row becomes, or `None`
    /// when it is no transition.
    fn transition(
        line_id: &str,
        previous: &[common::Severity],
        new: &[common::Severity],
    ) -> Option<(u8, u8)> {
        line_candidate_from_row(LineHistoryRow {
            id: 1,
            line_id: line_id.to_owned(),
            statuses: json(new),
            previous_statuses: Some(json(previous)),
            stale: false,
        })
        .map(|c| (c.previous_rank, c.new_rank))
    }

    #[test]
    fn a_mixed_severity_line_ranks_as_its_worst_status() {
        let severe = severity_rank(SevereDelays);
        assert_eq!(worst_rank(&statuses(&[GoodService, SevereDelays])), severe);
        // Order must not matter.
        assert_eq!(worst_rank(&statuses(&[SevereDelays, GoodService])), severe);
        assert_eq!(
            worst_rank(&statuses(&[PartClosure, MinorDelays, Information])),
            severity_rank(MinorDelays)
        );
    }

    #[test]
    fn a_single_status_ranks_as_itself() {
        for severity in [
            GoodService,
            Information,
            PlannedClosure,
            MinorDelays,
            SevereDelays,
        ] {
            assert_eq!(worst_rank(&statuses(&[severity])), severity_rank(severity));
        }
    }

    #[test]
    fn no_statuses_rank_as_good() {
        assert_eq!(worst_rank(&[]), 0);
        assert_eq!(transit_rank(&[]), 0);
        assert_eq!(line_rank(TFL_LINE, &[]), 0);
        assert_eq!(line_rank(TRANSIT_LINE, &[]), 0);
    }

    /// The case `.min()` missed outright: a line already partly closed
    /// gains severe delays elsewhere. Its mildest status never changed, so
    /// no candidate was produced and nobody was told.
    #[test]
    fn an_escalation_alongside_an_unchanged_milder_status_is_a_transition() {
        let planned = severity_rank(PartClosure);
        let severe = severity_rank(SevereDelays);
        assert_eq!(
            transition(TFL_LINE, &[PartClosure], &[PartClosure, SevereDelays]),
            Some((planned, severe))
        );
        assert_eq!(
            transition(TFL_LINE, &[GoodService], &[GoodService, SevereDelays]),
            Some((0, severe))
        );
    }

    /// The reverse: severe delays clearing while a milder status stays is a
    /// real de-escalation the old ranking also never saw.
    #[test]
    fn a_de_escalation_alongside_an_unchanged_milder_status_is_a_transition() {
        assert_eq!(
            transition(TFL_LINE, &[MinorDelays, SevereDelays], &[MinorDelays]),
            Some((severity_rank(SevereDelays), severity_rank(MinorDelays)))
        );
    }

    /// Adding or dropping a milder status beside an unchanged worst one is
    /// no transition. `.min()` read the first as a de-escalation and the
    /// second as an escalation (pushed past the cooldown).
    #[test]
    fn a_milder_status_coming_or_going_beside_the_worst_is_no_transition() {
        assert_eq!(
            transition(TFL_LINE, &[SevereDelays], &[SevereDelays, PlannedClosure]),
            None
        );
        assert_eq!(
            transition(TFL_LINE, &[SevereDelays, PlannedClosure], &[SevereDelays]),
            None
        );
        assert_eq!(
            transition(
                TFL_LINE,
                &[MinorDelays, Information],
                &[Information, MinorDelays, PartClosure]
            ),
            None
        );
    }

    #[test]
    fn single_status_transitions_are_unchanged() {
        assert_eq!(
            transition(TFL_LINE, &[GoodService], &[MinorDelays]),
            Some((0, severity_rank(MinorDelays)))
        );
        assert_eq!(
            transition(TFL_LINE, &[SevereDelays], &[GoodService]),
            Some((severity_rank(SevereDelays), 0))
        );
        assert_eq!(transition(TFL_LINE, &[MinorDelays], &[MinorDelays]), None);
    }

    #[test]
    fn a_row_with_no_previous_row_is_never_a_candidate() {
        let row = LineHistoryRow {
            id: 1,
            line_id: TFL_LINE.to_owned(),
            statuses: json(&[SevereDelays]),
            previous_statuses: None,
            stale: false,
        };
        assert!(line_candidate_from_row(row).is_none());
    }

    /// Transit lines still rank on their headline (the first status) and
    /// never on Information, as `transit_rank` documents.
    #[test]
    fn transit_lines_rank_on_the_headline_without_information() {
        let minor = severity_rank(MinorDelays);
        assert_eq!(
            line_rank(TRANSIT_LINE, &statuses(&[MinorDelays, Information])),
            minor
        );
        assert_eq!(
            line_rank(
                TRANSIT_LINE,
                &statuses(&[NoReportedDisruption, Information])
            ),
            0
        );
        assert_eq!(line_rank(TRANSIT_LINE, &statuses(&[Information])), 0);
        assert_eq!(
            transition(
                TRANSIT_LINE,
                &[NoReportedDisruption],
                &[NoReportedDisruption, Information]
            ),
            None
        );
        assert_eq!(
            transition(TRANSIT_LINE, &[MinorDelays], &[NoReportedDisruption]),
            Some((minor, 0))
        );
    }

    fn candidate(id: i64, line_id: &str, previous_rank: u8, new_rank: u8) -> LineCandidate {
        LineCandidate {
            id,
            line_id: line_id.into(),
            new_rank,
            previous_rank,
        }
    }

    /// Review finding N2: a re-read older row must not notify a rank the
    /// line has since left.
    #[test]
    fn only_each_lines_newest_candidate_is_kept() {
        let kept = newest_candidate_per_line(vec![
            candidate(1, "central", 0, 4),
            candidate(2, "victoria", 0, 2),
            candidate(3, "central", 4, 2),
            candidate(4, "jubilee", 1, 0),
            candidate(5, "victoria", 2, 3),
        ]);
        assert_eq!(
            kept,
            vec![
                candidate(3, "central", 4, 2),
                candidate(4, "jubilee", 1, 0),
                candidate(5, "victoria", 2, 3),
            ]
        );
        assert_eq!(newest_candidate_per_line(Vec::new()), Vec::new());
    }
}

#[cfg(test)]
mod webhook_secret_tests {
    use ds_runtime::secret_box::{Context, Format, KeyRing, WEBHOOK_DESTINATION_SECRET};

    use super::open_webhook_secret;

    fn ring() -> KeyRing {
        KeyRing::parse(&format!("k1:{}=", "A".repeat(43))).unwrap()
    }

    fn context(id: i64) -> Context {
        Context::new(WEBHOOK_DESTINATION_SECRET, id)
    }

    #[test]
    fn a_secret_sealed_with_its_row_context_round_trips() {
        let ring = ring();
        let sealed = ring.seal_in("whsec_x", &context(7)).unwrap();
        assert_eq!(open_webhook_secret(&ring, 7, &sealed).unwrap(), "whsec_x");
    }

    #[test]
    fn a_v2_secret_does_not_open_for_another_row() {
        let ring = ring();
        let v2 = ring.seal_as("whsec_x", &context(7), Format::V2).unwrap();
        assert_eq!(open_webhook_secret(&ring, 7, &v2).unwrap(), "whsec_x");
        assert!(open_webhook_secret(&ring, 8, &v2).is_err());
    }

    #[test]
    fn a_legacy_secret_opens_under_any_row_and_is_counted() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let ring = ring();
            let legacy = ring.seal("whsec_x").unwrap();
            assert_eq!(open_webhook_secret(&ring, 7, &legacy).unwrap(), "whsec_x");
            assert_eq!(open_webhook_secret(&ring, 8, &legacy).unwrap(), "whsec_x");
        });
        let rendered = handle.render();
        assert!(
            rendered.contains(
                r#"distant_signal_secret_box_legacy_opens_total{purpose="webhook_destinations.secret_ciphertext"} 2"#
            ),
            "{rendered}"
        );
    }
}
