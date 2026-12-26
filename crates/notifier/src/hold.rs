//! Quiet hours and snooze (DS-153): the last step between a decided push
//! and the push queue. A snooze ("pause notifications until") holds pushes
//! exactly as quiet hours do, until its time. Every cycle hands its decided pushes to [`dispatch`] instead of
//! straight to `PushQueue::enqueue`.
//!
//! # What is held
//!
//! While the user is in their quiet hours (`notification_preferences`'
//! `quiet_hours_start`..`quiet_hours_end`, local time in
//! `quiet_hours_timezone`; the window may cross midnight):
//!
//! - **a cancellation goes through** (a train push at the cancelled rank,
//!   or a break notice whose train is cancelled);
//! - **the grant-created notice is never held**: it is a security notice;
//! - **a line or train push is held** in `notification_holds`, one row per
//!   (user, target), replaced by each newer decision for that target. Both
//!   come from cursor-polled tables, which never decide the same change
//!   twice, so the hold is what keeps them;
//! - **every other push is not sent**: the skipped-stop, "needs attention"
//!   and break-notice cycles are full polls over current state, which
//!   decide them again once quiet hours end, if they still apply.
//!
//! A regular journey's leave-by reminder and morning summary (regular
//! journeys design §5.3, decision 4) tell quiet hours from a snooze: in
//! quiet hours they go through unless the user turned
//! `leave_by_quiet_hours` off, and a snooze, which the user chose for now,
//! stops them. Either way they are never held: a late leave-by is worse
//! than none.
//!
//! # Release
//!
//! [`run_release_cycle`] looks at every hold each main poll. Once the
//! user's quiet hours are over it checks the hold again, against what has
//! been sent since and the current state, and enqueues it only when it is
//! still news ([`decide_release`]): the user still wants that kind of push,
//! the line's current rank (not the held one: the line may have moved on
//! while the push waited) is not the one they were last sent, and that
//! current rank is what is sent, a train push
//! still escalates past what they were last sent (a cancellation that went
//! through in the meantime outranks a held delay), the train has not
//! finished (or, for a predicted late start, not started), no open journey
//! break owns the train, and it is less than a day old. So the user gets
//! the latest state, deduplicated and escalation-checked, never a backlog.
//! A push decided after quiet hours end deletes its target's hold, so a
//! release never overtakes a newer decision.
//!
//! The queue's own rules still apply to a released push: the bookkeeping
//! (`*_notification_state`) is written only once it is delivered. A
//! release the queue refuses keeps its hold for the next cycle.

use chrono::{DateTime, Duration, NaiveTime, Utc};
use common::zone::Zone;
use sqlx::PgPool;

use crate::decision::{NotifyDecision, decide_train_notification, train_severity_rank};
use crate::push_queue::{Delivered, EnqueueOutcome, PgBackend, PushJob, PushQueue};
use crate::send::NotificationPayload;

type Queue = PushQueue<PgBackend>;

/// How long a hold may wait before it is dropped unsent.
pub(crate) const HOLD_TTL: Duration = Duration::hours(24);

/// `notifier_push_holds_total{result}`: what happened to a push at the
/// quiet-hours step, and to each hold at release.
const HOLDS_METRIC: &str = "notifier_push_holds_total";
const RESULTS: &[&str] = &[
    "held",
    "not_sent_quiet",
    "cancellation_through",
    "leave_by_through",
    "released",
    "dropped_stale",
];

/// Registers every `result` at 0, so `increase()` sees the first one.
pub(crate) fn register_metrics() {
    for result in RESULTS {
        metrics::counter!(ds_runtime::metrics::metric_name(HOLDS_METRIC), "result" => *result)
            .increment(0);
    }
}

fn count(result: &'static str) {
    metrics::counter!(ds_runtime::metrics::metric_name(HOLDS_METRIC), "result" => result)
        .increment(1);
}

/// A user's quiet hours, as stored (all three or none), and their snooze.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct QuietHours {
    pub start: Option<NaiveTime>,
    pub end: Option<NaiveTime>,
    pub timezone: Option<String>,
    /// "Pause notifications until" (`notification_preferences.snoozed_until`):
    /// held exactly like quiet hours until then.
    pub snoozed_until: Option<DateTime<Utc>>,
}

/// Why pushes wait at `now`, if they do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Quiet {
    /// Nothing waits.
    No,
    /// Inside the user's daily quiet hours.
    Hours,
    /// The user snoozed pushes until later (this wins over quiet hours).
    Snoozed,
}

/// Whether pushes wait at `now` ([`quiet_at`]).
pub(crate) fn in_quiet_hours(quiet: &QuietHours, now: DateTime<Utc>) -> bool {
    quiet_at(quiet, now) != Quiet::No
}

/// Why pushes wait at `now`: the user snoozed them until later, or `now`
/// is inside their quiet hours (`start` inclusive, `end` exclusive, local
/// time in `timezone`; a window whose end is before its start runs through
/// midnight). An unknown zone is read as Europe/London (the api accepts
/// only zones it knows).
pub(crate) fn quiet_at(quiet: &QuietHours, now: DateTime<Utc>) -> Quiet {
    if quiet.snoozed_until.is_some_and(|until| now < until) {
        return Quiet::Snoozed;
    }
    let (Some(start), Some(end)) = (quiet.start, quiet.end) else {
        return Quiet::No;
    };
    let zone = quiet
        .timezone
        .as_deref()
        .and_then(Zone::parse)
        .unwrap_or(Zone::LONDON);
    let local = zone.time(now);
    let inside = match start.cmp(&end) {
        std::cmp::Ordering::Less => start <= local && local < end,
        std::cmp::Ordering::Greater => local >= start || local < end,
        std::cmp::Ordering::Equal => false,
    };
    if inside { Quiet::Hours } else { Quiet::No }
}

/// Whether a push goes through quiet hours: a cancellation.
pub(crate) fn is_cancellation(delivered: &Delivered) -> bool {
    match delivered {
        Delivered::Train { status, .. } => status == "cancelled",
        Delivered::JourneyBreak {
            trigger: Some(trigger),
            ..
        } => trigger.status == "cancelled",
        _ => false,
    }
}

/// What [`dispatch`] does with a push.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Gate {
    /// Enqueue it now.
    Send,
    /// Keep it in `notification_holds` until quiet hours end.
    Hold,
    /// Do not send it; its full-poll cycle decides it again later.
    NotNow,
}

/// A notice that something can now use the account (a new delegated
/// grant or a new personal API token): it goes out whatever the quiet
/// hours, because it is how the user learns of access they did not give.
fn is_account_security_notice(delivered: &Delivered) -> bool {
    matches!(
        delivered,
        Delivered::GrantCreated { .. } | Delivered::TokenCreated { .. }
    )
}

/// A regular journey's leave-by reminder or morning summary.
fn is_regular_journey_push(delivered: &Delivered) -> bool {
    matches!(
        delivered,
        Delivered::LeaveBy { .. } | Delivered::MorningSummary { .. }
    )
}

/// The quiet-hours rule for one push. Pure. `leave_by_quiet_hours` is the
/// user's "During quiet hours" switch for leave-by reminders.
pub(crate) fn gate(delivered: &Delivered, quiet: Quiet, leave_by_quiet_hours: bool) -> Gate {
    if is_account_security_notice(delivered) || quiet == Quiet::No {
        return Gate::Send;
    }
    if is_regular_journey_push(delivered) {
        return if quiet == Quiet::Hours && leave_by_quiet_hours {
            Gate::Send
        } else {
            Gate::NotNow
        };
    }
    if is_cancellation(delivered) {
        return Gate::Send;
    }
    match delivered {
        Delivered::Line { .. } | Delivered::Train { .. } => Gate::Hold,
        _ => Gate::NotNow,
    }
}

/// The hold key of a line or train push, `None` for any other.
fn hold_target(delivered: &Delivered) -> Option<String> {
    match delivered {
        Delivered::Line { line_id, .. } => Some(format!("line:{line_id}")),
        Delivered::Train {
            tracked_train_id, ..
        } => Some(format!("train:{tracked_train_id}")),
        _ => None,
    }
}

type QuietHoursRow = (
    Option<NaiveTime>,
    Option<NaiveTime>,
    Option<String>,
    Option<DateTime<Utc>>,
    bool,
);

/// The user's quiet hours and snooze, and their leave-by "During quiet
/// hours" switch (on without a row).
pub(crate) async fn quiet_hours_for(
    pool: &PgPool,
    user_id: &str,
) -> anyhow::Result<(QuietHours, bool)> {
    let row: Option<QuietHoursRow> = sqlx::query_as(
        "SELECT quiet_hours_start, quiet_hours_end, quiet_hours_timezone, snoozed_until, \
                leave_by_quiet_hours \
         FROM notification_preferences WHERE user_id = $1",
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map_or_else(
        || (QuietHours::default(), true),
        |(start, end, timezone, snoozed_until, leave_by_quiet_hours)| {
            (
                QuietHours {
                    start,
                    end,
                    timezone,
                    snoozed_until,
                },
                leave_by_quiet_hours,
            )
        },
    ))
}

/// Hands one decided push on: to the queue, to `notification_holds`, or
/// nowhere while the user's quiet hours last ([`gate`]). A push the queue
/// accepts deletes its target's hold: it is newer. One the queue refuses
/// leaves the hold alone, so the older push still has its chance at release
/// (review finding N6).
pub(crate) async fn dispatch(pool: &PgPool, queue: &Queue, job: PushJob) -> anyhow::Result<()> {
    let (quiet, leave_by_quiet_hours) = if is_account_security_notice(&job.delivered) {
        (Quiet::No, true)
    } else {
        let (hours, leave_by_quiet_hours) = quiet_hours_for(pool, &job.user_id).await?;
        (quiet_at(&hours, job.decided_at), leave_by_quiet_hours)
    };
    match gate(&job.delivered, quiet, leave_by_quiet_hours) {
        Gate::Send => {
            if quiet != Quiet::No {
                count(if is_regular_journey_push(&job.delivered) {
                    "leave_by_through"
                } else {
                    "cancellation_through"
                });
            }
            let user_id = job.user_id.clone();
            let target = hold_target(&job.delivered);
            let outcome = queue.enqueue(job);
            if let Some(target) = target
                && replaces_hold(outcome)
            {
                sqlx::query("DELETE FROM notification_holds WHERE user_id = $1 AND target = $2")
                    .bind(&user_id)
                    .bind(&target)
                    .execute(pool)
                    .await?;
            }
        }
        Gate::Hold => {
            store_hold(pool, &job).await?;
            count("held");
            tracing::info!("push held for the user's quiet hours");
        }
        Gate::NotNow => {
            count("not_sent_quiet");
            tracing::debug!(
                "push not sent in the user's quiet hours; its cycle decides it again later"
            );
        }
    }
    Ok(())
}

/// Whether a push the queue took (or refused) replaces its target's hold:
/// only one it accepted.
fn replaces_hold(outcome: EnqueueOutcome) -> bool {
    !matches!(outcome, EnqueueOutcome::Dropped(_))
}

async fn store_hold(pool: &PgPool, job: &PushJob) -> anyhow::Result<()> {
    let Some(target) = hold_target(&job.delivered) else {
        return Ok(());
    };
    let (line_id, line_rank, tracked_train_id, train_status, train_delay_minutes) =
        match &job.delivered {
            Delivered::Line { line_id, rank } => (
                Some(line_id.as_str()),
                Some(i16::from(*rank)),
                None,
                None,
                None,
            ),
            Delivered::Train {
                tracked_train_id,
                status,
                delay_minutes,
                ..
            } => (
                None,
                None,
                Some(*tracked_train_id),
                Some(status.as_str()),
                *delay_minutes,
            ),
            _ => return Ok(()),
        };
    sqlx::query(
        "INSERT INTO notification_holds \
             (user_id, target, line_id, line_rank, tracked_train_id, train_status, \
              train_delay_minutes, title, body, url, tag, decided_at, expires_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13) \
         ON CONFLICT (user_id, target) DO UPDATE SET \
             line_id = EXCLUDED.line_id, line_rank = EXCLUDED.line_rank, \
             tracked_train_id = EXCLUDED.tracked_train_id, \
             train_status = EXCLUDED.train_status, \
             train_delay_minutes = EXCLUDED.train_delay_minutes, \
             title = EXCLUDED.title, body = EXCLUDED.body, url = EXCLUDED.url, \
             tag = EXCLUDED.tag, decided_at = EXCLUDED.decided_at, \
             expires_at = EXCLUDED.expires_at \
         WHERE notification_holds.decided_at <= EXCLUDED.decided_at",
    )
    .bind(&job.user_id)
    .bind(&target)
    .bind(line_id)
    .bind(line_rank)
    .bind(tracked_train_id)
    .bind(train_status)
    .bind(train_delay_minutes)
    .bind(&job.payload.title)
    .bind(&job.payload.body)
    .bind(&job.payload.url)
    .bind(&job.payload.tag)
    .bind(job.decided_at)
    .bind(job.decided_at + HOLD_TTL)
    .execute(pool)
    .await?;
    Ok(())
}

/// One hold with everything [`decide_release`] checks it against.
#[derive(Debug, Clone, sqlx::FromRow)]
pub(crate) struct HoldRow {
    pub user_id: String,
    pub target: String,
    pub line_id: Option<String>,
    pub line_rank: Option<i16>,
    pub tracked_train_id: Option<i64>,
    pub train_status: Option<String>,
    pub train_delay_minutes: Option<i32>,
    pub title: String,
    pub body: String,
    pub url: String,
    pub tag: String,
    pub decided_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub quiet_hours_start: Option<NaiveTime>,
    pub quiet_hours_end: Option<NaiveTime>,
    pub quiet_hours_timezone: Option<String>,
    pub snoozed_until: Option<DateTime<Utc>>,
    /// The user's switches still allow this push (and, for a train, its
    /// subscription still has its pushes on; for a line, it is still
    /// pinned with its alerts on).
    pub still_wanted: bool,
    /// The rank of the last line push delivered for this line.
    pub line_last_rank: Option<i16>,
    /// The line's newest `line_status_history` statuses, for
    /// [`HoldRow::line_current_rank`].
    pub line_current_statuses: Option<serde_json::Value>,
    /// The line's rank now ([`crate::queries::rank_of_statuses_json`] of
    /// `line_current_statuses`), filled in after the query; `None` when it
    /// is unknown, and then the held rank stands.
    #[sqlx(skip)]
    pub line_current_rank: Option<u8>,
    /// The last train push delivered for this subscription.
    pub last_notified_status: Option<String>,
    pub last_notified_delay_minutes: Option<i32>,
    /// The train's status now, `None` without a current-state row.
    pub current_train_status: Option<String>,
    pub delay_threshold_minutes: Option<i16>,
}

/// What [`decide_release`] decided for a hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Release {
    /// Still in quiet hours: keep it.
    Wait,
    /// Enqueue it.
    Send,
    /// Delete it unsent: no longer news.
    Drop(&'static str),
}

/// The release rule (module doc). Pure.
pub(crate) fn decide_release(
    hold: &HoldRow,
    now: DateTime<Utc>,
    default_threshold: i32,
) -> Release {
    if now >= hold.expires_at {
        return Release::Drop("expired");
    }
    let quiet = QuietHours {
        start: hold.quiet_hours_start,
        end: hold.quiet_hours_end,
        timezone: hold.quiet_hours_timezone.clone(),
        snoozed_until: hold.snoozed_until,
    };
    if in_quiet_hours(&quiet, now) {
        return Release::Wait;
    }
    if !hold.still_wanted {
        return Release::Drop("opted_out");
    }
    if hold.line_rank.is_some() {
        // The line's rank now, not the held one: a line that went 0 to 4
        // and back to 0 in quiet hours is not news to a user last told 0
        // (review finding N1).
        let Some(rank) = line_rank_to_send(hold) else {
            return Release::Drop("unknown");
        };
        return match hold.line_last_rank {
            Some(last) if last == i16::from(rank) => Release::Drop("already_sent"),
            // Never told anything about this line and it is healthy now:
            // nothing to say.
            None if rank == 0 => Release::Drop("already_sent"),
            _ => Release::Send,
        };
    }
    let Some(status) = hold.train_status.as_deref() else {
        return Release::Drop("unknown");
    };
    let threshold =
        crate::queries::user_delay_threshold(hold.delay_threshold_minutes, default_threshold);
    let held_rank = train_severity_rank(status, hold.train_delay_minutes, threshold);
    let last_rank = hold.last_notified_status.as_deref().map_or(0, |last| {
        train_severity_rank(last, hold.last_notified_delay_minutes, threshold)
    });
    if decide_train_notification(last_rank, held_rank) != NotifyDecision::NotifyNow {
        return Release::Drop("not_worse");
    }
    match (status, hold.current_train_status.as_deref()) {
        (_, Some("completed")) => Release::Drop("train_finished"),
        ("awaiting_activation", None | Some("awaiting_activation")) => Release::Send,
        ("awaiting_activation", Some(_)) => Release::Drop("train_started"),
        (_, None) => Release::Drop("train_gone"),
        _ => Release::Send,
    }
}

/// The rank a released line hold names: the line's current rank, else the
/// held one.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a stored line rank is a severity rank, 0..=4"
)]
fn line_rank_to_send(hold: &HoldRow) -> Option<u8> {
    hold.line_current_rank
        .or_else(|| hold.line_rank.map(|rank| rank as u8))
}

async fn held_rows(pool: &PgPool) -> anyhow::Result<Vec<HoldRow>> {
    let mut rows: Vec<HoldRow> = sqlx::query_as(
        "SELECT h.user_id, h.target, h.line_id, h.line_rank, h.tracked_train_id, \
                h.train_status, h.train_delay_minutes, h.title, h.body, h.url, h.tag, \
                h.decided_at, h.expires_at, \
                p.quiet_hours_start, p.quiet_hours_end, p.quiet_hours_timezone, \
                p.snoozed_until, \
                CASE WHEN h.line_id IS NOT NULL THEN \
                         EXISTS (SELECT 1 FROM pinned_lines pl \
                                 WHERE pl.user_id = h.user_id AND pl.line_id = h.line_id \
                                   AND pl.notify) \
                         AND COALESCE(p.line_status, TRUE) \
                     ELSE COALESCE(ts.notifications_enabled, FALSE) \
                         AND CASE h.train_status \
                                 WHEN 'cancelled' THEN COALESCE(p.train_cancel, TRUE) \
                                 WHEN 'awaiting_activation' THEN COALESCE(p.predicted_start, TRUE) \
                                 ELSE COALESCE(p.train_delay, TRUE) END \
                END AS still_wanted, \
                lns.last_notified_severity_rank AS line_last_rank, \
                tns.last_notified_status, tns.last_notified_delay_minutes, \
                cs.status AS current_train_status, p.delay_threshold_minutes, \
                lh.statuses AS line_current_statuses \
         FROM notification_holds h \
         LEFT JOIN notification_preferences p ON p.user_id = h.user_id \
         LEFT JOIN line_notification_state lns \
           ON lns.user_id = h.user_id AND lns.line_id = h.line_id \
         LEFT JOIN train_subscriptions ts ON ts.id = h.tracked_train_id \
         LEFT JOIN train_notification_state tns \
           ON tns.user_id = h.user_id AND tns.tracked_train_id = h.tracked_train_id \
         LEFT JOIN train_current_state cs ON cs.trains_id = ts.trains_id \
         LEFT JOIN LATERAL ( \
             SELECT statuses FROM line_status_history \
             WHERE line_id = h.line_id ORDER BY id DESC LIMIT 1 \
         ) lh ON h.line_id IS NOT NULL \
         ORDER BY h.decided_at, h.user_id, h.target \
         LIMIT 1000",
    )
    .fetch_all(pool)
    .await?;
    for row in &mut rows {
        if let (Some(line_id), Some(statuses)) = (&row.line_id, row.line_current_statuses.take()) {
            row.line_current_rank = crate::queries::rank_of_statuses_json(line_id, statuses);
        }
    }
    Ok(rows)
}

/// Deletes the hold, unless a newer decision replaced it meanwhile.
async fn delete_hold(pool: &PgPool, hold: &HoldRow) -> anyhow::Result<()> {
    sqlx::query(
        "DELETE FROM notification_holds \
         WHERE user_id = $1 AND target = $2 AND decided_at = $3",
    )
    .bind(&hold.user_id)
    .bind(&hold.target)
    .bind(hold.decided_at)
    .execute(pool)
    .await?;
    Ok(())
}

/// One release pass (module doc): every hold whose user's quiet hours are
/// over is sent, or dropped when it is no longer news.
pub(crate) async fn run_release_cycle(
    pool: &PgPool,
    queue: &Queue,
    now: DateTime<Utc>,
    default_threshold: i32,
) -> anyhow::Result<()> {
    for hold in held_rows(pool).await? {
        let mut release = decide_release(&hold, now, default_threshold);
        if release == Release::Send
            && let Some(tracked_train_id) = hold.tracked_train_id
            && crate::break_notices::enabled()
            && crate::break_notices::break_owns_train(pool, &hold.user_id, tracked_train_id, now)
                .await?
        {
            release = Release::Drop("break_owns_train");
        }
        match release {
            Release::Wait => {}
            Release::Drop(reason) => {
                tracing::info!(kind = kind_of(&hold.target), reason, "held push dropped");
                count("dropped_stale");
                delete_hold(pool, &hold).await?;
            }
            Release::Send => {
                let Some(delivered) = delivered_of(&hold) else {
                    delete_hold(pool, &hold).await?;
                    continue;
                };
                let outcome = queue.enqueue(PushJob {
                    user_id: hold.user_id.clone(),
                    payload: NotificationPayload {
                        title: hold.title.clone(),
                        body: hold.body.clone(),
                        url: hold.url.clone(),
                        tag: hold.tag.clone(),
                        renotify: false,
                    },
                    delivered,
                    decided_at: now,
                });
                if matches!(outcome, EnqueueOutcome::Dropped(_)) {
                    continue; // kept for the next cycle
                }
                tracing::info!(kind = kind_of(&hold.target), "held push released");
                count("released");
                delete_hold(pool, &hold).await?;
            }
        }
    }
    Ok(())
}

fn delivered_of(hold: &HoldRow) -> Option<Delivered> {
    if let Some(line_id) = &hold.line_id {
        return Some(Delivered::Line {
            line_id: line_id.clone(),
            rank: line_rank_to_send(hold)?,
        });
    }
    Some(Delivered::Train {
        tracked_train_id: hold.tracked_train_id?,
        status: hold.train_status.clone()?,
        delay_minutes: hold.train_delay_minutes,
        awaiting_reason: false,
    })
}

/// A held push's kind (`line` or `train`): its target also names the line or
/// the subscription.
fn kind_of(target: &str) -> &str {
    target.split(':').next().unwrap_or_default()
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_holds_log_kind_leaves_out_what_it_is_about() {
        assert_eq!(kind_of("line:custom-my-secret-k3x9q2ab"), "line");
        assert_eq!(kind_of("train:42"), "train");
    }

    use super::*;
    use chrono::TimeZone;

    fn quiet(start: &str, end: &str, zone: &str) -> QuietHours {
        QuietHours {
            start: Some(start.parse().unwrap()),
            end: Some(end.parse().unwrap()),
            timezone: Some(zone.to_string()),
            snoozed_until: None,
        }
    }

    fn utc(h: u32, m: u32) -> DateTime<Utc> {
        // A winter day: London is UTC.
        Utc.with_ymd_and_hms(2099, 1, 10, h, m, 0).unwrap()
    }

    #[test]
    fn a_window_through_midnight_covers_both_sides_of_it() {
        let window = quiet("22:00:00", "07:00:00", "Europe/London");
        assert!(in_quiet_hours(&window, utc(22, 0)));
        assert!(in_quiet_hours(&window, utc(3, 0)));
        assert!(in_quiet_hours(&window, utc(6, 59)));
        assert!(!in_quiet_hours(&window, utc(7, 0)), "the end is exclusive");
        assert!(!in_quiet_hours(&window, utc(21, 59)));
    }

    #[test]
    fn a_daytime_window_and_the_users_time_zone() {
        let window = quiet("09:00:00", "17:00:00", "America/New_York");
        // 14:00 UTC is 09:00 in New York in January.
        assert!(in_quiet_hours(&window, utc(14, 0)));
        assert!(!in_quiet_hours(&window, utc(13, 59)));
        assert!(!in_quiet_hours(&window, utc(22, 0)));
    }

    #[test]
    fn no_quiet_hours_never_holds() {
        assert!(!in_quiet_hours(&QuietHours::default(), utc(3, 0)));
    }

    /// Review finding N6: a push the queue refuses must not take the
    /// target's hold with it.
    #[test]
    fn only_an_accepted_push_replaces_its_hold() {
        use crate::push_queue::DropReason;
        assert!(replaces_hold(EnqueueOutcome::Queued));
        assert!(replaces_hold(EnqueueOutcome::Superseded));
        assert!(replaces_hold(EnqueueOutcome::Duplicate));
        for reason in [
            DropReason::QueueFull,
            DropReason::UserQueueFull,
            DropReason::ShuttingDown,
        ] {
            assert!(!replaces_hold(EnqueueOutcome::Dropped(reason)));
        }
    }

    #[test]
    fn a_snooze_holds_until_its_time_with_or_without_quiet_hours() {
        let snoozed = QuietHours {
            snoozed_until: Some(utc(12, 0)),
            ..QuietHours::default()
        };
        assert!(in_quiet_hours(&snoozed, utc(11, 59)));
        assert!(!in_quiet_hours(&snoozed, utc(12, 0)));
        let both = QuietHours {
            snoozed_until: Some(utc(12, 0)),
            ..quiet("22:00:00", "07:00:00", "Europe/London")
        };
        assert!(in_quiet_hours(&both, utc(11, 0)), "snoozed");
        assert!(in_quiet_hours(&both, utc(23, 0)), "quiet");
        assert!(!in_quiet_hours(&both, utc(13, 0)));
    }

    #[test]
    fn cancellations_and_grant_notices_go_through_and_the_rest_is_held_or_waits() {
        let delay = Delivered::Train {
            tracked_train_id: 1,
            status: "en_route".into(),
            delay_minutes: Some(20),
            awaiting_reason: false,
        };
        let cancel = Delivered::Train {
            tracked_train_id: 1,
            status: "cancelled".into(),
            delay_minutes: None,
            awaiting_reason: true,
        };
        let line = Delivered::Line {
            line_id: "victoria".into(),
            rank: 2,
        };
        assert_eq!(gate(&delay, Quiet::No, true), Gate::Send);
        assert_eq!(gate(&delay, Quiet::Hours, true), Gate::Hold);
        assert_eq!(gate(&line, Quiet::Hours, true), Gate::Hold);
        assert_eq!(gate(&cancel, Quiet::Hours, true), Gate::Send);
        assert_eq!(
            gate(&Delivered::GrantCreated { grant_id: 1 }, Quiet::Hours, true),
            Gate::Send
        );
        assert_eq!(
            gate(&Delivered::TokenCreated { token_id: 1 }, Quiet::Hours, true),
            Gate::Send
        );
        assert_eq!(
            gate(
                &Delivered::SkippedStop { journey_leg_id: 1 },
                Quiet::Hours,
                true
            ),
            Gate::NotNow
        );
        assert_eq!(
            gate(
                &Delivered::Unmatched { journey_leg_id: 1 },
                Quiet::Hours,
                true
            ),
            Gate::NotNow
        );
        let cancelled_break = Delivered::JourneyBreak {
            break_id: 1,
            severity: 3,
            trigger: Some(crate::push_queue::TriggerTrainState {
                tracked_train_id: 1,
                status: "cancelled".into(),
                delay_minutes: None,
            }),
        };
        assert_eq!(gate(&cancelled_break, Quiet::Hours, true), Gate::Send);
        let missed_break = Delivered::JourneyBreak {
            break_id: 1,
            severity: 1,
            trigger: None,
        };
        assert_eq!(gate(&missed_break, Quiet::Hours, true), Gate::NotNow);
        // A snooze holds a line or train push as quiet hours do.
        assert_eq!(gate(&delay, Quiet::Snoozed, true), Gate::Hold);
    }

    /// Decision 4: a leave-by goes through quiet hours unless the user
    /// turned that off, never through a snooze, and is never held.
    #[test]
    fn a_leave_by_goes_through_quiet_hours_but_not_a_snooze() {
        let leave_by = Delivered::LeaveBy {
            journey_id: 1,
            leg_id: 2,
            leave_by: utc(8, 20),
            moved: false,
            ttl_cap_secs: 900,
            trigger: None,
        };
        let summary = Delivered::MorningSummary {
            service_date: utc(7, 0).date_naive(),
            first_leave_by: utc(8, 20),
        };
        for push in [&leave_by, &summary] {
            assert_eq!(gate(push, Quiet::No, false), Gate::Send);
            assert_eq!(gate(push, Quiet::Hours, true), Gate::Send);
            assert_eq!(gate(push, Quiet::Hours, false), Gate::NotNow);
            assert_eq!(gate(push, Quiet::Snoozed, true), Gate::NotNow);
            assert_eq!(gate(push, Quiet::Snoozed, false), Gate::NotNow);
        }
    }

    #[test]
    fn a_snooze_wins_over_quiet_hours() {
        let both = QuietHours {
            start: Some("22:00:00".parse().unwrap()),
            end: Some("07:00:00".parse().unwrap()),
            timezone: Some("UTC".into()),
            snoozed_until: Some(utc(23, 30)),
        };
        assert_eq!(quiet_at(&both, utc(23, 0)), Quiet::Snoozed);
        assert_eq!(
            quiet_at(&both, utc(23, 45)),
            Quiet::Hours,
            "the snooze ended"
        );
        assert_eq!(quiet_at(&both, utc(12, 0)), Quiet::Snoozed);
        let mut hours_only = both.clone();
        hours_only.snoozed_until = None;
        assert_eq!(quiet_at(&hours_only, utc(23, 0)), Quiet::Hours);
    }

    fn train_hold(status: &str, delay: Option<i32>) -> HoldRow {
        HoldRow {
            user_id: "u".into(),
            target: "train:1".into(),
            line_id: None,
            line_rank: None,
            tracked_train_id: Some(1),
            train_status: Some(status.into()),
            train_delay_minutes: delay,
            title: "t".into(),
            body: "b".into(),
            url: "/u".into(),
            tag: "train-1".into(),
            decided_at: utc(23, 0) - Duration::days(1),
            expires_at: utc(23, 0),
            quiet_hours_start: Some("22:00:00".parse().unwrap()),
            quiet_hours_end: Some("07:00:00".parse().unwrap()),
            quiet_hours_timezone: Some("Europe/London".into()),
            snoozed_until: None,
            still_wanted: true,
            line_last_rank: None,
            line_current_statuses: None,
            line_current_rank: None,
            last_notified_status: None,
            last_notified_delay_minutes: None,
            current_train_status: Some("en_route".into()),
            delay_threshold_minutes: None,
        }
    }

    /// DS-534: a hold stored before the public-id switch carries the old
    /// numeric URL and tag. Its key is the numeric `train:<id>` either way,
    /// so a new push for the same train replaces it (one hold per train, no
    /// second notification), and a released old hold is sent as stored.
    #[test]
    fn a_hold_stored_with_numeric_ids_keeps_its_key_and_is_released_as_stored() {
        let mut old = train_hold("en_route", Some(20));
        old.url = "/train/by-id/1".into();
        old.tag = "train-1".into();
        let delivered = delivered_of(&old).expect("a train hold");
        assert!(matches!(
            delivered,
            Delivered::Train {
                tracked_train_id: 1,
                ..
            }
        ));
        assert_eq!(hold_target(&delivered).as_deref(), Some("train:1"));
        assert_eq!(
            hold_target(&delivered).as_deref(),
            Some(old.target.as_str())
        );
        assert_eq!(decide_release(&old, utc(7, 0), 15), Release::Send);

        // The push built now for the same train has the opaque URL and tag
        // and the same key.
        let current = Delivered::Train {
            tracked_train_id: 1,
            status: "en_route".into(),
            delay_minutes: Some(20),
            awaiting_reason: false,
        };
        assert_eq!(hold_target(&current), hold_target(&delivered));
    }

    /// DS-534: a break notice is never held (a quiet-hours cancellation
    /// goes now, anything else waits for its next cycle), so no
    /// `notification_holds` row carries a break URL, old numeric or new.
    #[test]
    fn a_break_notice_has_no_hold_key() {
        let delivered = Delivered::JourneyBreak {
            break_id: 7,
            severity: 3,
            trigger: None,
        };
        assert_eq!(hold_target(&delivered), None);
    }

    #[test]
    fn a_hold_waits_out_quiet_hours_then_goes_if_still_news() {
        let hold = train_hold("en_route", Some(20));
        assert_eq!(decide_release(&hold, utc(6, 0), 15), Release::Wait);
        assert_eq!(decide_release(&hold, utc(7, 0), 15), Release::Send);
        assert_eq!(
            decide_release(&hold, utc(23, 0), 15),
            Release::Drop("expired")
        );
    }

    #[test]
    fn a_hold_already_outranked_or_overtaken_is_dropped() {
        // A cancellation went through meanwhile: the held delay is old news.
        let hold = HoldRow {
            last_notified_status: Some("cancelled".into()),
            ..train_hold("en_route", Some(20))
        };
        assert_eq!(
            decide_release(&hold, utc(7, 0), 15),
            Release::Drop("not_worse")
        );
        // The train finished overnight.
        let hold = HoldRow {
            current_train_status: Some("completed".into()),
            ..train_hold("en_route", Some(20))
        };
        assert_eq!(
            decide_release(&hold, utc(7, 0), 15),
            Release::Drop("train_finished")
        );
        // A predicted late start for a train that has since started.
        let hold = train_hold("awaiting_activation", Some(15));
        assert_eq!(
            decide_release(&hold, utc(7, 0), 15),
            Release::Drop("train_started")
        );
        // The user turned the kind off.
        let hold = HoldRow {
            still_wanted: false,
            ..train_hold("en_route", Some(20))
        };
        assert_eq!(
            decide_release(&hold, utc(7, 0), 15),
            Release::Drop("opted_out")
        );
        // A line already back at the rank the user was last told.
        let hold = HoldRow {
            line_id: Some("victoria".into()),
            line_rank: Some(0),
            tracked_train_id: None,
            train_status: None,
            line_last_rank: Some(0),
            ..train_hold("en_route", None)
        };
        assert_eq!(
            decide_release(&hold, utc(7, 0), 15),
            Release::Drop("already_sent")
        );
    }

    fn line_hold(held: i16, last: Option<i16>, current: Option<u8>) -> HoldRow {
        HoldRow {
            target: "line:victoria".into(),
            line_id: Some("victoria".into()),
            line_rank: Some(held),
            tracked_train_id: None,
            train_status: None,
            line_last_rank: last,
            line_current_rank: current,
            ..train_hold("en_route", None)
        }
    }

    /// Review finding N1: the user was last told 0, the line went 0 to 4
    /// (held) and back to 0 in quiet hours. The hold is not news.
    #[test]
    fn a_line_hold_is_dropped_when_the_line_is_back_where_the_user_was_told() {
        let hold = line_hold(4, Some(0), Some(0));
        assert_eq!(
            decide_release(&hold, utc(7, 0), 15),
            Release::Drop("already_sent")
        );
        // Never told anything, and the line is healthy again.
        let hold = line_hold(4, None, Some(0));
        assert_eq!(
            decide_release(&hold, utc(7, 0), 15),
            Release::Drop("already_sent")
        );
    }

    /// A line that moved on while its push was held sends where it is now.
    #[test]
    fn a_released_line_hold_names_the_lines_current_rank() {
        let hold = line_hold(4, Some(0), Some(2));
        assert_eq!(decide_release(&hold, utc(7, 0), 15), Release::Send);
        assert_eq!(
            delivered_of(&hold),
            Some(Delivered::Line {
                line_id: "victoria".into(),
                rank: 2
            })
        );
        // Without a current rank the held one stands.
        let hold = line_hold(4, Some(0), None);
        assert_eq!(decide_release(&hold, utc(7, 0), 15), Release::Send);
        assert_eq!(
            delivered_of(&hold),
            Some(Delivered::Line {
                line_id: "victoria".into(),
                rank: 4
            })
        );
        // Still at the held rank, which the user was already told.
        let hold = line_hold(4, Some(4), Some(4));
        assert_eq!(
            decide_release(&hold, utc(7, 0), 15),
            Release::Drop("already_sent")
        );
    }
}

#[cfg(test)]
mod db_tests {
    use super::*;

    const USER: &str = "TEST-HOLD-LINE-USER";
    const LINE: &str = "TEST-HOLD-LINE";

    async fn connect() -> PgPool {
        let database_url =
            std::env::var("DATABASE_URL").expect("DATABASE_URL must be set to run this test");
        sqlx::postgres::PgPoolOptions::new()
            .connect(&database_url)
            .await
            .expect("connect to postgres")
    }

    async fn cleanup(pool: &PgPool) {
        for sql in [
            "DELETE FROM notification_holds WHERE user_id = $1",
            "DELETE FROM line_notification_state WHERE user_id = $1",
            "DELETE FROM pinned_lines WHERE user_id = $1",
            "DELETE FROM users WHERE id = $1",
        ] {
            sqlx::query(sql).bind(USER).execute(pool).await.expect(sql);
        }
        sqlx::query("DELETE FROM line_status_history WHERE line_id = $1")
            .bind(LINE)
            .execute(pool)
            .await
            .expect("history");
    }

    fn statuses(severity: common::Severity) -> serde_json::Value {
        serde_json::to_value(vec![common::LineStatus {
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
        }])
        .expect("statuses")
    }

    async fn add_history(pool: &PgPool, severity: common::Severity) {
        sqlx::query(
            "INSERT INTO line_status_history (line_id, statuses, computed_at) VALUES ($1, $2, now())",
        )
        .bind(LINE)
        .bind(statuses(severity))
        .execute(pool)
        .await
        .expect("history");
    }

    #[tokio::test]
    #[ignore = "requires a live database: DATABASE_URL"]
    async fn holding_releasing_and_dropping_log_no_user_or_line() {
        let pool = connect().await;
        cleanup(&pool).await;
        sqlx::query("INSERT INTO users (id, name) VALUES ($1, $1)")
            .bind(USER)
            .execute(&pool)
            .await
            .expect("user");
        sqlx::query(
            "INSERT INTO pinned_lines (user_id, line_id, pinned_at) VALUES ($1, $2, now())",
        )
        .bind(USER)
        .bind(LINE)
        .execute(&pool)
        .await
        .expect("pin");
        sqlx::query(
            "INSERT INTO line_notification_state (user_id, line_id, last_notified_severity_rank, \
                                                  last_notified_at) \
             VALUES ($1, $2, 0, now() - INTERVAL '1 day')",
        )
        .bind(USER)
        .bind(LINE)
        .execute(&pool)
        .await
        .expect("state");
        sqlx::query(
            "INSERT INTO notification_preferences (user_id, snoozed_until) \
             VALUES ($1, now() + INTERVAL '1 hour')",
        )
        .bind(USER)
        .execute(&pool)
        .await
        .expect("snooze");
        add_history(&pool, common::Severity::SevereDelays).await;
        let job = || PushJob {
            user_id: USER.into(),
            payload: NotificationPayload {
                title: "t".into(),
                body: "b".into(),
                url: "/u".into(),
                tag: "line".into(),
                renotify: false,
            },
            delivered: Delivered::Line {
                line_id: LINE.into(),
                rank: common::severity_rank(common::Severity::SevereDelays),
            },
            decided_at: Utc::now(),
        };
        let queue = crate::drain_support::test_queue(&pool);

        let (log, guard) = crate::test_log::Log::capture();
        dispatch(&pool, &queue, job()).await.expect("held");
        sqlx::query("UPDATE notification_preferences SET snoozed_until = NULL WHERE user_id = $1")
            .bind(USER)
            .execute(&pool)
            .await
            .expect("wake");
        run_release_cycle(&pool, &queue, Utc::now(), 15)
            .await
            .expect("release");
        // The queue records what the user was told in the background. Wait for
        // it: the line is still severe, so the next hold is old news.
        queue.wait_idle().await;
        store_hold(&pool, &job()).await.expect("hold again");
        run_release_cycle(&pool, &queue, Utc::now(), 15)
            .await
            .expect("drop");
        drop(guard);

        let log = log.text();
        for said in ["push held for", "held push released", "held push dropped"] {
            assert!(log.contains(said), "{said}: {log}");
        }
        for secret in [USER, LINE, "user_id=", "target="] {
            assert!(!log.contains(secret), "{secret}: {log}");
        }
        queue.shutdown(std::time::Duration::from_secs(1)).await;
        cleanup(&pool).await;
    }

    /// Review finding N1: told 0, the line went 0 to severe (held) and back
    /// to good in quiet hours. The hold reads the line's current rank and is
    /// dropped; while the line is still bad it is released.
    #[tokio::test]
    #[ignore = "requires a live database: DATABASE_URL"]
    async fn a_line_hold_is_decided_on_the_lines_current_rank() {
        let pool = connect().await;
        cleanup(&pool).await;
        sqlx::query("INSERT INTO users (id, name) VALUES ($1, $1)")
            .bind(USER)
            .execute(&pool)
            .await
            .expect("user");
        sqlx::query(
            "INSERT INTO pinned_lines (user_id, line_id, pinned_at) VALUES ($1, $2, now())",
        )
        .bind(USER)
        .bind(LINE)
        .execute(&pool)
        .await
        .expect("pin");
        sqlx::query(
            "INSERT INTO line_notification_state (user_id, line_id, last_notified_severity_rank, \
                                                  last_notified_at) \
             VALUES ($1, $2, 0, now() - INTERVAL '1 day')",
        )
        .bind(USER)
        .bind(LINE)
        .execute(&pool)
        .await
        .expect("state");
        let severe = common::severity_rank(common::Severity::SevereDelays);
        let now = Utc::now();
        store_hold(
            &pool,
            &PushJob {
                user_id: USER.into(),
                payload: NotificationPayload {
                    title: "t".into(),
                    body: "b".into(),
                    url: "/u".into(),
                    tag: "line".into(),
                    renotify: false,
                },
                delivered: Delivered::Line {
                    line_id: LINE.into(),
                    rank: severe,
                },
                decided_at: now,
            },
        )
        .await
        .expect("hold");
        let ours = |rows: Vec<HoldRow>| {
            rows.into_iter()
                .find(|row| row.user_id == USER)
                .expect("our hold")
        };

        add_history(&pool, common::Severity::GoodService).await;
        add_history(&pool, common::Severity::SevereDelays).await;
        let hold = ours(held_rows(&pool).await.expect("rows"));
        assert_eq!(hold.line_current_rank, Some(severe));
        assert_eq!(decide_release(&hold, now, 15), Release::Send);

        add_history(&pool, common::Severity::GoodService).await;
        let hold = ours(held_rows(&pool).await.expect("rows"));
        assert_eq!(
            hold.line_current_rank,
            Some(common::severity_rank(common::Severity::GoodService))
        );
        assert_eq!(
            decide_release(&hold, now, 15),
            Release::Drop("already_sent")
        );
        cleanup(&pool).await;
    }
}

/// Pins the quiet-hours check in a user-supplied zone around both London
/// clock changes of 2025 and 2026 (and the other zones' own changes). Names
/// the zone database does not accept as written (a different case, an
/// unknown region, an empty string) read as Europe/London. Expected values
/// come from an independent implementation of the IANA rules.
#[cfg(test)]
mod dst_pinning_tests {
    use super::*;

    /// `(start, end, timezone, instant, inside quiet hours)`.
    #[rustfmt::skip]
    const CASES: &[(&str, &str, Option<&str>, &str, bool)] = &[
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-29T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-29T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-29T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-30T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-30T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-30T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-30T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-30T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-30T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-30T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-30T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-30T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-30T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-30T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-30T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-30T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-30T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-03-31T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-25T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-25T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-25T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-26T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-26T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-26T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-26T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-26T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-26T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-26T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-26T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-26T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-26T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-26T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-26T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-26T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-26T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-10-27T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-12-31T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-12-31T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-12-31T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-12-31T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2025-12-31T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-01T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-01T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-01T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-01T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-01T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-01T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-01T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-01T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-15T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-15T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-15T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-15T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-15T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-16T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-16T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-16T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-16T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-16T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-16T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-16T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-01-16T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-28T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-28T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-28T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-29T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-29T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-29T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-29T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-29T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-29T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-29T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-29T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-29T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-29T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-29T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-29T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-29T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-29T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-03-30T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-06-30T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-06-30T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-06-30T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-06-30T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-06-30T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-01T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-01T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-01T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-01T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-01T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-01T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-01T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-01T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-15T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-15T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-15T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-15T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-15T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-16T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-16T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-16T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-16T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-16T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-16T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-16T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-07-16T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-24T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-24T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-24T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-25T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-25T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-25T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-25T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-25T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-25T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-25T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-25T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-25T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-25T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-25T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-25T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-25T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-25T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/London"), "2026-10-26T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-29T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-29T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-29T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-30T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-30T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-30T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-30T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-30T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-30T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-30T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-30T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-30T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-30T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-30T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-30T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-30T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-30T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-03-31T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-25T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-25T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-25T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-26T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-26T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-26T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-26T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-26T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-26T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-26T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-26T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-26T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-26T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-26T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-26T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-26T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-26T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-10-27T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-12-31T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-12-31T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-12-31T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-12-31T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2025-12-31T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-01T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-01T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-01T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-01T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-01T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-01T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-01T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-01T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-15T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-15T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-15T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-15T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-15T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-16T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-16T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-16T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-16T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-16T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-16T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-16T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-01-16T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-28T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-28T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-28T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-29T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-29T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-29T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-29T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-29T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-29T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-29T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-29T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-29T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-29T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-29T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-29T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-29T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-29T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-03-30T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-06-30T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-06-30T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-06-30T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-06-30T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-06-30T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-01T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-01T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-01T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-01T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-01T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-01T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-01T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-01T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-15T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-15T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-15T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-15T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-15T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-16T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-16T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-16T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-16T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-16T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-16T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-16T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-07-16T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-24T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-24T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-24T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-25T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-25T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-25T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-25T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-25T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-25T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-25T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-25T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-25T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-25T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-25T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-25T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-25T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-25T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Europe/Dublin"), "2026-10-26T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-29T22:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-29T23:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-29T23:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-30T00:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-30T00:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-30T00:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-30T01:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-30T01:01:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-30T01:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-30T01:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-30T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-30T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-30T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-30T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-30T22:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-30T23:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-30T23:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-03-31T00:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-25T22:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-25T23:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-25T23:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-26T00:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-26T00:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-26T00:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-26T01:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-26T01:01:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-26T01:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-26T01:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-26T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-26T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-26T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-26T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-26T22:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-26T23:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-26T23:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-10-27T00:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-12-31T22:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-12-31T22:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-12-31T23:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-12-31T23:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2025-12-31T23:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-01T00:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-01T00:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-01T00:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-01T01:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-01T01:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-01T01:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-01T02:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-01T02:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-15T22:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-15T22:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-15T23:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-15T23:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-15T23:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-16T00:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-16T00:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-16T00:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-16T01:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-16T01:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-16T01:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-16T02:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-01-16T02:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-28T22:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-28T23:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-28T23:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-29T00:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-29T00:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-29T00:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-29T01:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-29T01:01:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-29T01:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-29T01:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-29T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-29T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-29T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-29T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-29T22:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-29T23:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-29T23:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-03-30T00:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-06-30T22:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-06-30T22:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-06-30T23:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-06-30T23:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-06-30T23:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-01T00:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-01T00:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-01T00:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-01T01:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-01T01:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-01T01:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-01T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-01T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-15T22:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-15T22:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-15T23:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-15T23:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-15T23:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-16T00:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-16T00:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-16T00:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-16T01:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-16T01:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-16T01:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-16T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-07-16T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-24T22:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-24T23:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-24T23:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-25T00:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-25T00:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-25T00:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-25T01:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-25T01:01:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-25T01:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-25T01:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-25T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-25T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-25T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-25T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-25T22:59:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-25T23:00:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-25T23:30:00Z", false),
        ("22:00:00", "07:00:00", Some("America/New_York"), "2026-10-26T00:30:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-29T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-29T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-29T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-30T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-30T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-30T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-30T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-30T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-30T01:30:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-30T01:59:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-30T02:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-30T02:30:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-30T03:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-30T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-30T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-30T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-30T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-03-31T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-25T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-25T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-25T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-26T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-26T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-26T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-26T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-26T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-26T01:30:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-26T01:59:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-26T02:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-26T02:30:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-26T03:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-26T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-26T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-26T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-26T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-10-27T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-12-31T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-12-31T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-12-31T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-12-31T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2025-12-31T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-01T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-01T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-01T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-01T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-01T01:30:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-01T01:59:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-01T02:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-01T02:30:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-15T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-15T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-15T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-15T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-15T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-16T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-16T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-16T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-16T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-16T01:30:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-16T01:59:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-16T02:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-01-16T02:30:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-28T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-28T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-28T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-29T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-29T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-29T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-29T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-29T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-29T01:30:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-29T01:59:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-29T02:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-29T02:30:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-29T03:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-29T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-29T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-29T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-29T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-03-30T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-06-30T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-06-30T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-06-30T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-06-30T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-06-30T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-01T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-01T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-01T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-01T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-01T01:30:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-01T01:59:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-01T02:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-01T02:30:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-15T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-15T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-15T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-15T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-15T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-16T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-16T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-16T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-16T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-16T01:30:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-16T01:59:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-16T02:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-07-16T02:30:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-24T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-24T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-24T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-25T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-25T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-25T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-25T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-25T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-25T01:30:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-25T01:59:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-25T02:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-25T02:30:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-25T03:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-25T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-25T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-25T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-25T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Asia/Kolkata"), "2026-10-26T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-29T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-29T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-29T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-30T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-30T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-30T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-30T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-30T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-30T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-30T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-30T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-30T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-30T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-30T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-30T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-30T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-30T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-03-31T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-25T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-25T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-25T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-26T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-26T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-26T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-26T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-26T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-26T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-26T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-26T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-26T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-26T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-26T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-26T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-26T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-26T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-10-27T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-12-31T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-12-31T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-12-31T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-12-31T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2025-12-31T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-01T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-01T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-01T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-01T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-01T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-01T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-01T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-01T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-15T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-15T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-15T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-15T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-15T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-16T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-16T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-16T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-16T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-16T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-16T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-16T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-01-16T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-28T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-28T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-28T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-29T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-29T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-29T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-29T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-29T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-29T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-29T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-29T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-29T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-29T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-29T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-29T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-29T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-29T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-03-30T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-06-30T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-06-30T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-06-30T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-06-30T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-06-30T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-01T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-01T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-01T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-01T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-01T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-01T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-01T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-01T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-15T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-15T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-15T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-15T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-15T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-16T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-16T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-16T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-16T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-16T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-16T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-16T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-07-16T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-24T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-24T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-24T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-25T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-25T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-25T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-25T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-25T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-25T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-25T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-25T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-25T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-25T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-25T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-25T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-25T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-25T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("europe/london"), "2026-10-26T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-29T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-29T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-29T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-30T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-30T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-30T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-30T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-30T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-30T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-30T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-30T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-30T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-30T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-30T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-30T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-30T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-30T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-03-31T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-25T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-25T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-25T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-26T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-26T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-26T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-26T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-26T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-26T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-26T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-26T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-26T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-26T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-26T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-26T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-26T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-26T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-10-27T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-12-31T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-12-31T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-12-31T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-12-31T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2025-12-31T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-01T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-01T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-01T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-01T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-01T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-01T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-01T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-01T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-15T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-15T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-15T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-15T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-15T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-16T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-16T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-16T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-16T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-16T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-16T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-16T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-01-16T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-28T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-28T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-28T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-29T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-29T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-29T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-29T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-29T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-29T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-29T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-29T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-29T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-29T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-29T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-29T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-29T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-29T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-03-30T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-06-30T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-06-30T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-06-30T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-06-30T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-06-30T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-01T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-01T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-01T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-01T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-01T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-01T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-01T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-01T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-15T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-15T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-15T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-15T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-15T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-16T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-16T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-16T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-16T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-16T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-16T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-16T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-07-16T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-24T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-24T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-24T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-25T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-25T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-25T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-25T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-25T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-25T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-25T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-25T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-25T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-25T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-25T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-25T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-25T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-25T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("EUROPE/LONDON"), "2026-10-26T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-29T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-29T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-29T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-30T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-30T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-30T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-30T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-30T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-30T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-30T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-30T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-30T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-30T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-30T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-30T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-30T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-30T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-03-31T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-25T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-25T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-25T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-26T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-26T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-26T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-26T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-26T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-26T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-26T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-26T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-26T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-26T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-26T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-26T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-26T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-26T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-10-27T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-12-31T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-12-31T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-12-31T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-12-31T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2025-12-31T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-01T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-01T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-01T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-01T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-01T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-01T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-01T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-01T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-15T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-15T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-15T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-15T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-15T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-16T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-16T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-16T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-16T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-16T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-16T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-16T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-01-16T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-28T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-28T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-28T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-29T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-29T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-29T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-29T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-29T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-29T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-29T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-29T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-29T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-29T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-29T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-29T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-29T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-29T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-03-30T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-06-30T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-06-30T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-06-30T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-06-30T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-06-30T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-01T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-01T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-01T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-01T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-01T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-01T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-01T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-01T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-15T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-15T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-15T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-15T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-15T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-16T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-16T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-16T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-16T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-16T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-16T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-16T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-07-16T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-24T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-24T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-24T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-25T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-25T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-25T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-25T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-25T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-25T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-25T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-25T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-25T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-25T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-25T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-25T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-25T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-25T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some("Mars/Olympus"), "2026-10-26T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-03-29T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-03-29T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-03-29T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-03-30T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-03-30T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-03-30T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-03-30T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-03-30T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-03-30T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-03-30T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-03-30T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-03-30T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-03-30T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-03-30T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some(""), "2025-03-30T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-03-30T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-03-30T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-03-31T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-10-25T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-10-25T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-10-25T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-10-26T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-10-26T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-10-26T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-10-26T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-10-26T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-10-26T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-10-26T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-10-26T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-10-26T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-10-26T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-10-26T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some(""), "2025-10-26T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-10-26T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-10-26T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-10-27T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-12-31T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-12-31T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-12-31T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-12-31T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2025-12-31T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-01T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-01T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-01T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-01T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-01T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-01T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-01T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-01T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-15T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-15T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-15T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-15T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-15T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-16T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-16T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-16T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-16T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-16T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-16T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-16T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-01-16T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-03-28T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-03-28T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-03-28T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-03-29T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-03-29T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-03-29T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-03-29T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-03-29T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-03-29T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-03-29T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-03-29T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-03-29T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-03-29T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-03-29T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some(""), "2026-03-29T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-03-29T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-03-29T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-03-30T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-06-30T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-06-30T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-06-30T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-06-30T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-06-30T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-01T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-01T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-01T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-01T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-01T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-01T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-01T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-01T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-15T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-15T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-15T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-15T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-15T23:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-16T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-16T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-16T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-16T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-16T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-16T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-16T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-07-16T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-10-24T22:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-10-24T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-10-24T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-10-25T00:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-10-25T00:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-10-25T00:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-10-25T01:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-10-25T01:01:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-10-25T01:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-10-25T01:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-10-25T02:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-10-25T02:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-10-25T03:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-10-25T12:00:00Z", false),
        ("22:00:00", "07:00:00", Some(""), "2026-10-25T22:59:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-10-25T23:00:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-10-25T23:30:00Z", true),
        ("22:00:00", "07:00:00", Some(""), "2026-10-26T00:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-03-29T22:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-03-29T23:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-03-29T23:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-03-30T00:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-03-30T00:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-03-30T00:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-03-30T01:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-03-30T01:01:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-03-30T01:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-03-30T01:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-03-30T02:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-03-30T02:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-03-30T03:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-03-30T12:00:00Z", false),
        ("22:00:00", "07:00:00", None, "2025-03-30T22:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-03-30T23:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-03-30T23:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-03-31T00:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-10-25T22:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-10-25T23:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-10-25T23:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-10-26T00:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-10-26T00:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-10-26T00:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-10-26T01:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-10-26T01:01:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-10-26T01:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-10-26T01:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-10-26T02:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-10-26T02:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-10-26T03:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-10-26T12:00:00Z", false),
        ("22:00:00", "07:00:00", None, "2025-10-26T22:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-10-26T23:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-10-26T23:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-10-27T00:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-12-31T22:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-12-31T22:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-12-31T23:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-12-31T23:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2025-12-31T23:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-01T00:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-01T00:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-01T00:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-01T01:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-01T01:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-01T01:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-01T02:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-01T02:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-15T22:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-15T22:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-15T23:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-15T23:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-15T23:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-16T00:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-16T00:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-16T00:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-16T01:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-16T01:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-16T01:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-16T02:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-01-16T02:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-03-28T22:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-03-28T23:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-03-28T23:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-03-29T00:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-03-29T00:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-03-29T00:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-03-29T01:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-03-29T01:01:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-03-29T01:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-03-29T01:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-03-29T02:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-03-29T02:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-03-29T03:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-03-29T12:00:00Z", false),
        ("22:00:00", "07:00:00", None, "2026-03-29T22:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-03-29T23:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-03-29T23:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-03-30T00:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-06-30T22:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-06-30T22:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-06-30T23:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-06-30T23:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-06-30T23:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-01T00:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-01T00:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-01T00:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-01T01:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-01T01:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-01T01:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-01T02:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-01T02:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-15T22:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-15T22:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-15T23:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-15T23:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-15T23:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-16T00:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-16T00:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-16T00:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-16T01:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-16T01:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-16T01:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-16T02:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-07-16T02:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-10-24T22:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-10-24T23:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-10-24T23:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-10-25T00:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-10-25T00:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-10-25T00:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-10-25T01:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-10-25T01:01:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-10-25T01:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-10-25T01:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-10-25T02:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-10-25T02:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-10-25T03:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-10-25T12:00:00Z", false),
        ("22:00:00", "07:00:00", None, "2026-10-25T22:59:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-10-25T23:00:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-10-25T23:30:00Z", true),
        ("22:00:00", "07:00:00", None, "2026-10-26T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-29T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-29T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-29T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-30T00:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-30T00:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-30T00:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-30T01:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-30T01:01:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-30T01:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-30T01:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-30T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-30T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-30T03:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-30T12:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-30T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-30T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-30T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-03-31T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-25T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-25T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-25T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-26T00:00:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-26T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-26T00:59:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-26T01:00:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-26T01:01:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-26T01:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-26T01:59:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-26T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-26T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-26T03:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-26T12:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-26T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-26T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-26T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-10-27T00:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-12-31T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-12-31T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-12-31T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-12-31T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2025-12-31T23:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-01T00:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-01T00:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-01T00:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-01T01:00:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-01T01:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-01T01:59:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-01T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-01T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-15T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-15T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-15T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-15T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-15T23:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-16T00:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-16T00:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-16T00:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-16T01:00:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-16T01:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-16T01:59:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-16T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-01-16T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-28T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-28T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-28T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-29T00:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-29T00:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-29T00:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-29T01:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-29T01:01:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-29T01:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-29T01:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-29T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-29T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-29T03:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-29T12:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-29T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-29T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-29T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-03-30T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-06-30T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-06-30T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-06-30T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-06-30T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-06-30T23:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-01T00:00:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-01T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-01T00:59:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-01T01:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-01T01:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-01T01:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-01T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-01T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-15T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-15T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-15T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-15T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-15T23:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-16T00:00:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-16T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-16T00:59:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-16T01:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-16T01:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-16T01:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-16T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-07-16T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-24T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-24T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-24T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-25T00:00:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-25T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-25T00:59:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-25T01:00:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-25T01:01:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-25T01:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-25T01:59:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-25T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-25T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-25T03:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-25T12:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-25T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-25T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-25T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/London"), "2026-10-26T00:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-29T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-29T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-29T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-30T00:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-30T00:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-30T00:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-30T01:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-30T01:01:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-30T01:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-30T01:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-30T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-30T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-30T03:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-30T12:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-30T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-30T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-30T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-03-31T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-25T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-25T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-25T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-26T00:00:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-26T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-26T00:59:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-26T01:00:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-26T01:01:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-26T01:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-26T01:59:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-26T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-26T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-26T03:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-26T12:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-26T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-26T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-26T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-10-27T00:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-12-31T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-12-31T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-12-31T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-12-31T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2025-12-31T23:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-01T00:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-01T00:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-01T00:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-01T01:00:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-01T01:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-01T01:59:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-01T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-01T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-15T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-15T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-15T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-15T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-15T23:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-16T00:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-16T00:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-16T00:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-16T01:00:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-16T01:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-16T01:59:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-16T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-01-16T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-28T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-28T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-28T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-29T00:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-29T00:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-29T00:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-29T01:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-29T01:01:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-29T01:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-29T01:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-29T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-29T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-29T03:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-29T12:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-29T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-29T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-29T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-03-30T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-06-30T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-06-30T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-06-30T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-06-30T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-06-30T23:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-01T00:00:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-01T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-01T00:59:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-01T01:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-01T01:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-01T01:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-01T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-01T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-15T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-15T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-15T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-15T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-15T23:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-16T00:00:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-16T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-16T00:59:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-16T01:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-16T01:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-16T01:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-16T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-07-16T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-24T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-24T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-24T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-25T00:00:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-25T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-25T00:59:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-25T01:00:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-25T01:01:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-25T01:30:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-25T01:59:00Z", true),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-25T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-25T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-25T03:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-25T12:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-25T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-25T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-25T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("Europe/Dublin"), "2026-10-26T00:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-29T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-29T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-29T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-30T00:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-30T00:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-30T00:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-30T01:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-30T01:01:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-30T01:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-30T01:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-30T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-30T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-30T03:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-30T12:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-30T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-30T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-30T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-03-31T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-25T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-25T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-25T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-26T00:00:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-26T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-26T00:59:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-26T01:00:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-26T01:01:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-26T01:30:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-26T01:59:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-26T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-26T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-26T03:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-26T12:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-26T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-26T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-26T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-10-27T00:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-12-31T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-12-31T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-12-31T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-12-31T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2025-12-31T23:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-01T00:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-01T00:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-01T00:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-01T01:00:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-01T01:30:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-01T01:59:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-01T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-01T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-15T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-15T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-15T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-15T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-15T23:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-16T00:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-16T00:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-16T00:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-16T01:00:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-16T01:30:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-16T01:59:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-16T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-01-16T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-28T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-28T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-28T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-29T00:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-29T00:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-29T00:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-29T01:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-29T01:01:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-29T01:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-29T01:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-29T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-29T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-29T03:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-29T12:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-29T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-29T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-29T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-03-30T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-06-30T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-06-30T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-06-30T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-06-30T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-06-30T23:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-01T00:00:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-01T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-01T00:59:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-01T01:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-01T01:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-01T01:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-01T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-01T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-15T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-15T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-15T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-15T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-15T23:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-16T00:00:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-16T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-16T00:59:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-16T01:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-16T01:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-16T01:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-16T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-07-16T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-24T22:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-24T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-24T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-25T00:00:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-25T00:30:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-25T00:59:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-25T01:00:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-25T01:01:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-25T01:30:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-25T01:59:00Z", true),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-25T02:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-25T02:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-25T03:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-25T12:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-25T22:59:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-25T23:00:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-25T23:30:00Z", false),
        ("01:00:00", "02:00:00", Some("europe/london"), "2026-10-26T00:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-29T22:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-29T23:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-29T23:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-30T00:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-30T00:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-30T00:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-30T01:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-30T01:01:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-30T01:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-30T01:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-30T02:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-30T02:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-30T03:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-30T12:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-30T22:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-30T23:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-30T23:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-03-31T00:30:00Z", true),
        ("01:00:00", "02:00:00", None, "2025-10-25T22:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-10-25T23:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-10-25T23:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-10-26T00:00:00Z", true),
        ("01:00:00", "02:00:00", None, "2025-10-26T00:30:00Z", true),
        ("01:00:00", "02:00:00", None, "2025-10-26T00:59:00Z", true),
        ("01:00:00", "02:00:00", None, "2025-10-26T01:00:00Z", true),
        ("01:00:00", "02:00:00", None, "2025-10-26T01:01:00Z", true),
        ("01:00:00", "02:00:00", None, "2025-10-26T01:30:00Z", true),
        ("01:00:00", "02:00:00", None, "2025-10-26T01:59:00Z", true),
        ("01:00:00", "02:00:00", None, "2025-10-26T02:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-10-26T02:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-10-26T03:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-10-26T12:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-10-26T22:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-10-26T23:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-10-26T23:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-10-27T00:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-12-31T22:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-12-31T22:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-12-31T23:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-12-31T23:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2025-12-31T23:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-01-01T00:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-01-01T00:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-01-01T00:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-01-01T01:00:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-01-01T01:30:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-01-01T01:59:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-01-01T02:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-01-01T02:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-01-15T22:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-01-15T22:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-01-15T23:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-01-15T23:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-01-15T23:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-01-16T00:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-01-16T00:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-01-16T00:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-01-16T01:00:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-01-16T01:30:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-01-16T01:59:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-01-16T02:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-01-16T02:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-28T22:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-28T23:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-28T23:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-29T00:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-29T00:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-29T00:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-29T01:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-29T01:01:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-29T01:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-29T01:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-29T02:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-29T02:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-29T03:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-29T12:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-29T22:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-29T23:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-29T23:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-03-30T00:30:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-06-30T22:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-06-30T22:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-06-30T23:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-06-30T23:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-06-30T23:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-07-01T00:00:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-07-01T00:30:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-07-01T00:59:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-07-01T01:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-07-01T01:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-07-01T01:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-07-01T02:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-07-01T02:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-07-15T22:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-07-15T22:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-07-15T23:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-07-15T23:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-07-15T23:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-07-16T00:00:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-07-16T00:30:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-07-16T00:59:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-07-16T01:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-07-16T01:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-07-16T01:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-07-16T02:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-07-16T02:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-10-24T22:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-10-24T23:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-10-24T23:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-10-25T00:00:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-10-25T00:30:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-10-25T00:59:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-10-25T01:00:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-10-25T01:01:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-10-25T01:30:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-10-25T01:59:00Z", true),
        ("01:00:00", "02:00:00", None, "2026-10-25T02:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-10-25T02:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-10-25T03:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-10-25T12:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-10-25T22:59:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-10-25T23:00:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-10-25T23:30:00Z", false),
        ("01:00:00", "02:00:00", None, "2026-10-26T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-29T22:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-29T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-29T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-30T00:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-30T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-30T00:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-30T01:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-30T01:01:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-30T01:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-30T01:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-30T02:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-30T02:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-30T03:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-30T12:00:00Z", true),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-30T22:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-30T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-30T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-03-31T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-25T22:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-25T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-25T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-26T00:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-26T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-26T00:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-26T01:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-26T01:01:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-26T01:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-26T01:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-26T02:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-26T02:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-26T03:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-26T12:00:00Z", true),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-26T22:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-26T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-26T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-10-27T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-12-31T22:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-12-31T22:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-12-31T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-12-31T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2025-12-31T23:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-01T00:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-01T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-01T00:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-01T01:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-01T01:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-01T01:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-01T02:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-01T02:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-15T22:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-15T22:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-15T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-15T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-15T23:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-16T00:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-16T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-16T00:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-16T01:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-16T01:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-16T01:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-16T02:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-01-16T02:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-28T22:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-28T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-28T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-29T00:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-29T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-29T00:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-29T01:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-29T01:01:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-29T01:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-29T01:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-29T02:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-29T02:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-29T03:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-29T12:00:00Z", true),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-29T22:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-29T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-29T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-03-30T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-06-30T22:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-06-30T22:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-06-30T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-06-30T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-06-30T23:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-01T00:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-01T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-01T00:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-01T01:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-01T01:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-01T01:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-01T02:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-01T02:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-15T22:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-15T22:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-15T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-15T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-15T23:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-16T00:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-16T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-16T00:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-16T01:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-16T01:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-16T01:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-16T02:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-07-16T02:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-24T22:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-24T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-24T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-25T00:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-25T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-25T00:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-25T01:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-25T01:01:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-25T01:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-25T01:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-25T02:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-25T02:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-25T03:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-25T12:00:00Z", true),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-25T22:59:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-25T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-25T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("Europe/London"), "2026-10-26T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-29T22:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-29T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-29T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-30T00:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-30T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-30T00:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-30T01:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-30T01:01:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-30T01:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-30T01:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-30T02:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-30T02:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-30T03:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-30T12:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-30T22:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-30T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-30T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-03-31T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-25T22:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-25T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-25T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-26T00:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-26T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-26T00:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-26T01:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-26T01:01:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-26T01:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-26T01:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-26T02:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-26T02:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-26T03:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-26T12:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-26T22:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-26T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-26T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-10-27T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-12-31T22:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-12-31T22:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-12-31T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-12-31T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2025-12-31T23:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-01T00:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-01T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-01T00:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-01T01:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-01T01:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-01T01:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-01T02:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-01T02:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-15T22:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-15T22:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-15T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-15T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-15T23:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-16T00:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-16T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-16T00:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-16T01:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-16T01:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-16T01:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-16T02:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-01-16T02:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-28T22:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-28T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-28T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-29T00:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-29T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-29T00:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-29T01:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-29T01:01:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-29T01:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-29T01:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-29T02:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-29T02:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-29T03:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-29T12:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-29T22:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-29T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-29T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-03-30T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-06-30T22:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-06-30T22:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-06-30T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-06-30T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-06-30T23:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-01T00:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-01T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-01T00:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-01T01:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-01T01:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-01T01:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-01T02:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-01T02:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-15T22:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-15T22:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-15T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-15T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-15T23:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-16T00:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-16T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-16T00:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-16T01:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-16T01:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-16T01:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-16T02:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-07-16T02:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-24T22:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-24T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-24T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-25T00:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-25T00:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-25T00:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-25T01:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-25T01:01:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-25T01:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-25T01:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-25T02:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-25T02:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-25T03:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-25T12:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-25T22:59:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-25T23:00:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-25T23:30:00Z", false),
        ("09:00:00", "17:00:00", Some("America/New_York"), "2026-10-26T00:30:00Z", false),
    ];

    #[test]
    fn quiet_hours_match_the_table() {
        for &(start, end, zone, at, inside) in CASES {
            let window = QuietHours {
                start: Some(start.parse().unwrap()),
                end: Some(end.parse().unwrap()),
                timezone: zone.map(str::to_owned),
                snoozed_until: None,
            };
            let expected = if inside { Quiet::Hours } else { Quiet::No };
            assert_eq!(
                quiet_at(&window, at.parse().unwrap()),
                expected,
                "{start}-{end} in {zone:?} at {at}"
            );
        }
    }
}
