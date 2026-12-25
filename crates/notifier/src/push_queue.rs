//! Bounded worker pool for Web Push sends (Repeater Signal M2 / services
//! review SVC-02).
//!
//! # Why
//!
//! Every send used to run inline in `main`'s single `select!` loop. A
//! timed-out attempt is no longer retried and a user's subscriptions are
//! sent concurrently, but a user who triggered many notifications still
//! cost up to `PUSH_SEND_TIMEOUT` (15 s) per notification, one after
//! another, and that blocked all four cycles for every other user. Now the
//! cycles only DECIDE; they hand each notification to [`PushQueue::enqueue`],
//! which never blocks and never awaits, and a fixed pool of workers sends.
//!
//! # Shape
//!
//! * A bounded queue (`push_queue_capacity` jobs) drained by a fixed number
//!   of workers (`push_workers`).
//! * A per-user in-flight cap (`push_per_user_in_flight`): at most that many
//!   of one user's jobs are being sent at once, however many they have
//!   queued, so one user (say, with 20 tarpit endpoints and many pinned
//!   lines) can hold at most that many workers. The rest of their jobs wait
//!   in a per-user FIFO while other users' jobs are dispatched round-robin.
//! * A per-user queued cap (`push_per_user_queued`) so one user can't fill
//!   the shared queue either.
//! * One job = one notification to one user = a concurrent fan-out to all
//!   of that user's subscriptions, each bounded by `SUBSCRIPTION_BUDGET` on
//!   top of `send.rs`'s own per-attempt timeout.
//!
//! # When the queue is full: drop, with a metric
//!
//! [`PushQueue::enqueue`] returns [`EnqueueOutcome::Dropped`] and
//! increments `distant_signal_notifier_push_dropped_total{reason}` (see
//! "The dropped-send metric" below for every reason). Nothing
//! is written for a dropped job, so it is exactly as if the send had failed
//! transiently: the notification is re-decided if and when its source row
//! is polled again (see "Delivery semantics"). Deferring instead (an
//! unbounded overflow list, or blocking the loop) would reintroduce the
//! unbounded memory or the stalled loop this module exists to remove.
//!
//! # Delivery semantics (DB2-25 made explicit)
//!
//! 1. **The "notification sent" bookkeeping (`*_notification_state`) is
//!    written only by a worker, only after the job was delivered**: at least
//!    one subscription answered with success, or the user has no
//!    subscriptions at all (unchanged from before: that counts as handled,
//!    so a later subscription doesn't get a backlog of stale pushes). A
//!    queued, in-flight, dropped or failed job never writes it.
//! 2. **Cursors advance independently of delivery**, exactly as before this
//!    module existed (`queries::advance_cursor_with_grace`). Line and train
//!    rows are re-read for the cursor's grace window (about two cycles)
//!    after they first appear; a notification whose job fails (or is
//!    dropped) during that window is re-decided and re-enqueued, one that
//!    fails after it is lost. That is the DB2-25 behaviour, now deliberate
//!    and tested: at-most-once-ish, bounded retries, no outbox (an outbox
//!    table needs a migration, out of scope here). The skip-check and
//!    unmatched-leg cycles are full polls, not cursors, so theirs are
//!    re-decided on every cycle until one is delivered.
//! 3. **No double send from re-reads.** While a job is queued or in flight
//!    its state row is not written yet, so a grace-window re-read decides
//!    `NotifyNow` again. Jobs are keyed by (user, target) -- a line, a
//!    tracked train, a journey leg's skip or unmatched notice -- and an
//!    enqueue whose key AND recorded state match a queued or in-flight job
//!    is [`EnqueueOutcome::Duplicate`] and does nothing.
//! 4. **Latest wins for a changed state.** An enqueue for the same key but a
//!    DIFFERENT state (the line moved on again, the delay changed) replaces
//!    the queued job, or is parked behind the in-flight one and sent after
//!    it, never concurrently with it, so the state rows are written in
//!    decision order. Both share a notification `tag`, so on the device the
//!    newer one replaces the older.
//! 5. **No re-sending forever.** Besides the grace window above, an endpoint
//!    that times out `push_prune_after_timeouts` times with no successful
//!    delivery in between is deleted, like a 404/410 one already is
//!    (SVC-02). A 401 deletes only if the same push service last accepted a
//!    push for another subscription, from this process and since the last
//!    401 there (`push_service::AcceptedOrigins`); otherwise the
//!    subscription is kept, and each such refusal is counted in
//!    `notifier_push_refused_unpruned_total` (refusals, not subscriptions:
//!    one is refused again every time its notification is re-decided). A
//!    user left with no subscriptions is then "handled" and their state row
//!    is written, which stops the full-poll cycles
//!    re-deciding. The timeout counts live in memory (no migration) and
//!    reset on restart, so a tarpit gets at most that many more strikes per
//!    restart.
//! 6. **A failed bookkeeping write after a successful send** is retried a
//!    few times in the worker. If it still fails, a grace-window re-read may
//!    send the notification again (the other half of DB2-25).
//!
//! **The guarantee is at-most-once, by decision** (open-findings triage
//! DQ9, 2026-09-27): no outbox and no pending-send marker. With only a few
//! subscriptions a lost push is cheaper than the machinery to prevent it;
//! revisit (a `last_attempted_at` marker re-decided until it expires) if
//! push volume grows. What is lost is counted instead.
//!
//! # The dropped-send metric
//!
//! `distant_signal_notifier_push_dropped_total{reason}` counts every decided
//! notification that ended without being delivered, and so may never be:
//!
//! * `queue_full`, `user_queue_full`, `shutting_down`: refused at enqueue.
//! * `abandoned_on_shutdown`: still queued or in flight when the shutdown
//!   grace ran out.
//! * `send_failed`: sent, but no subscription accepted it (all timed out,
//!   ended with an unknown outcome or failed transiently).
//! * `error`: the job could not run (loading subscriptions failed, or it
//!   panicked).
//!
//! A cursor-fed notification counted here is re-decided if its source row
//! is re-read inside the grace window, so one count is not always one lost
//! push; a steady rate is. The chart's `DistantSignalNotifierPushDropped`
//! alert fires on it. Every reason is registered at 0 when the queue
//! starts, so `increase()` sees the first drop.
//!
//! # Shutdown
//!
//! [`PushQueue::shutdown`] stops accepting jobs, lets the workers drain what
//! is queued for up to `push_shutdown_grace_secs`, then aborts whatever is
//! left. Abandoned jobs are counted (`reason="abandoned_on_shutdown"`) and
//! behave like dropped ones.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use futures_util::FutureExt;
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::push_service::{self, AcceptedOrigins};
use crate::queries::{self, PushSubscriptionRow};
use crate::send::{NotificationPayload, PushClass, Pusher, SendOutcome, Ttl, Urgency};
use crate::webhook::{WebhookDestination, WebhookEvent, WebhookOutcome};

/// Upper bound on one subscription's share of a job, on top of `send.rs`'s
/// own `PUSH_SEND_TIMEOUT` per attempt: it also covers the L9 send-time DNS
/// re-validation (`lookup_host` has no timeout of its own, SVC-03) and the
/// two retries a fast-failing (5xx) endpoint still gets. Reported as
/// [`SendOutcome::TimedOut`].
const SUBSCRIPTION_BUDGET: Duration = Duration::from_secs(30);

/// Attempts at the bookkeeping write after a delivered job (point 6 of the
/// module doc).
const BOOKKEEPING_ATTEMPTS: u32 = 3;

/// What a delivered job records -- and so also what identifies it: the
/// variant plus its id is the target, the whole value is the state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Delivered {
    /// `line_notification_state` at this rank.
    Line { line_id: String, rank: u8 },
    /// `train_notification_state` at this status and delay.
    Train {
        tracked_train_id: i64,
        status: String,
        delay_minutes: Option<i32>,
        /// A cancellation push sent without its reason: its delivery opens
        /// the window for one follow-up (`cancel_reason`); any other push
        /// closes it.
        awaiting_reason: bool,
    },
    /// `journey_leg_notification_state.last_notified_skipped = TRUE`.
    SkippedStop { journey_leg_id: i64 },
    /// `journey_leg_notification_state.last_notified_unmatched = TRUE`.
    Unmatched { journey_leg_id: i64 },
    /// `delegated_grants.push_notified_at`: the "an app was connected"
    /// notice (delegated-access spec 2026-10-14 §5.3).
    GrantCreated { grant_id: i64 },
    /// `personal_api_tokens.push_notified_at`: the "a personal API token
    /// was created" notice (docs/specs/personal-api-tokens.md).
    TokenCreated { token_id: i64 },
    /// `journey_breaks.notified_at`/`notified_severity`: an auto-suggest
    /// notice (mid-journey changes spec 2026-10-22 §6.3). With a trigger
    /// train, also its `train_notification_state` at the equivalent rank,
    /// so the train's own push stays quiet: one push per user per train.
    JourneyBreak {
        break_id: i64,
        severity: i16,
        trigger: Option<TriggerTrainState>,
    },
    /// `regular_journey_push_state`: a regular journey's leave-by reminder
    /// (regular journeys design §5.3) for leg `leg_id`, naming `leave_by`.
    /// `moved` when it replaces an earlier one. With a trigger train (the
    /// text names its delay at or over the user's threshold), also that
    /// train's `train_notification_state`, so the leave-by is the train's
    /// push: one push per user per train.
    LeaveBy {
        journey_id: i64,
        leg_id: i64,
        leave_by: DateTime<Utc>,
        moved: bool,
        /// The most `TTL` it is sent with (`LEAVE_REMINDERS_TTL_SECS`).
        ttl_cap_secs: u32,
        trigger: Option<TriggerTrainState>,
    },
    /// `regular_journey_summaries`: the morning summary for London day
    /// `service_date`, sent before its first leave-by `first_leave_by`.
    MorningSummary {
        service_date: chrono::NaiveDate,
        first_leave_by: DateTime<Utc>,
    },
}

/// How long after its leave-by a leave-by reminder is still worth
/// delivering: the decision refuses to send one later than this
/// (`decision::decide_leave_reminder`), and the push service keeps it no
/// longer either.
pub(crate) const LEAVE_BY_GRACE: chrono::Duration = chrono::Duration::minutes(5);

/// The `TTL` of the account security notices (a new delegated grant or
/// personal API token, see [`Delivered::push_class`]): 28 days, the most
/// push services keep a push. They tell the user of access they did not
/// give, so a phone that was offline for days must still show them; the
/// configured `PUSH_TTL_SECS` is for train and line pushes that go stale.
pub(crate) const SECURITY_NOTICE_TTL_SECS: u32 = 2_419_200;

/// The trigger train's state a break notice records for it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TriggerTrainState {
    pub tracked_train_id: i64,
    pub status: String,
    pub delay_minutes: Option<i32>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Target {
    Line(String),
    Train(i64),
    SkippedStop(i64),
    Unmatched(i64),
    GrantCreated(i64),
    TokenCreated(i64),
    JourneyBreak(i64),
    LeaveBy(i64),
    MorningSummary(chrono::NaiveDate),
}

impl Delivered {
    fn target(&self) -> Target {
        match self {
            Delivered::Line { line_id, .. } => Target::Line(line_id.clone()),
            Delivered::Train {
                tracked_train_id, ..
            } => Target::Train(*tracked_train_id),
            Delivered::SkippedStop { journey_leg_id } => Target::SkippedStop(*journey_leg_id),
            Delivered::Unmatched { journey_leg_id } => Target::Unmatched(*journey_leg_id),
            Delivered::GrantCreated { grant_id } => Target::GrantCreated(*grant_id),
            Delivered::TokenCreated { token_id } => Target::TokenCreated(*token_id),
            Delivered::JourneyBreak { break_id, .. } => Target::JourneyBreak(*break_id),
            Delivered::LeaveBy { journey_id, .. } => Target::LeaveBy(*journey_id),
            Delivered::MorningSummary { service_date, .. } => Target::MorningSummary(*service_date),
        }
    }

    /// How this push is sent: its `Urgency` header (RFC 8030 §5.3), how
    /// hard the push service and the device should try to wake for it, and
    /// its `TTL` (§5.2), how long the push service keeps it for a device
    /// that is offline.
    ///
    /// | Push | Urgency | TTL | Why |
    /// |---|---|---|---|
    /// | Train delay, cancellation and its reason (`Train`) | `high` | `PUSH_TTL_SECS` | the user may need to act before they reach the station |
    /// | Skipped stop (`SkippedStop`) | `high` | `PUSH_TTL_SECS` | the train no longer stops where they are going |
    /// | Journey break notice (`JourneyBreak`) | `high` | `PUSH_TTL_SECS` | their journey no longer works as planned |
    /// | Line status (`Line`) | `normal` | `PUSH_TTL_SECS` | worth knowing, not tied to a train they are on |
    /// | Recurring journey attention and pick-a-train reminder (`Unmatched`) | `normal` | `PUSH_TTL_SECS` | a prompt to plan, not a disruption |
    /// | App connected, API token created (`GrantCreated`, `TokenCreated`) | `normal` | [`SECURITY_NOTICE_TTL_SECS`] (28 days) | account notices: not urgent in the minute, but the user must see them however late |
    /// | Leave-by reminder (`LeaveBy`) | `high` | until 5 minutes past the leave-by, at most `LEAVE_REMINDERS_TTL_SECS` (900) | a late leave-by is worse than none, and a moved one replaces a stored one |
    /// | Morning summary (`MorningSummary`) | `normal` | until the day's first leave-by, at most an hour | a heads-up, useless once it is time to go |
    ///
    /// `high` lets an Android phone in Doze be woken at once; `normal` may
    /// wait for its next maintenance window. Nothing is sent `low` or
    /// `very-low`, so nothing depends on the device being on charge or Wi-Fi.
    /// `PUSH_TTL_SECS` is 1 hour by default: past that a train or line push
    /// is more likely wrong than useful. Every class sends its tag as its
    /// `Topic`, so a push service holding one replaces it with a newer one
    /// of the same tag, as the device would (`send::DeliveryOptions`).
    pub(crate) fn push_class(&self) -> PushClass {
        match self {
            Delivered::Train { .. }
            | Delivered::SkippedStop { .. }
            | Delivered::JourneyBreak { .. } => PushClass {
                urgency: Urgency::High,
                ttl: Ttl::Configured,
            },
            Delivered::Line { .. } | Delivered::Unmatched { .. } => PushClass {
                urgency: Urgency::Normal,
                ttl: Ttl::Configured,
            },
            Delivered::LeaveBy {
                leave_by,
                ttl_cap_secs,
                ..
            } => PushClass {
                urgency: Urgency::High,
                ttl: Ttl::Until {
                    deadline: *leave_by + LEAVE_BY_GRACE,
                    max_secs: *ttl_cap_secs,
                },
            },
            Delivered::MorningSummary { first_leave_by, .. } => PushClass {
                urgency: Urgency::Normal,
                ttl: Ttl::Until {
                    deadline: *first_leave_by,
                    max_secs: 3600,
                },
            },
            Delivered::GrantCreated { .. } | Delivered::TokenCreated { .. } => PushClass {
                urgency: Urgency::Normal,
                ttl: Ttl::Fixed(SECURITY_NOTICE_TTL_SECS),
            },
        }
    }

    /// The tracked train whose push this is: a break notice's, or a
    /// leave-by's that names the train's delay.
    fn owned_train(&self) -> Option<i64> {
        match self {
            Delivered::JourneyBreak {
                trigger: Some(trigger),
                ..
            }
            | Delivered::LeaveBy {
                trigger: Some(trigger),
                ..
            } => Some(trigger.tracked_train_id),
            _ => None,
        }
    }
}

/// One notification for one user.
#[derive(Debug)]
pub(crate) struct PushJob {
    pub user_id: String,
    pub payload: NotificationPayload,
    pub delivered: Delivered,
    /// The cycle's `now` when it decided to notify; written as
    /// `last_notified_at` so cooldowns are measured from the decision, as
    /// they were when sends were synchronous.
    pub decided_at: DateTime<Utc>,
}

type JobKey = (String, Target);

impl PushJob {
    fn key(&self) -> JobKey {
        (self.user_id.clone(), self.delivered.target())
    }
}

/// What [`PushQueue::enqueue`] did with a job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EnqueueOutcome {
    /// Accepted; a worker will send it.
    Queued,
    /// The same notification is already queued or in flight; nothing done.
    Duplicate,
    /// Replaced a queued (not yet started) job for the same target.
    Superseded,
    /// Not accepted; nothing will be sent or recorded for it.
    Dropped(DropReason),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DropReason {
    QueueFull,
    UserQueueFull,
    ShuttingDown,
}

impl DropReason {
    fn label(self) -> &'static str {
        match self {
            DropReason::QueueFull => "queue_full",
            DropReason::UserQueueFull => "user_queue_full",
            DropReason::ShuttingDown => "shutting_down",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct PushQueueConfig {
    pub workers: usize,
    pub capacity: usize,
    pub per_user_in_flight: usize,
    pub per_user_queued: usize,
    pub prune_after_timeouts: u32,
}

/// The side effects a worker needs, abstracted so the scheduling, caps and
/// pruning can be tested without a database. [`PgBackend`] is production.
pub(crate) trait PushBackend: Send + Sync + 'static {
    fn subscriptions(
        &self,
        user_id: &str,
    ) -> impl Future<Output = anyhow::Result<Vec<PushSubscriptionRow>>> + Send;
    fn send(
        &self,
        subscription: &PushSubscriptionRow,
        payload: &NotificationPayload,
        class: PushClass,
    ) -> impl Future<Output = SendOutcome> + Send;
    fn delete_subscription(&self, id: i64) -> impl Future<Output = anyhow::Result<()>> + Send;
    /// Stamps a subscription that a push was just delivered to (the device
    /// list's "last used", DS-153). Best effort; a no-op by default.
    fn mark_pushed(&self, _id: i64) -> impl Future<Output = anyhow::Result<()>> + Send {
        async { Ok(()) }
    }
    fn record_delivered(
        &self,
        user_id: &str,
        delivered: &Delivered,
        at: DateTime<Utc>,
    ) -> impl Future<Output = anyhow::Result<()>> + Send;
    /// The user's enabled webhook destinations (DS-415). None by default,
    /// and none when webhooks are switched off.
    fn webhooks(
        &self,
        _user_id: &str,
    ) -> impl Future<Output = anyhow::Result<Vec<WebhookDestination>>> + Send {
        async { Ok(Vec::new()) }
    }
    /// Delivers one notification to one webhook destination, bounded and
    /// retried by the sender, and records the outcome against it.
    fn send_webhook(
        &self,
        _destination: &WebhookDestination,
        _event: &WebhookEvent,
    ) -> impl Future<Output = WebhookOutcome> + Send {
        async {
            WebhookOutcome::Failed("Sending to destinations isn't available right now.".into())
        }
    }
}

/// What the webhook channel needs beyond the database: the sender and the
/// failure count that turns a destination off.
pub(crate) struct WebhookDelivery {
    pub sender: crate::webhook::WebhookSender,
    pub disable_after_failures: i32,
    /// Decrypts the destinations' stored secrets.
    pub keys: ds_runtime::secret_box::KeyRing,
}

/// Production backend: Postgres for subscriptions and bookkeeping, and
/// [`Pusher`] (the L9 public-only reqwest client) for the sends.
pub(crate) struct PgBackend {
    pool: sqlx::PgPool,
    pusher: Pusher,
    webhooks: Option<WebhookDelivery>,
}

impl PgBackend {
    pub(crate) fn new(pool: sqlx::PgPool, pusher: Pusher) -> Self {
        Self {
            pool,
            pusher,
            webhooks: None,
        }
    }

    /// Switches the webhook channel on (`WEBHOOKS_ENABLED`).
    pub(crate) fn with_webhooks(mut self, webhooks: Option<WebhookDelivery>) -> Self {
        self.webhooks = webhooks;
        self
    }
}

impl PushBackend for PgBackend {
    async fn subscriptions(&self, user_id: &str) -> anyhow::Result<Vec<PushSubscriptionRow>> {
        queries::push_subscriptions_for_user(&self.pool, user_id).await
    }

    async fn send(
        &self,
        subscription: &PushSubscriptionRow,
        payload: &NotificationPayload,
        class: PushClass,
    ) -> SendOutcome {
        self.pusher.send(subscription, payload, class).await
    }

    async fn delete_subscription(&self, id: i64) -> anyhow::Result<()> {
        queries::delete_push_subscription(&self.pool, id).await
    }

    async fn webhooks(&self, user_id: &str) -> anyhow::Result<Vec<WebhookDestination>> {
        let Some(delivery) = &self.webhooks else {
            return Ok(Vec::new());
        };
        queries::webhook_destinations_for_user(&self.pool, user_id, &delivery.keys).await
    }

    async fn send_webhook(
        &self,
        destination: &WebhookDestination,
        event: &WebhookEvent,
    ) -> WebhookOutcome {
        let Some(delivery) = &self.webhooks else {
            return WebhookOutcome::Failed(
                "Sending to destinations isn't available right now.".into(),
            );
        };
        let outcome = delivery.sender.send(destination, event).await;
        let failure = match &outcome {
            WebhookOutcome::Delivered => None,
            WebhookOutcome::Failed(reason) => Some(reason.as_str()),
        };
        if let Err(err) = queries::record_webhook_result(
            &self.pool,
            destination.id,
            failure,
            delivery.disable_after_failures,
        )
        .await
        {
            tracing::warn!(
                error = format!("{err:#}"),
                webhook_id = destination.id,
                "could not record a webhook result"
            );
        }
        outcome
    }

    async fn mark_pushed(&self, id: i64) -> anyhow::Result<()> {
        queries::mark_push_subscription_pushed(&self.pool, id).await
    }

    async fn record_delivered(
        &self,
        user_id: &str,
        delivered: &Delivered,
        at: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        match delivered {
            Delivered::Line { line_id, rank } => {
                queries::upsert_line_notification_state(&self.pool, user_id, line_id, *rank, at)
                    .await
            }
            Delivered::Train {
                tracked_train_id,
                status,
                delay_minutes,
                awaiting_reason,
            } => {
                queries::upsert_train_notification_state(
                    &self.pool,
                    user_id,
                    *tracked_train_id,
                    status,
                    *delay_minutes,
                    at,
                    awaiting_reason.then(|| at + crate::cancel_reason::FOLLOWUP_WINDOW),
                )
                .await
            }
            Delivered::SkippedStop { journey_leg_id } => {
                queries::upsert_skip_notification_state(
                    &self.pool,
                    user_id,
                    *journey_leg_id,
                    true,
                    at,
                )
                .await
            }
            Delivered::Unmatched { journey_leg_id } => {
                queries::upsert_unmatched_notification_state(
                    &self.pool,
                    user_id,
                    *journey_leg_id,
                    at,
                )
                .await
            }
            Delivered::GrantCreated { grant_id } => {
                queries::mark_grant_notified(&self.pool, *grant_id, at).await
            }
            Delivered::TokenCreated { token_id } => {
                queries::mark_token_notified(&self.pool, *token_id, at).await
            }
            Delivered::JourneyBreak {
                break_id,
                severity,
                trigger,
            } => {
                if let Some(trigger) = trigger {
                    queries::upsert_train_notification_state(
                        &self.pool,
                        user_id,
                        trigger.tracked_train_id,
                        &trigger.status,
                        trigger.delay_minutes,
                        at,
                        // The notice is the train's push; it is never
                        // replaced by a plain reason follow-up.
                        None,
                    )
                    .await?;
                }
                crate::break_notices::record_notified(&self.pool, *break_id, *severity, at).await
            }
            Delivered::LeaveBy {
                journey_id,
                leg_id,
                leave_by,
                trigger,
                ..
            } => {
                crate::leave_reminder::record_leave_by(
                    &self.pool,
                    user_id,
                    (*journey_id, *leg_id, *leave_by),
                    trigger.as_ref(),
                    at,
                )
                .await
            }
            Delivered::MorningSummary { service_date, .. } => {
                crate::leave_reminder::record_summary(&self.pool, user_id, *service_date, at).await
            }
        }
    }
}

enum Slot {
    Queued(PushJob),
    InFlight {
        delivered: Delivered,
        /// A newer job for the same key, sent once this one finishes.
        next: Option<PushJob>,
    },
}

#[derive(Default)]
struct UserQueue {
    /// Keys whose slot is `Queued`, in arrival order.
    ready: VecDeque<JobKey>,
    /// Jobs counted against `per_user_queued`: `ready` plus parked `next`s.
    queued: usize,
    in_flight: usize,
    in_runnable: bool,
}

#[derive(Default)]
struct State {
    closed: bool,
    slots: HashMap<JobKey, Slot>,
    users: HashMap<String, UserQueue>,
    /// Users with a ready job and room under the in-flight cap, served
    /// round-robin.
    runnable: VecDeque<String>,
    queued: usize,
    in_flight: usize,
    /// The most jobs any one user has had in flight at once, per user: lets
    /// tests prove the per-user cap held over a whole run without sampling.
    #[cfg(test)]
    peak_user_in_flight: HashMap<String, usize>,
}

struct Shared<B> {
    backend: B,
    config: PushQueueConfig,
    state: Mutex<State>,
    /// Wakes idle workers when a job becomes runnable (or on close).
    work: Notify,
    /// Wakes `wait_idle` callers.
    idle: Notify,
    /// Consecutive timeouts per subscription id since its last success.
    timeouts: Mutex<HashMap<i64, u32>>,
    /// The push services a 401 may delete a subscription at.
    accepted: AcceptedOrigins,
}

pub(crate) struct PushQueue<B: PushBackend> {
    shared: Arc<Shared<B>>,
    workers: Vec<JoinHandle<()>>,
}

/// What [`PushQueue::shutdown`] left behind.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ShutdownReport {
    pub drained: bool,
    pub abandoned: usize,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // A panic while holding the lock can only come from a bug in this
    // module's bookkeeping; the counters are still the best information
    // there is, so keep going rather than poisoning every later send.
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn metric(suffix: &str) -> String {
    ds_runtime::metrics::metric_name(suffix)
}

impl<B: PushBackend> PushQueue<B> {
    /// Starts `config.workers` worker tasks on the current runtime.
    pub(crate) fn start(backend: B, config: PushQueueConfig) -> Self {
        let shared = Arc::new(Shared {
            backend,
            config,
            state: Mutex::new(State::default()),
            work: Notify::new(),
            idle: Notify::new(),
            timeouts: Mutex::new(HashMap::new()),
            accepted: AcceptedOrigins::default(),
        });
        publish_gauges(&lock(&shared.state));
        for reason in DROPPED_REASONS {
            metrics::counter!(metric("notifier_push_dropped_total"), "reason" => *reason)
                .increment(0);
        }
        metrics::counter!(metric("notifier_push_send_total"), "outcome" => SendOutcome::Sent.label())
            .increment(0);
        push_service::register_metrics();
        let workers = (0..config.workers.max(1))
            .map(|_| tokio::spawn(worker(Arc::clone(&shared))))
            .collect();
        Self { shared, workers }
    }

    /// Hands a notification to the workers. Never blocks and never awaits:
    /// safe to call from the main loop whatever the push endpoints are
    /// doing. See the module doc for what each outcome means.
    pub(crate) fn enqueue(&self, job: PushJob) -> EnqueueOutcome {
        let outcome = self.enqueue_inner(job);
        match outcome {
            EnqueueOutcome::Dropped(reason) => {
                tracing::warn!(
                    reason = reason.label(),
                    "push queue refused a notification; it is not sent and not recorded, so it \
                     is re-decided only if its source row is polled again"
                );
                metrics::counter!(metric("notifier_push_dropped_total"), "reason" => reason.label())
                    .increment(1);
            }
            EnqueueOutcome::Queued => {
                metrics::counter!(metric("notifier_push_enqueue_total"), "result" => "queued")
                    .increment(1);
            }
            EnqueueOutcome::Duplicate => {
                metrics::counter!(metric("notifier_push_enqueue_total"), "result" => "duplicate")
                    .increment(1);
            }
            EnqueueOutcome::Superseded => {
                metrics::counter!(metric("notifier_push_enqueue_total"), "result" => "superseded")
                    .increment(1);
            }
        }
        outcome
    }

    #[expect(
        clippy::expect_used,
        reason = "the invariant is established just above; the expect message names it"
    )]
    fn enqueue_inner(&self, job: PushJob) -> EnqueueOutcome {
        let config = self.shared.config;
        let key = job.key();
        let mut st = lock(&self.shared.state);
        if st.closed {
            return EnqueueOutcome::Dropped(DropReason::ShuttingDown);
        }
        let full = |st: &State, user_id: &str| {
            if st.queued >= config.capacity {
                Some(DropReason::QueueFull)
            } else if st.users.get(user_id).map_or(0, |u| u.queued) >= config.per_user_queued {
                Some(DropReason::UserQueueFull)
            } else {
                None
            }
        };

        // One push per user per train (mid-journey changes spec §6.3,
        // regular journeys §5.3): a break notice or a leave-by naming a
        // train's delay replaces that train's queued plain push, and a
        // plain push for a train whose break notice or leave-by is queued
        // or in flight adds nothing.
        if let Some(train) = job.delivered.owned_train() {
            drop_queued_train_push(&mut st, &job.user_id, train);
        }
        if let Delivered::Train {
            tracked_train_id, ..
        } = &job.delivered
            && st.slots.iter().any(|((user, _), slot)| {
                *user == job.user_id
                    && match slot {
                        Slot::Queued(queued) => {
                            queued.delivered.owned_train() == Some(*tracked_train_id)
                        }
                        Slot::InFlight { delivered, next } => {
                            delivered.owned_train() == Some(*tracked_train_id)
                                || next.as_ref().is_some_and(|parked| {
                                    parked.delivered.owned_train() == Some(*tracked_train_id)
                                })
                        }
                    }
            })
        {
            return EnqueueOutcome::Duplicate;
        }

        match st.slots.get_mut(&key) {
            Some(Slot::Queued(existing)) => {
                if existing.delivered == job.delivered {
                    return EnqueueOutcome::Duplicate;
                }
                *existing = job;
                return EnqueueOutcome::Superseded;
            }
            Some(Slot::InFlight {
                next: Some(parked), ..
            }) => {
                if parked.delivered == job.delivered {
                    return EnqueueOutcome::Duplicate;
                }
                // A newer state while an older one is already parked: the
                // parked one hasn't started, so replace it.
                *parked = job;
                return EnqueueOutcome::Superseded;
            }
            Some(Slot::InFlight {
                delivered,
                next: None,
            }) if *delivered == job.delivered => {
                return EnqueueOutcome::Duplicate;
            }
            // Absent, or in flight with a different state: queue it (the
            // latter parked behind the in-flight job, below).
            Some(Slot::InFlight { next: None, .. }) | None => {}
        }

        if let Some(reason) = full(&st, &job.user_id) {
            return EnqueueOutcome::Dropped(reason);
        }
        st.queued += 1;
        let user_id = job.user_id.clone();
        st.users.entry(user_id.clone()).or_default().queued += 1;
        if let Some(Slot::InFlight { next, .. }) = st.slots.get_mut(&key) {
            // Parked: `finish` moves it to the front of the user's
            // queue when the in-flight job for this key completes.
            *next = Some(job);
        } else {
            st.slots.insert(key.clone(), Slot::Queued(job));
            st.users
                .get_mut(&user_id)
                .expect("inserted above")
                .ready
                .push_back(key);
            make_runnable(&mut st, &user_id, config.per_user_in_flight);
            self.shared.work.notify_one();
        }
        publish_gauges(&st);
        EnqueueOutcome::Queued
    }

    /// Jobs waiting (including ones parked behind an in-flight job).
    #[cfg(test)]
    pub(crate) fn depth(&self) -> usize {
        lock(&self.shared.state).queued
    }

    /// Jobs being sent right now.
    #[cfg(test)]
    pub(crate) fn in_flight(&self) -> usize {
        lock(&self.shared.state).in_flight
    }

    /// The most jobs `user_id` has ever had in flight at once.
    #[cfg(test)]
    pub(crate) fn peak_in_flight(&self, user_id: &str) -> usize {
        lock(&self.shared.state)
            .peak_user_in_flight
            .get(user_id)
            .copied()
            .unwrap_or(0)
    }

    /// Resolves once nothing is queued or in flight.
    #[cfg(test)]
    pub(crate) async fn wait_idle(&self) {
        loop {
            let notified = self.shared.idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let st = lock(&self.shared.state);
                if st.queued == 0 && st.in_flight == 0 {
                    return;
                }
            }
            notified.await;
        }
    }

    /// Stops accepting jobs, lets the workers drain the queue for up to
    /// `grace`, then aborts them. See the module doc.
    pub(crate) async fn shutdown(self, grace: Duration) -> ShutdownReport {
        lock(&self.shared.state).closed = true;
        self.shared.work.notify_waiters();
        let abort_handles: Vec<_> = self.workers.iter().map(JoinHandle::abort_handle).collect();
        let drained = tokio::time::timeout(grace, futures_util::future::join_all(self.workers))
            .await
            .is_ok();
        if !drained {
            for handle in abort_handles {
                handle.abort();
            }
        }
        let abandoned = {
            let st = lock(&self.shared.state);
            st.queued + st.in_flight
        };
        if abandoned > 0 {
            metrics::counter!(
                metric("notifier_push_dropped_total"),
                "reason" => "abandoned_on_shutdown"
            )
            .increment(abandoned as u64);
        }
        ShutdownReport { drained, abandoned }
    }
}

/// Removes `user_id`'s queued (not yet started) plain push for tracked
/// train `train`, or one parked behind its in-flight push: a break notice
/// for that train supersedes it.
fn drop_queued_train_push(st: &mut State, user_id: &str, train: i64) {
    let key: JobKey = (user_id.to_string(), Target::Train(train));
    let removed = match st.slots.get_mut(&key) {
        Some(Slot::Queued(_)) => {
            st.slots.remove(&key);
            if let Some(user) = st.users.get_mut(user_id) {
                user.ready.retain(|k| *k != key);
            }
            true
        }
        Some(Slot::InFlight { next, .. }) => next.take().is_some(),
        None => false,
    };
    if removed {
        st.queued -= 1;
        if let Some(user) = st.users.get_mut(user_id) {
            user.queued -= 1;
        }
        metrics::counter!(metric("notifier_push_enqueue_total"), "result" => "superseded")
            .increment(1);
        publish_gauges(st);
    }
}

fn make_runnable(st: &mut State, user_id: &str, per_user_in_flight: usize) {
    let Some(user) = st.users.get_mut(user_id) else {
        return;
    };
    if !user.in_runnable && !user.ready.is_empty() && user.in_flight < per_user_in_flight {
        user.in_runnable = true;
        st.runnable.push_back(user_id.to_string());
    }
}

#[expect(
    clippy::cast_precision_loss,
    reason = "metric gauges take f64, and these counts and timestamps stay far below 2^52"
)]
fn publish_gauges(st: &State) {
    metrics::gauge!(metric("notifier_push_queue_depth")).set(st.queued as f64);
    metrics::gauge!(metric("notifier_push_in_flight")).set(st.in_flight as f64);
}

/// Pops the next job, round-robin across users under their in-flight cap,
/// and marks it in flight.
fn take_next(st: &mut State, per_user_in_flight: usize) -> Option<(JobKey, PushJob)> {
    while let Some(user_id) = st.runnable.pop_front() {
        let Some(user) = st.users.get_mut(&user_id) else {
            continue;
        };
        user.in_runnable = false;
        if user.in_flight >= per_user_in_flight {
            continue;
        }
        let Some(key) = user.ready.pop_front() else {
            continue;
        };
        user.queued -= 1;
        user.in_flight += 1;
        #[cfg(test)]
        {
            let now = user.in_flight;
            let peak = st.peak_user_in_flight.entry(user_id.clone()).or_default();
            *peak = (*peak).max(now);
        }
        st.queued -= 1;
        st.in_flight += 1;
        let job = match st.slots.remove(&key) {
            Some(Slot::Queued(job)) => job,
            other => unreachable!(
                "a key in a user's ready queue always has a Queued slot (found in-flight: {})",
                matches!(other, Some(Slot::InFlight { .. }))
            ),
        };
        st.slots.insert(
            key.clone(),
            Slot::InFlight {
                delivered: job.delivered.clone(),
                next: None,
            },
        );
        make_runnable(st, &user_id, per_user_in_flight);
        publish_gauges(st);
        return Some((key, job));
    }
    None
}

/// Marks `key`'s in-flight job done; a parked successor becomes the next
/// job for that user.
fn finish<B: PushBackend>(shared: &Shared<B>, key: &JobKey) {
    let per_user_in_flight = shared.config.per_user_in_flight;
    let mut st = lock(&shared.state);
    st.in_flight -= 1;
    let user_id = key.0.clone();
    if let Some(user) = st.users.get_mut(&user_id) {
        user.in_flight -= 1;
    }
    if let Some(Slot::InFlight {
        next: Some(next), ..
    }) = st.slots.remove(key)
    {
        st.slots.insert(key.clone(), Slot::Queued(next));
        if let Some(user) = st.users.get_mut(&user_id) {
            user.ready.push_front(key.clone());
        }
    }
    make_runnable(&mut st, &user_id, per_user_in_flight);
    if st
        .users
        .get(&user_id)
        .is_some_and(|u| u.ready.is_empty() && u.queued == 0 && u.in_flight == 0 && !u.in_runnable)
    {
        st.users.remove(&user_id);
    }
    publish_gauges(&st);
    if !st.runnable.is_empty() {
        shared.work.notify_one();
    }
    if st.closed && st.queued == 0 {
        shared.work.notify_waiters();
    }
    if st.queued == 0 && st.in_flight == 0 {
        shared.idle.notify_waiters();
    }
}

async fn worker<B: PushBackend>(shared: Arc<Shared<B>>) {
    loop {
        let notified = shared.work.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let next = {
            let mut st = lock(&shared.state);
            match take_next(&mut st, shared.config.per_user_in_flight) {
                Some(next) => {
                    if !st.runnable.is_empty() {
                        shared.work.notify_one();
                    }
                    Some(next)
                }
                None if st.closed && st.queued == 0 => return,
                None => None,
            }
        };
        let Some((key, job)) = next else {
            notified.await;
            continue;
        };
        // A panic inside one job must not leave its key marked in flight
        // forever (every later enqueue for it would be a "duplicate").
        let result = std::panic::AssertUnwindSafe(run_job(&shared, &job))
            .catch_unwind()
            .await
            .unwrap_or_else(|_| {
                tracing::error!("push job panicked");
                JobResult::Error
            });
        metrics::counter!(metric("notifier_push_job_total"), "result" => result.label())
            .increment(1);
        if let Some(reason) = result.dropped_reason() {
            // DQ9: at-most-once, so an undelivered job is counted as dropped.
            metrics::counter!(metric("notifier_push_dropped_total"), "reason" => reason)
                .increment(1);
        }
        finish(&shared, &key);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum JobResult {
    Delivered,
    NoSubscriptions,
    Failed,
    BookkeepingFailed,
    Error,
}

/// Every `reason` label `notifier_push_dropped_total` can carry; see the
/// module doc.
const DROPPED_REASONS: &[&str] = &[
    "queue_full",
    "user_queue_full",
    "shutting_down",
    "abandoned_on_shutdown",
    "send_failed",
    "error",
];

impl JobResult {
    /// The `notifier_push_dropped_total` reason for a job that ended without
    /// delivering its notification, or `None` if it was delivered (or there
    /// was nobody to deliver to). `BookkeepingFailed` was delivered; its risk
    /// is a duplicate, not a drop.
    fn dropped_reason(self) -> Option<&'static str> {
        match self {
            JobResult::Failed => Some("send_failed"),
            JobResult::Error => Some("error"),
            JobResult::Delivered | JobResult::NoSubscriptions | JobResult::BookkeepingFailed => {
                None
            }
        }
    }

    fn label(self) -> &'static str {
        match self {
            JobResult::Delivered => "delivered",
            JobResult::NoSubscriptions => "no_subscriptions",
            JobResult::Failed => "failed",
            JobResult::BookkeepingFailed => "bookkeeping_failed",
            JobResult::Error => "error",
        }
    }
}

async fn run_job<B: PushBackend>(shared: &Shared<B>, job: &PushJob) -> JobResult {
    let started = Instant::now();
    let result = run_job_inner(shared, job).await;
    metrics::histogram!(metric("notifier_push_job_duration_seconds"))
        .record(started.elapsed().as_secs_f64());
    result
}

#[expect(
    clippy::too_many_lines,
    reason = "long but linear; the push and webhook fan-outs share one result"
)]
async fn run_job_inner<B: PushBackend>(shared: &Shared<B>, job: &PushJob) -> JobResult {
    let backend = &shared.backend;
    let user_id = job.user_id.as_str();
    let subscriptions = match backend.subscriptions(user_id).await {
        Ok(subscriptions) => subscriptions,
        Err(err) => {
            tracing::error!(
                error = format!("{err:#}"),
                "failed to load push subscriptions"
            );
            return JobResult::Error;
        }
    };

    // Webhook destinations (DS-415) are a second channel for the same job.
    // They are sent alongside the push fan-out, and a delivery to any of
    // them counts as the notification being delivered. The sender retries a
    // delivery on its own and turns a dead destination off, so a failed
    // webhook never blocks a push or makes one repeat; only a job nothing
    // at all delivered is Failed, as for a push alone.
    let webhook_event = WebhookEvent::from_job(&job.delivered, &job.payload, job.decided_at);
    let destinations = match (&webhook_event, backend.webhooks(user_id).await) {
        (Some(_), Ok(destinations)) => destinations,
        (Some(_), Err(err)) => {
            tracing::warn!(
                error = format!("{err:#}"),
                "failed to load webhook destinations"
            );
            Vec::new()
        }
        (None, _) => Vec::new(),
    };
    let webhooks_delivered = match &webhook_event {
        Some(event) if !destinations.is_empty() => {
            send_webhooks(backend, &destinations, event).await
        }
        _ => false,
    };

    let result = if subscriptions.is_empty() {
        if destinations.is_empty() {
            JobResult::NoSubscriptions
        } else if webhooks_delivered {
            JobResult::Delivered
        } else {
            return JobResult::Failed;
        }
    } else {
        let class = job.delivered.push_class();
        let outcomes =
            futures_util::future::join_all(subscriptions.iter().map(|subscription| async {
                tokio::time::timeout(
                    SUBSCRIPTION_BUDGET,
                    backend.send(subscription, &job.payload, class),
                )
                .await
                .unwrap_or(SendOutcome::TimedOut)
            }))
            .await;
        // First, so that a 401 is judged with this fan-out's successes
        // whatever order the subscriptions come in.
        for (subscription, outcome) in subscriptions.iter().zip(&outcomes) {
            if *outcome == SendOutcome::Sent {
                shared
                    .accepted
                    .insert(&subscription.endpoint, subscription.id);
            }
        }
        let mut any_sent = false;
        for (subscription, outcome) in subscriptions.iter().zip(outcomes) {
            let label = outcome.label();
            metrics::counter!(metric("notifier_push_send_total"), "outcome" => label).increment(1);
            match outcome {
                SendOutcome::Sent => {
                    any_sent = true;
                    lock(&shared.timeouts).remove(&subscription.id);
                    mark_pushed(backend, subscription.id).await;
                }
                SendOutcome::Expired => {
                    lock(&shared.timeouts).remove(&subscription.id);
                    prune(backend, subscription, "expired").await;
                }
                SendOutcome::Unauthorized
                    if shared
                        .accepted
                        .take(&subscription.endpoint, subscription.id) =>
                {
                    lock(&shared.timeouts).remove(&subscription.id);
                    prune(backend, subscription, "unauthorized").await;
                }
                // Not delivered and not deleted, like a transient failure:
                // re-decided on its next read.
                SendOutcome::Unauthorized => {
                    push_service::count_refused_unpruned(&subscription.endpoint);
                    tracing::warn!(
                        "push service answered 401 and has accepted no push for another \
                         subscription to vouch for deleting this one; keeping it"
                    );
                }
                SendOutcome::TimedOut => {
                    let strikes = {
                        let mut timeouts = lock(&shared.timeouts);
                        let strikes = timeouts.entry(subscription.id).or_insert(0);
                        *strikes += 1;
                        let now = *strikes;
                        if now >= shared.config.prune_after_timeouts {
                            timeouts.remove(&subscription.id);
                        }
                        now
                    };
                    if strikes >= shared.config.prune_after_timeouts {
                        prune(backend, subscription, "timeouts").await;
                    } else {
                        tracing::warn!(
                            service = push_service::service(&subscription.endpoint),
                            strikes,
                            "push send timed out"
                        );
                    }
                }
                // `Unknown` is not a strike towards pruning: the endpoint
                // answered the connection, so it is not a tarpit. Neither
                // is delivered, so the notification is re-decided and
                // resent with the same tag and Topic (`SendOutcome::Unknown`).
                SendOutcome::Unknown | SendOutcome::TransientFailure => {
                    tracing::warn!(
                        service = push_service::service(&subscription.endpoint),
                        outcome = label,
                        "push send not delivered"
                    );
                }
            }
        }
        if !any_sent && !webhooks_delivered {
            return JobResult::Failed;
        }
        JobResult::Delivered
    };

    for attempt in 1..=BOOKKEEPING_ATTEMPTS {
        match backend
            .record_delivered(user_id, &job.delivered, job.decided_at)
            .await
        {
            Ok(()) => return result,
            Err(err) => {
                tracing::error!(
                    error = format!("{err:#}"),
                    attempt,
                    "failed to record a delivered notification"
                );
                if attempt < BOOKKEEPING_ATTEMPTS {
                    tokio::time::sleep(Duration::from_millis(200 * u64::from(attempt))).await;
                }
            }
        }
    }
    JobResult::BookkeepingFailed
}

/// Sends `event` to every destination at once, each bounded by
/// [`SUBSCRIPTION_BUDGET`]; whether any was accepted.
async fn send_webhooks<B: PushBackend>(
    backend: &B,
    destinations: &[WebhookDestination],
    event: &WebhookEvent,
) -> bool {
    let outcomes = futures_util::future::join_all(destinations.iter().map(|destination| async {
        tokio::time::timeout(
            SUBSCRIPTION_BUDGET,
            backend.send_webhook(destination, event),
        )
        .await
        .unwrap_or_else(|_| WebhookOutcome::Failed("The destination didn't answer in time.".into()))
    }))
    .await;
    let mut any = false;
    for (destination, outcome) in destinations.iter().zip(outcomes) {
        let label = match &outcome {
            WebhookOutcome::Delivered => {
                any = true;
                "delivered"
            }
            WebhookOutcome::Failed(_) => {
                tracing::warn!(webhook_id = destination.id, "webhook not delivered");
                "failed"
            }
        };
        metrics::counter!(metric("notifier_webhook_send_total"), "outcome" => label).increment(1);
    }
    any
}

/// [`PushBackend::mark_pushed`], logging a failure: it only feeds the
/// device list.
async fn mark_pushed<B: PushBackend>(backend: &B, subscription_id: i64) {
    if let Err(err) = backend.mark_pushed(subscription_id).await {
        tracing::warn!(
            error = format!("{err:#}"),
            "could not stamp the subscription's last push"
        );
    }
}

async fn prune<B: PushBackend>(
    backend: &B,
    subscription: &PushSubscriptionRow,
    reason: &'static str,
) {
    match backend.delete_subscription(subscription.id).await {
        Ok(()) => {
            tracing::info!(reason, "pruned push subscription");
            push_service::count_pruned(&subscription.endpoint, reason);
        }
        Err(err) => {
            tracing::error!(
                error = format!("{err:#}"),
                "failed to prune push subscription"
            );
        }
    }
}

#[cfg(test)]
#[expect(
    clippy::cast_possible_wrap,
    reason = "test code: casts of small known test values"
)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::send::tests::{TEST_AUTH, TEST_P256DH};

    /// In-memory subscriptions and bookkeeping; sends go either through the
    /// real [`Pusher`] (to a local wiremock server), through a gate the
    /// test opens by hand (`gate://` endpoints), or through a per-id script.
    struct FakeBackend {
        pusher: Pusher,
        subscriptions: Mutex<HashMap<String, Vec<PushSubscriptionRow>>>,
        deleted: Mutex<Vec<i64>>,
        recorded: Mutex<Vec<(String, Delivered)>>,
        gate: Arc<tokio::sync::Semaphore>,
        /// Sends that have reached a `gate://` endpoint (hung or released).
        gated: AtomicUsize,
        scripted: Mutex<HashMap<i64, VecDeque<SendOutcome>>>,
        /// The class of every send, by subscription id.
        classes: Mutex<Vec<(i64, PushClass)>>,
        /// Webhook destinations by user, and every event sent to one
        /// (destination id, event name); a destination answers `Failed`
        /// when its id is in `failing_webhooks`.
        webhooks: Mutex<HashMap<String, Vec<WebhookDestination>>>,
        webhook_sent: Mutex<Vec<(i64, &'static str)>>,
        failing_webhooks: Mutex<Vec<i64>>,
        /// What the next deletion fails with.
        delete_error: Mutex<Option<anyhow::Error>>,
    }

    impl FakeBackend {
        fn new(per_attempt_timeout: Duration) -> Self {
            Self {
                pusher: Pusher::for_local_tests(per_attempt_timeout),
                subscriptions: Mutex::new(HashMap::new()),
                deleted: Mutex::new(Vec::new()),
                recorded: Mutex::new(Vec::new()),
                gate: Arc::new(tokio::sync::Semaphore::new(0)),
                gated: AtomicUsize::new(0),
                scripted: Mutex::new(HashMap::new()),
                classes: Mutex::new(Vec::new()),
                webhooks: Mutex::new(HashMap::new()),
                webhook_sent: Mutex::new(Vec::new()),
                failing_webhooks: Mutex::new(Vec::new()),
                delete_error: Mutex::new(None),
            }
        }

        fn with_webhook(self, user_id: &str, id: i64, failing: bool) -> Self {
            lock(&self.webhooks)
                .entry(user_id.to_string())
                .or_default()
                .push(WebhookDestination {
                    id,
                    kind: "generic".into(),
                    url: "https://hooks.example/x".into(),
                    secret: Some("s".into()),
                });
            if failing {
                lock(&self.failing_webhooks).push(id);
            }
            self
        }

        fn with_subscription(self, user_id: &str, id: i64, endpoint: &str) -> Self {
            lock(&self.subscriptions)
                .entry(user_id.to_string())
                .or_default()
                .push(PushSubscriptionRow {
                    id,
                    endpoint: endpoint.to_string(),
                    p256dh: TEST_P256DH.to_string(),
                    auth: TEST_AUTH.to_string(),
                });
            self
        }
    }

    impl PushBackend for FakeBackend {
        fn subscriptions(
            &self,
            user_id: &str,
        ) -> impl Future<Output = anyhow::Result<Vec<PushSubscriptionRow>>> {
            std::future::ready(Ok(lock(&self.subscriptions)
                .get(user_id)
                .map(|subs| {
                    subs.iter()
                        .map(|s| PushSubscriptionRow {
                            id: s.id,
                            endpoint: s.endpoint.clone(),
                            p256dh: s.p256dh.clone(),
                            auth: s.auth.clone(),
                        })
                        .collect()
                })
                .unwrap_or_default()))
        }

        async fn send(
            &self,
            subscription: &PushSubscriptionRow,
            payload: &NotificationPayload,
            class: PushClass,
        ) -> SendOutcome {
            lock(&self.classes).push((subscription.id, class));
            let scripted = lock(&self.scripted)
                .get_mut(&subscription.id)
                .and_then(VecDeque::pop_front);
            if let Some(outcome) = scripted {
                return outcome;
            }
            if subscription.endpoint.starts_with("gate://") {
                self.gated.fetch_add(1, Ordering::SeqCst);
                self.gate
                    .acquire()
                    .await
                    .expect("the gate is never closed")
                    .forget();
                return SendOutcome::Sent;
            }
            self.pusher.send(subscription, payload, class).await
        }

        fn delete_subscription(&self, id: i64) -> impl Future<Output = anyhow::Result<()>> {
            lock(&self.deleted).push(id);
            for subs in lock(&self.subscriptions).values_mut() {
                subs.retain(|s| s.id != id);
            }
            std::future::ready(lock(&self.delete_error).take().map_or(Ok(()), Err))
        }

        fn webhooks(
            &self,
            user_id: &str,
        ) -> impl Future<Output = anyhow::Result<Vec<WebhookDestination>>> {
            std::future::ready(Ok(lock(&self.webhooks)
                .get(user_id)
                .cloned()
                .unwrap_or_default()))
        }

        fn send_webhook(
            &self,
            destination: &WebhookDestination,
            event: &WebhookEvent,
        ) -> impl Future<Output = WebhookOutcome> {
            lock(&self.webhook_sent).push((destination.id, event.event));
            std::future::ready(if lock(&self.failing_webhooks).contains(&destination.id) {
                WebhookOutcome::Failed("The destination had a problem receiving it.".into())
            } else {
                WebhookOutcome::Delivered
            })
        }

        fn record_delivered(
            &self,
            user_id: &str,
            delivered: &Delivered,
            _at: DateTime<Utc>,
        ) -> impl Future<Output = anyhow::Result<()>> {
            lock(&self.recorded).push((user_id.to_string(), delivered.clone()));
            std::future::ready(Ok(()))
        }
    }

    fn config() -> PushQueueConfig {
        PushQueueConfig {
            workers: 8,
            capacity: 64,
            per_user_in_flight: 2,
            per_user_queued: 32,
            prune_after_timeouts: 3,
        }
    }

    fn line_job(user_id: &str, line_id: &str, rank: u8) -> PushJob {
        PushJob {
            user_id: user_id.to_string(),
            payload: NotificationPayload {
                title: "t".to_string(),
                body: "b".to_string(),
                url: "/".to_string(),
                tag: format!("line-{line_id}"),
                renotify: false,
            },
            delivered: Delivered::Line {
                line_id: line_id.to_string(),
                rank,
            },
            decided_at: Utc::now(),
        }
    }

    fn recorded(queue: &PushQueue<FakeBackend>) -> Vec<(String, Delivered)> {
        lock(&queue.shared.backend.recorded).clone()
    }

    /// Waits until `cond` holds, on a `#[tokio::test(start_paused = true)]`
    /// (current-thread, virtual-time) runtime only.
    ///
    /// There the queue's workers run on the test's own thread, so they make
    /// progress whenever this yields, and the clock only moves when every
    /// task is blocked -- the deadline is virtual, counted in idle rounds
    /// of the runtime, not wall-clock time, so CPU load can't make it
    /// expire. (The old wall-clock version flaked under load: both its own
    /// 10 s deadline and `SUBSCRIPTION_BUDGET`'s 30 s on the hung sends were
    /// real time.) A condition that never holds still fails, instantly.
    async fn eventually(what: &str, mut cond: impl FnMut() -> bool) {
        assert_eq!(
            tokio::runtime::Handle::current().runtime_flavor(),
            tokio::runtime::RuntimeFlavor::CurrentThread,
            "eventually() needs #[tokio::test(start_paused = true)]"
        );
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !cond() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "never happened: {what}"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn tarpit() -> wiremock::MockServer {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(201).set_delay(Duration::from_secs(30)))
            .mount(&server)
            .await;
        server
    }

    async fn healthy(status: u16) -> wiremock::MockServer {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(status))
            .mount(&server)
            .await;
        server
    }

    /// SVC-02: a user whose every endpoint is a tarpit, with many
    /// notifications queued, neither slows the caller (the main loop only
    /// ever calls `enqueue`) nor delays another user's delivery -- that one
    /// is delivered and recorded while the tarpit user's sends are still
    /// hanging.
    ///
    /// Deterministic: the tarpit is a `gate://` endpoint that hangs until
    /// the test opens the gate, so every assertion is about ordering and
    /// counts, and the runtime's clock is paused, so no wait here -- the
    /// test's own or the queue's `SUBSCRIPTION_BUDGET` on the hung sends --
    /// is wall-clock time (both flaked on a loaded machine).
    #[tokio::test(start_paused = true)]
    async fn a_tarpit_user_delays_neither_the_enqueuer_nor_other_users() {
        const TARPIT_JOBS: usize = 10;
        const TARPIT_SUBSCRIPTIONS: usize = 20;
        let mut backend = FakeBackend::new(Duration::from_secs(5));
        for id in 1..=TARPIT_SUBSCRIPTIONS as i64 {
            backend = backend.with_subscription("tarpit-user", id, &format!("gate://p{id}"));
        }
        let backend = backend.with_subscription("other-user", 100, "script://");
        lock(&backend.scripted).insert(100, VecDeque::from([SendOutcome::Sent]));
        let gate = Arc::clone(&backend.gate);
        let queue = PushQueue::start(backend, config());

        // `enqueue` is synchronous: each call returning while the gate is
        // shut (so no tarpit send can have completed) is the proof that the
        // enqueuer never waits on a send.
        for line in 0..TARPIT_JOBS {
            assert_eq!(
                queue.enqueue(line_job("tarpit-user", &format!("L{line}"), 3)),
                EnqueueOutcome::Queued
            );
        }
        assert_eq!(queue.depth() + queue.in_flight(), TARPIT_JOBS);

        // The per-user cap: with 8 workers free, exactly 2 of the tarpit
        // user's jobs start, and all 2 x 20 of their sends reach the
        // endpoint and hang there; the rest wait in the user's own queue.
        eventually("both capped tarpit jobs hanging at their endpoints", || {
            queue.shared.backend.gated.load(Ordering::SeqCst) >= 2 * TARPIT_SUBSCRIPTIONS
        })
        .await;
        assert_eq!(queue.in_flight(), 2, "per-user cap: only 2 at once");
        assert_eq!(
            queue.depth(),
            TARPIT_JOBS - 2,
            "the rest wait in the tarpit user's own queue"
        );

        // Another user's push is delivered and recorded while the tarpit
        // user's sends are provably still hanging (the gate is shut).
        assert_eq!(
            queue.enqueue(line_job("other-user", "L0", 3)),
            EnqueueOutcome::Queued
        );
        eventually("the other user's delivery", || {
            recorded(&queue)
                .iter()
                .any(|(user, _)| user == "other-user")
        })
        .await;
        assert_eq!(
            gate.available_permits(),
            0,
            "the gate is still shut: the tarpit sends are still hanging"
        );
        assert_eq!(
            queue.shared.backend.gated.load(Ordering::SeqCst),
            2 * TARPIT_SUBSCRIPTIONS,
            "no further tarpit job started while the first two hang"
        );
        assert!(
            !recorded(&queue)
                .iter()
                .any(|(user, _)| user == "tarpit-user"),
            "nothing is recorded for the tarpit user while its sends hang"
        );

        // Release the tarpit: everything drains, and the cap held for the
        // whole run, not just at the moments the test looked.
        gate.add_permits(TARPIT_JOBS * TARPIT_SUBSCRIPTIONS);
        queue.wait_idle().await;
        assert_eq!(recorded(&queue).len(), TARPIT_JOBS + 1);
        assert_eq!(
            queue.peak_in_flight("tarpit-user"),
            2,
            "per-user cap: never more than 2 of the tarpit user's jobs at once"
        );
        queue.shutdown(Duration::from_secs(1)).await;
    }

    fn train_job(user_id: &str, tracked_train_id: i64) -> PushJob {
        PushJob {
            user_id: user_id.to_string(),
            payload: NotificationPayload {
                title: "t".to_string(),
                body: "b".to_string(),
                url: "/".to_string(),
                tag: format!("train-{tracked_train_id}"),
                renotify: false,
            },
            delivered: Delivered::Train {
                tracked_train_id,
                status: "cancelled".to_string(),
                delay_minutes: None,
                awaiting_reason: false,
            },
            decided_at: Utc::now(),
        }
    }

    fn break_job(user_id: &str, break_id: i64, tracked_train_id: i64) -> PushJob {
        PushJob {
            user_id: user_id.to_string(),
            payload: NotificationPayload {
                title: "t".to_string(),
                body: "b".to_string(),
                url: "/".to_string(),
                tag: format!("train-{tracked_train_id}"),
                renotify: false,
            },
            delivered: Delivered::JourneyBreak {
                break_id,
                severity: 3,
                trigger: Some(TriggerTrainState {
                    tracked_train_id,
                    status: "cancelled".to_string(),
                    delay_minutes: None,
                }),
            },
            decided_at: Utc::now(),
        }
    }

    /// The mapping documented on [`Delivered::push_class`]: train
    /// disruption is `high`, everything else `normal`; every push uses the
    /// configured TTL except the account security notices, fixed at 28 days.
    #[test]
    fn each_push_class_has_its_urgency_and_ttl() {
        let train = |status: &str| Delivered::Train {
            tracked_train_id: 1,
            status: status.to_string(),
            delay_minutes: Some(20),
            awaiting_reason: false,
        };
        let high = PushClass {
            urgency: Urgency::High,
            ttl: Ttl::Configured,
        };
        let normal = PushClass {
            urgency: Urgency::Normal,
            ttl: Ttl::Configured,
        };
        let security = PushClass {
            urgency: Urgency::Normal,
            ttl: Ttl::Fixed(2_419_200),
        };
        let cases = [
            (train("delayed"), high),
            (train("cancelled"), high),
            (Delivered::SkippedStop { journey_leg_id: 1 }, high),
            (
                Delivered::JourneyBreak {
                    break_id: 1,
                    severity: 3,
                    trigger: None,
                },
                high,
            ),
            (
                Delivered::Line {
                    line_id: "victoria".to_string(),
                    rank: 3,
                },
                normal,
            ),
            (Delivered::Unmatched { journey_leg_id: 1 }, normal),
            (Delivered::GrantCreated { grant_id: 1 }, security),
            (Delivered::TokenCreated { token_id: 1 }, security),
        ];
        for (delivered, class) in cases {
            assert_eq!(delivered.push_class(), class, "{delivered:?}");
        }
    }

    /// A leave-by is `high`, kept until 5 minutes past its leave-by and at
    /// most its cap (regular journeys §5.3).
    #[test]
    fn a_leave_by_is_high_urgency_with_a_short_ttl() {
        let leave_by = Utc::now() + chrono::Duration::minutes(3);
        let class = leave_job_at("t", 9, None, leave_by).delivered.push_class();
        assert_eq!(class.urgency, Urgency::High);
        // 8 minutes to the deadline (3 + 5): 480 s, under the 900 s cap.
        let now = leave_by - chrono::Duration::minutes(3);
        assert_eq!(class.ttl.secs_at(3600, now), 480);
        // Far ahead: the cap. Past the deadline: 0.
        assert_eq!(
            class.ttl.secs_at(3600, now - chrono::Duration::hours(1)),
            900
        );
        assert_eq!(
            class.ttl.secs_at(3600, now + chrono::Duration::minutes(9)),
            0
        );
        let summary = Delivered::MorningSummary {
            service_date: leave_by.date_naive(),
            first_leave_by: leave_by,
        }
        .push_class();
        assert_eq!(summary.urgency, Urgency::Normal);
    }

    /// The security notices' fixed TTL is the 28 days push services allow
    /// at most (and web-push's own default), not the configured hour.
    #[test]
    fn security_notices_keep_for_twenty_eight_days() {
        assert_eq!(SECURITY_NOTICE_TTL_SECS, 28 * 24 * 60 * 60);
    }

    /// A user with only a webhook destination: the job is delivered to it and
    /// recorded, so the notification is handled as it would be by a push.
    #[tokio::test(start_paused = true)]
    async fn a_webhook_only_user_is_delivered_and_recorded() {
        let backend = FakeBackend::new(Duration::from_secs(5)).with_webhook("u", 5, false);
        let queue = PushQueue::start(backend, config());
        assert_eq!(queue.enqueue(train_job("u", 7)), EnqueueOutcome::Queued);
        eventually("recorded", || recorded(&queue).len() == 1).await;
        assert_eq!(
            lock(&queue.shared.backend.webhook_sent).clone(),
            vec![(5, "train_update")]
        );
    }

    /// A failing webhook beside a push that is delivered neither blocks the
    /// bookkeeping nor is re-sent: the push counts.
    #[tokio::test(start_paused = true)]
    async fn a_failed_webhook_does_not_block_a_delivered_push() {
        let backend = FakeBackend::new(Duration::from_secs(5))
            .with_subscription("u", 1, "script://")
            .with_webhook("u", 5, true);
        lock(&backend.scripted).insert(1, VecDeque::from([SendOutcome::Sent]));
        let queue = PushQueue::start(backend, config());
        assert_eq!(queue.enqueue(train_job("u", 7)), EnqueueOutcome::Queued);
        eventually("recorded", || recorded(&queue).len() == 1).await;
    }

    /// Nothing delivered anywhere (a failing webhook, no push): not recorded,
    /// so it is re-decided like a failed push.
    #[tokio::test(start_paused = true)]
    async fn a_failed_webhook_alone_is_not_recorded() {
        let backend = FakeBackend::new(Duration::from_secs(5)).with_webhook("u", 5, true);
        let queue = PushQueue::start(backend, config());
        assert_eq!(queue.enqueue(train_job("u", 7)), EnqueueOutcome::Queued);
        eventually("sent", || {
            !lock(&queue.shared.backend.webhook_sent).is_empty()
        })
        .await;
        tokio::task::yield_now().await;
        assert!(
            recorded(&queue).is_empty(),
            "nothing is recorded for a delivery that has not run"
        );
    }

    /// The account security notices go to push only.
    #[tokio::test(start_paused = true)]
    async fn security_notices_are_not_sent_to_webhooks() {
        let backend = FakeBackend::new(Duration::from_secs(5)).with_webhook("u", 5, false);
        let queue = PushQueue::start(backend, config());
        let token = PushJob {
            delivered: Delivered::TokenCreated { token_id: 9 },
            ..line_job("u", "L", 3)
        };
        assert_eq!(queue.enqueue(token), EnqueueOutcome::Queued);
        eventually("recorded", || recorded(&queue).len() == 1).await;
        assert!(lock(&queue.shared.backend.webhook_sent).is_empty());
    }

    /// A worker sends each job with its own class, to every one of the
    /// user's subscriptions.
    #[tokio::test(start_paused = true)]
    async fn a_worker_sends_each_job_with_its_class() {
        let backend = FakeBackend::new(Duration::from_secs(5))
            .with_subscription("u", 1, "script://")
            .with_subscription("u", 2, "script://");
        lock(&backend.scripted).extend([
            (1, VecDeque::from([SendOutcome::Sent, SendOutcome::Sent])),
            (2, VecDeque::from([SendOutcome::Sent, SendOutcome::Sent])),
        ]);
        let queue = PushQueue::start(backend, config());
        assert_eq!(queue.enqueue(train_job("u", 7)), EnqueueOutcome::Queued);
        eventually("the train push is recorded", || recorded(&queue).len() == 1).await;
        let token = PushJob {
            delivered: Delivered::TokenCreated { token_id: 9 },
            ..line_job("u", "L", 3)
        };
        assert_eq!(queue.enqueue(token), EnqueueOutcome::Queued);
        eventually("the token notice is recorded", || {
            recorded(&queue).len() == 2
        })
        .await;
        let classes = lock(&queue.shared.backend.classes).clone();
        let (train, token) = classes.split_at(2);
        let train_ids: Vec<i64> = train.iter().map(|(id, _)| *id).collect();
        let token_ids: Vec<i64> = token.iter().map(|(id, _)| *id).collect();
        assert!(
            train_ids.contains(&1) && train_ids.contains(&2),
            "{classes:?}"
        );
        assert!(
            token_ids.contains(&1) && token_ids.contains(&2),
            "{classes:?}"
        );
        assert!(
            train.iter().all(|(_, class)| *class
                == PushClass {
                    urgency: Urgency::High,
                    ttl: Ttl::Configured,
                }),
            "{classes:?}"
        );
        assert!(
            token.iter().all(|(_, class)| *class
                == PushClass {
                    urgency: Urgency::Normal,
                    ttl: Ttl::Fixed(SECURITY_NOTICE_TTL_SECS),
                }),
            "{classes:?}"
        );
    }

    /// One push per user per train (mid-journey changes spec §6.3): a break
    /// notice for a train replaces that train's queued plain push, and a
    /// plain push for a train whose notice is queued adds nothing. Another
    /// user's push for the same train is untouched.
    #[tokio::test(start_paused = true)]
    async fn a_break_notice_supersedes_the_trains_own_push() {
        let backend = FakeBackend::new(Duration::from_secs(5))
            .with_subscription("traveller", 1, "gate://t")
            .with_subscription("friend", 2, "gate://f");
        let gate = Arc::clone(&backend.gate);
        let queue = PushQueue::start(backend, config());

        // Two line pushes take the traveller's two in-flight slots and hang,
        // so everything after them waits in the queue.
        queue.enqueue(line_job("traveller", "L1", 1));
        queue.enqueue(line_job("traveller", "L2", 1));
        eventually("the traveller at the in-flight cap", || {
            queue.in_flight() == 2
        })
        .await;

        assert_eq!(
            queue.enqueue(train_job("traveller", 118)),
            EnqueueOutcome::Queued
        );
        assert_eq!(
            queue.enqueue(train_job("friend", 118)),
            EnqueueOutcome::Queued
        );
        assert_eq!(
            queue.enqueue(break_job("traveller", 7, 118)),
            EnqueueOutcome::Queued
        );
        // The traveller's train push is gone; the friend's stays.
        assert_eq!(queue.depth(), 1 + 1, "{} queued", queue.depth());
        assert_eq!(
            queue.enqueue(train_job("traveller", 118)),
            EnqueueOutcome::Duplicate
        );

        gate.add_permits(100);
        queue.wait_idle().await;
        let delivered: Vec<(String, Delivered)> = recorded(&queue);
        assert!(delivered.iter().any(|(user, d)| user == "traveller"
            && matches!(d, Delivered::JourneyBreak { break_id: 7, .. })));
        assert!(
            !delivered
                .iter()
                .any(|(user, d)| user == "traveller" && matches!(d, Delivered::Train { .. })),
            "{delivered:?}"
        );
        assert!(
            delivered
                .iter()
                .any(|(user, d)| user == "friend" && matches!(d, Delivered::Train { .. }))
        );
        queue.shutdown(Duration::from_secs(1)).await;
    }

    fn leave_job_at(
        user_id: &str,
        journey_id: i64,
        trigger_train: Option<i64>,
        leave_by: DateTime<Utc>,
    ) -> PushJob {
        PushJob {
            user_id: user_id.to_string(),
            payload: NotificationPayload {
                title: "Leave by 08:20".to_string(),
                body: "b".to_string(),
                url: format!("/journeys/{journey_id}"),
                tag: format!("journey-leg-leave-{journey_id}"),
                renotify: false,
            },
            delivered: Delivered::LeaveBy {
                journey_id,
                leg_id: journey_id,
                leave_by,
                moved: false,
                ttl_cap_secs: 900,
                trigger: trigger_train.map(|tracked_train_id| TriggerTrainState {
                    tracked_train_id,
                    status: "en_route".to_string(),
                    delay_minutes: Some(20),
                }),
            },
            decided_at: Utc::now(),
        }
    }

    fn leave_job(user_id: &str, journey_id: i64, trigger_train: Option<i64>) -> PushJob {
        leave_job_at(user_id, journey_id, trigger_train, Utc::now())
    }

    /// One push per train (regular journeys §5.3): a leave-by naming a
    /// train's delay replaces that train's queued plain push, and the
    /// plain push adds nothing while it is queued. A leave-by that names no
    /// delay leaves the train's push alone.
    #[tokio::test(start_paused = true)]
    async fn a_leave_by_naming_a_delay_supersedes_the_trains_own_push() {
        let backend =
            FakeBackend::new(Duration::from_secs(5)).with_subscription("traveller", 1, "gate://t");
        let gate = Arc::clone(&backend.gate);
        let queue = PushQueue::start(backend, config());
        queue.enqueue(line_job("traveller", "L1", 1));
        queue.enqueue(line_job("traveller", "L2", 1));
        eventually("the traveller at the in-flight cap", || {
            queue.in_flight() == 2
        })
        .await;

        assert_eq!(
            queue.enqueue(train_job("traveller", 118)),
            EnqueueOutcome::Queued
        );
        assert_eq!(
            queue.enqueue(train_job("traveller", 119)),
            EnqueueOutcome::Queued
        );
        assert_eq!(
            queue.enqueue(leave_job("traveller", 7, Some(118))),
            EnqueueOutcome::Queued
        );
        assert_eq!(
            queue.enqueue(leave_job("traveller", 8, None)),
            EnqueueOutcome::Queued
        );
        assert_eq!(queue.depth(), 3, "118's plain push is gone");
        assert_eq!(
            queue.enqueue(train_job("traveller", 118)),
            EnqueueOutcome::Duplicate
        );

        gate.add_permits(100);
        queue.wait_idle().await;
        let delivered = recorded(&queue);
        assert!(
            !delivered.iter().any(|(_, d)| matches!(
                d,
                Delivered::Train {
                    tracked_train_id: 118,
                    ..
                }
            )),
            "{delivered:?}"
        );
        assert!(delivered.iter().any(|(_, d)| matches!(
            d,
            Delivered::Train {
                tracked_train_id: 119,
                ..
            }
        )));
        assert_eq!(
            delivered
                .iter()
                .filter(|(_, d)| matches!(d, Delivered::LeaveBy { .. }))
                .count(),
            2
        );
        queue.shutdown(Duration::from_secs(1)).await;
    }

    /// One user can occupy at most `per_user_in_flight` workers however
    /// many jobs they queue; other users get the remaining workers.
    #[tokio::test(start_paused = true)]
    async fn the_per_user_in_flight_cap_holds() {
        let backend = FakeBackend::new(Duration::from_secs(5))
            .with_subscription("greedy", 1, "gate://g")
            .with_subscription("modest", 2, "gate://m");
        let gate = Arc::clone(&backend.gate);
        let queue = PushQueue::start(backend, config());

        for line in 0..6 {
            queue.enqueue(line_job("greedy", &format!("L{line}"), 1));
        }
        eventually("greedy at its cap", || {
            queue.shared.backend.gated.load(Ordering::SeqCst) >= 2
        })
        .await;
        assert_eq!(queue.in_flight(), 2, "the cap, with 8 workers free");
        assert_eq!(queue.depth(), 4);

        queue.enqueue(line_job("modest", "L0", 1));
        eventually("the other user dispatched past the greedy backlog", || {
            queue.in_flight() == 3
        })
        .await;

        gate.add_permits(100);
        queue.wait_idle().await;
        assert_eq!(recorded(&queue).len(), 7);
        assert_eq!(
            queue.peak_in_flight("greedy"),
            2,
            "never more than the cap over the whole run"
        );
        queue.shutdown(Duration::from_secs(1)).await;
    }

    /// A full queue (or a user's full share of it) drops the new job: it
    /// is never sent or recorded, and the refusal doesn't wedge its key --
    /// the same notification is accepted once there is room again.
    #[tokio::test(start_paused = true)]
    async fn a_full_queue_drops_the_new_job_and_records_nothing_for_it() {
        let backend = FakeBackend::new(Duration::from_secs(5))
            .with_subscription("a", 1, "gate://a")
            .with_subscription("b", 2, "gate://b")
            .with_subscription("c", 3, "gate://c")
            .with_subscription("d", 4, "gate://d");
        let gate = Arc::clone(&backend.gate);
        let queue = PushQueue::start(
            backend,
            PushQueueConfig {
                workers: 1,
                capacity: 2,
                per_user_queued: 2,
                ..config()
            },
        );

        assert_eq!(queue.enqueue(line_job("a", "L", 1)), EnqueueOutcome::Queued);
        eventually("a in flight", || queue.in_flight() == 1).await;
        assert_eq!(queue.enqueue(line_job("b", "L", 1)), EnqueueOutcome::Queued);
        assert_eq!(queue.enqueue(line_job("c", "L", 1)), EnqueueOutcome::Queued);
        assert_eq!(queue.depth(), 2);
        assert_eq!(
            queue.enqueue(line_job("d", "L", 1)),
            EnqueueOutcome::Dropped(DropReason::QueueFull)
        );

        gate.add_permits(100);
        queue.wait_idle().await;
        let users: Vec<String> = recorded(&queue).into_iter().map(|(u, _)| u).collect();
        assert_eq!(
            users,
            ["a", "b", "c"],
            "the dropped job is not sent or recorded"
        );

        assert_eq!(
            queue.enqueue(line_job("d", "L", 1)),
            EnqueueOutcome::Queued,
            "a re-decided notification is accepted once there is room"
        );
        queue.wait_idle().await;
        assert_eq!(recorded(&queue).len(), 4);
        queue.shutdown(Duration::from_secs(1)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn one_user_cannot_take_more_than_their_share_of_the_queue() {
        let backend = FakeBackend::new(Duration::from_secs(5))
            .with_subscription("greedy", 1, "gate://g")
            .with_subscription("other", 2, "gate://o");
        let gate = Arc::clone(&backend.gate);
        let queue = PushQueue::start(
            backend,
            PushQueueConfig {
                per_user_in_flight: 1,
                per_user_queued: 3,
                ..config()
            },
        );
        queue.enqueue(line_job("greedy", "L0", 1));
        eventually("greedy in flight", || queue.in_flight() == 1).await;
        for line in 1..=3 {
            assert_eq!(
                queue.enqueue(line_job("greedy", &format!("L{line}"), 1)),
                EnqueueOutcome::Queued
            );
        }
        assert_eq!(
            queue.enqueue(line_job("greedy", "L4", 1)),
            EnqueueOutcome::Dropped(DropReason::UserQueueFull)
        );
        assert_eq!(
            queue.enqueue(line_job("other", "L0", 1)),
            EnqueueOutcome::Queued
        );
        gate.add_permits(100);
        queue.wait_idle().await;
        queue.shutdown(Duration::from_secs(1)).await;
    }

    /// Re-reads of a row inside the cursor grace window re-decide the same
    /// notification while its job is still queued or in flight: that must
    /// not send it twice. A changed state is sent after the in-flight one,
    /// never alongside it, and only the newest parked state survives.
    #[tokio::test(start_paused = true)]
    async fn re_decided_notifications_are_coalesced_and_newer_states_follow_in_order() {
        let backend =
            FakeBackend::new(Duration::from_secs(5)).with_subscription("u", 1, "gate://u");
        let gate = Arc::clone(&backend.gate);
        let queue = PushQueue::start(backend, config());

        assert_eq!(queue.enqueue(line_job("u", "L", 2)), EnqueueOutcome::Queued);
        eventually("in flight", || queue.in_flight() == 1).await;
        assert_eq!(
            queue.enqueue(line_job("u", "L", 2)),
            EnqueueOutcome::Duplicate
        );
        assert_eq!(queue.enqueue(line_job("u", "L", 3)), EnqueueOutcome::Queued);
        assert_eq!(
            queue.enqueue(line_job("u", "L", 3)),
            EnqueueOutcome::Duplicate
        );
        assert_eq!(
            queue.enqueue(line_job("u", "L", 4)),
            EnqueueOutcome::Superseded
        );
        assert_eq!(
            queue.in_flight(),
            1,
            "the parked newer state waits for the in-flight one"
        );

        gate.add_permits(100);
        queue.wait_idle().await;
        let ranks: Vec<Delivered> = recorded(&queue).into_iter().map(|(_, d)| d).collect();
        assert_eq!(
            ranks,
            [
                Delivered::Line {
                    line_id: "L".to_string(),
                    rank: 2
                },
                Delivered::Line {
                    line_id: "L".to_string(),
                    rank: 4
                },
            ]
        );
        queue.shutdown(Duration::from_secs(1)).await;
    }

    /// DB2-25, made explicit: a job whose every send fails records nothing
    /// (so nothing is marked delivered that wasn't) and releases its key,
    /// so a later re-decision is sent rather than treated as a duplicate.
    /// A user with no subscriptions is recorded as handled.
    #[tokio::test]
    async fn a_failed_delivery_records_nothing_and_can_be_retried() {
        let failing = healthy(500).await;
        let backend = FakeBackend::new(Duration::from_secs(5)).with_subscription(
            "u",
            1,
            &format!("{}/p", failing.uri()),
        );
        let queue = PushQueue::start(backend, config());

        queue.enqueue(line_job("u", "L", 2));
        queue.wait_idle().await;
        assert!(
            recorded(&queue).is_empty(),
            "all sends failed: nothing recorded"
        );
        assert!(
            lock(&queue.shared.backend.deleted).is_empty(),
            "a 5xx never prunes"
        );

        assert_eq!(
            queue.enqueue(line_job("u", "L", 2)),
            EnqueueOutcome::Queued,
            "a failed job's key is released for a retry"
        );
        queue.wait_idle().await;

        queue.enqueue(line_job("nobody-subscribed", "L", 2));
        queue.wait_idle().await;
        assert_eq!(
            recorded(&queue),
            [(
                "nobody-subscribed".to_string(),
                Delivered::Line {
                    line_id: "L".to_string(),
                    rank: 2
                }
            )]
        );
        queue.shutdown(Duration::from_secs(1)).await;
    }

    /// SVC-02 pruning: an endpoint that times out `prune_after_timeouts`
    /// times in a row is deleted; the user, left with no subscriptions, is
    /// then recorded as handled, which is what stops the full-poll cycles
    /// re-deciding the same notification forever.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_endpoint_is_pruned_after_consecutive_timeouts() {
        let tarpit = tarpit().await;
        let backend = FakeBackend::new(Duration::from_millis(300)).with_subscription(
            "u",
            7,
            &format!("{}/p", tarpit.uri()),
        );
        let queue = PushQueue::start(backend, config());

        for attempt in 1..=3 {
            queue.enqueue(line_job("u", "L", 2));
            queue.wait_idle().await;
            let deleted = lock(&queue.shared.backend.deleted).clone();
            if attempt < 3 {
                assert!(deleted.is_empty(), "not pruned after {attempt} timeout(s)");
            } else {
                assert_eq!(deleted, [7], "pruned on the 3rd consecutive timeout");
            }
            assert_eq!(recorded(&queue), []);
        }

        queue.enqueue(line_job("u", "L", 2));
        queue.wait_idle().await;
        assert_eq!(recorded(&queue).len(), 1, "no subscriptions left: handled");
        queue.shutdown(Duration::from_secs(1)).await;
    }

    #[tokio::test]
    async fn a_successful_send_resets_the_timeout_count() {
        let backend =
            FakeBackend::new(Duration::from_secs(1)).with_subscription("u", 7, "script://");
        lock(&backend.scripted).insert(
            7,
            VecDeque::from([
                SendOutcome::TimedOut,
                SendOutcome::TimedOut,
                SendOutcome::Sent,
                SendOutcome::TimedOut,
                SendOutcome::TimedOut,
                SendOutcome::TransientFailure,
                SendOutcome::TimedOut,
            ]),
        );
        let queue = PushQueue::start(backend, config());
        for step in 0..7 {
            queue.enqueue(line_job("u", &format!("L{step}"), 2));
            queue.wait_idle().await;
            let deleted = lock(&queue.shared.backend.deleted).clone();
            if step < 6 {
                assert!(
                    deleted.is_empty(),
                    "step {step}: a success resets the count"
                );
            } else {
                assert_eq!(
                    deleted,
                    [7],
                    "3 timeouts since the last success (a 5xx doesn't reset)"
                );
            }
        }
        queue.shutdown(Duration::from_secs(1)).await;
    }

    #[tokio::test]
    async fn an_expired_endpoint_is_pruned_immediately() {
        let gone = healthy(410).await;
        let backend = FakeBackend::new(Duration::from_secs(5)).with_subscription(
            "u",
            9,
            &format!("{}/p", gone.uri()),
        );
        let queue = PushQueue::start(backend, config());
        queue.enqueue(line_job("u", "L", 2));
        queue.wait_idle().await;
        assert_eq!(lock(&queue.shared.backend.deleted).clone(), [9]);
        assert_eq!(recorded(&queue), []);
        queue.shutdown(Duration::from_secs(1)).await;
    }

    /// Runs `outcomes` for subscription `id`s in turn, one job each, and
    /// returns the ids deleted.
    async fn deleted_after(
        subscriptions: &[(i64, &str)],
        outcomes: &[(i64, SendOutcome)],
    ) -> Vec<i64> {
        let mut backend = FakeBackend::new(Duration::from_secs(1));
        for (id, endpoint) in subscriptions {
            backend = backend.with_subscription(&format!("u{id}"), *id, endpoint);
        }
        for (id, outcome) in outcomes {
            lock(&backend.scripted)
                .entry(*id)
                .or_default()
                .push_back(outcome.clone());
        }
        let queue = PushQueue::start(backend, config());
        for (step, (id, _)) in outcomes.iter().enumerate() {
            queue.enqueue(line_job(&format!("u{id}"), &format!("L{step}"), 2));
            queue.wait_idle().await;
        }
        let deleted = lock(&queue.shared.backend.deleted).clone();
        queue.shutdown(Duration::from_secs(1)).await;
        deleted
    }

    #[tokio::test]
    async fn failed_sends_log_no_user_or_subscription_id() {
        let mut backend =
            FakeBackend::new(Duration::from_secs(1)).with_webhook("secret-user", 7, true);
        for (id, outcome) in [
            (31, SendOutcome::TransientFailure),
            (32, SendOutcome::Unauthorized),
            (33, SendOutcome::TimedOut),
            (34, SendOutcome::Expired),
        ] {
            backend = backend.with_subscription("secret-user", id, "script://");
            lock(&backend.scripted).insert(id, VecDeque::from([outcome]));
        }
        let (log, guard) = crate::test_log::Log::capture();
        let queue = PushQueue::start(backend, config());
        queue.enqueue(line_job("secret-user", "L", 2));
        queue.wait_idle().await;
        queue.shutdown(Duration::from_secs(1)).await;
        drop(guard);
        let log = log.text();
        for said in [
            "push send not delivered",
            "answered 401",
            "push send timed out",
            "pruned push subscription",
            "webhook not delivered",
        ] {
            assert!(log.contains(said), "{said}: {log}");
        }
        assert!(!log.contains("secret-user"), "{log}");
        assert!(!log.contains("subscription_id"), "{log}");
        assert!(log.contains("service=\"other\""), "{log}");
    }

    #[tokio::test]
    #[ignore = "requires a live database: DATABASE_URL"]
    async fn a_constraint_failures_detail_is_not_logged() {
        let url = std::env::var("DATABASE_URL").expect("DATABASE_URL");
        let pool = sqlx::PgPool::connect(&url).await.expect("connect");
        let id = "TEST-LOG-DETAIL-USER";
        let insert = "INSERT INTO users (id) VALUES ($1), ($1)";
        let err = sqlx::query(insert)
            .bind(id)
            .execute(&pool)
            .await
            .expect_err("a duplicate key");
        // The database's detail quotes the key, and Debug shows it.
        assert!(format!("{err:?}").contains(id), "{err:?}");

        let backend =
            FakeBackend::new(Duration::from_secs(1)).with_subscription("u", 1, "script://");
        lock(&backend.scripted).insert(1, VecDeque::from([SendOutcome::Expired]));
        *lock(&backend.delete_error) =
            Some(anyhow::Error::new(err).context("deleting the subscription"));
        let (log, guard) = crate::test_log::Log::capture();
        let queue = PushQueue::start(backend, config());
        queue.enqueue(line_job("u", "L", 2));
        queue.wait_idle().await;
        queue.shutdown(Duration::from_secs(1)).await;
        drop(guard);
        let log = log.text();
        for said in [
            "failed to prune push subscription",
            "deleting the subscription",
            "duplicate key value",
            "users_pkey",
        ] {
            assert!(log.contains(said), "{said}: {log}");
        }
        assert!(!log.contains(id), "{log}");
    }

    /// Every push refused with a 401, as when our signing is at fault:
    /// nothing is deleted, however often.
    #[tokio::test]
    async fn a_401_from_a_push_service_that_accepted_nothing_deletes_nothing() {
        let deleted = deleted_after(
            &[(1, "https://push.example/a"), (2, "https://push.example/b")],
            &[1, 2, 1, 2].map(|id| (id, SendOutcome::Unauthorized)),
        )
        .await;
        assert_eq!(deleted, [] as [i64; 0]);
    }

    /// One subscription refused where another is accepted is deleted; the
    /// same push service then refusing everything costs no more.
    #[tokio::test]
    async fn an_accepted_push_allows_one_deletion_on_a_401_at_that_service() {
        let subscriptions = [
            (1, "https://push.example/a"),
            (2, "https://push.example/b"),
            (3, "https://push.example/c"),
            (4, "https://other.example/d"),
        ];
        let deleted = deleted_after(
            &subscriptions,
            &[
                (1, SendOutcome::Sent),
                (4, SendOutcome::Unauthorized),
                (2, SendOutcome::Unauthorized),
                (3, SendOutcome::Unauthorized),
                (1, SendOutcome::Unauthorized),
            ],
        )
        .await;
        assert_eq!(deleted, [2]);
    }

    /// The only subscription, accepted and then refused, as when our clock or
    /// signing goes wrong: kept, however often it is refused.
    #[tokio::test]
    async fn an_only_subscription_accepted_and_then_refused_is_kept() {
        let deleted = deleted_after(
            &[(1, "https://push.example/a")],
            &[
                (1, SendOutcome::Sent),
                (1, SendOutcome::Unauthorized),
                (1, SendOutcome::Unauthorized),
                (1, SendOutcome::Sent),
                (1, SendOutcome::Unauthorized),
            ],
        )
        .await;
        assert_eq!(deleted, [] as [i64; 0]);
    }

    /// In one user's fan-out, the accepted device vouches for the refused
    /// one whichever comes first; a 404 or 410 needs no vouching.
    #[tokio::test]
    async fn a_401_is_judged_with_the_whole_fan_out() {
        let backend = FakeBackend::new(Duration::from_secs(1))
            .with_subscription("u", 1, "https://push.example/a")
            .with_subscription("u", 2, "https://push.example/b")
            .with_subscription("u", 3, "https://other.example/c");
        lock(&backend.scripted).extend([
            (1, VecDeque::from([SendOutcome::Unauthorized])),
            (2, VecDeque::from([SendOutcome::Sent])),
            (3, VecDeque::from([SendOutcome::Expired])),
        ]);
        let queue = PushQueue::start(backend, config());
        queue.enqueue(line_job("u", "L", 2));
        queue.wait_idle().await;
        assert_eq!(lock(&queue.shared.backend.deleted).clone(), [1, 3]);
        assert_eq!(recorded(&queue).len(), 1);
        queue.shutdown(Duration::from_secs(1)).await;
    }

    /// Through the real sender: a 401 is kept and left to be re-decided.
    #[tokio::test]
    async fn a_withheld_401_is_not_recorded_as_delivered() {
        let refusing = healthy(401).await;
        let backend = FakeBackend::new(Duration::from_secs(5)).with_subscription(
            "u",
            9,
            &format!("{}/p", refusing.uri()),
        );
        let queue = PushQueue::start(backend, config());
        queue.enqueue(line_job("u", "L", 2));
        queue.wait_idle().await;
        assert!(lock(&queue.shared.backend.deleted).is_empty());
        assert_eq!(recorded(&queue), []);
        queue.shutdown(Duration::from_secs(1)).await;
    }

    /// A device the sender can't encrypt for costs the user nothing on their
    /// others, and is kept.
    #[tokio::test]
    async fn a_device_that_cannot_be_sent_to_leaves_the_others_alone() {
        let fine = healthy(201).await;
        let endpoint = format!("{}/p", fine.uri());
        let backend = FakeBackend::new(Duration::from_secs(5))
            .with_subscription("u", 1, &endpoint)
            .with_subscription("u", 2, &endpoint)
            .with_subscription("u", 3, &endpoint);
        {
            let mut subscriptions = lock(&backend.subscriptions);
            let devices = subscriptions.get_mut("u").expect("three devices");
            devices[0].p256dh = crate::web_push::receiver::other_encoding();
            devices[1].auth = "AAAA".to_string();
        }
        let queue = PushQueue::start(backend, config());
        queue.enqueue(line_job("u", "L", 2));
        queue.wait_idle().await;
        assert_eq!(fine.received_requests().await.expect("requests").len(), 1);
        assert_eq!(recorded(&queue).len(), 1, "delivered");
        assert!(lock(&queue.shared.backend.deleted).is_empty());
        queue.shutdown(Duration::from_secs(1)).await;
    }

    /// Shutdown drains what it can within the grace period...
    #[tokio::test]
    async fn shutdown_drains_queued_jobs_within_the_grace_period() {
        let fine = healthy(201).await;
        let backend = FakeBackend::new(Duration::from_secs(5)).with_subscription(
            "u",
            1,
            &format!("{}/p", fine.uri()),
        );
        let queue = PushQueue::start(
            backend,
            PushQueueConfig {
                workers: 1,
                ..config()
            },
        );
        for line in 0..5 {
            queue.enqueue(line_job("u", &format!("L{line}"), 1));
        }
        let shared = Arc::clone(&queue.shared);
        let report = queue.shutdown(Duration::from_secs(10)).await;
        assert_eq!(
            report,
            ShutdownReport {
                drained: true,
                abandoned: 0
            }
        );
        assert_eq!(lock(&shared.backend.recorded).len(), 5);
    }

    /// ...and abandons the rest once it runs out, without hanging, and
    /// refuses new work meanwhile. Runs on paused (virtual) time, so the
    /// bound below is exact rather than a wall-clock guess.
    #[tokio::test(start_paused = true)]
    async fn shutdown_abandons_stuck_jobs_after_the_grace_period() {
        let backend =
            FakeBackend::new(Duration::from_secs(5)).with_subscription("u", 1, "gate://u");
        let queue = PushQueue::start(
            backend,
            PushQueueConfig {
                workers: 1,
                ..config()
            },
        );
        for line in 0..3 {
            queue.enqueue(line_job("u", &format!("L{line}"), 1));
        }
        eventually("in flight", || queue.in_flight() == 1).await;
        let shared = Arc::clone(&queue.shared);
        let started = tokio::time::Instant::now();
        let report = queue.shutdown(Duration::from_millis(200)).await;
        assert!(
            started.elapsed() < SUBSCRIPTION_BUDGET,
            "shutdown returns at the grace period, not when the stuck send's budget runs out"
        );
        assert_eq!(
            report,
            ShutdownReport {
                drained: false,
                abandoned: 3
            }
        );
        assert!(lock(&shared.backend.recorded).is_empty());
    }

    #[tokio::test]
    async fn enqueue_after_close_is_dropped() {
        let queue = PushQueue::start(FakeBackend::new(Duration::from_secs(1)), config());
        lock(&queue.shared.state).closed = true;
        assert_eq!(
            queue.enqueue(line_job("u", "L", 1)),
            EnqueueOutcome::Dropped(DropReason::ShuttingDown)
        );
        queue.shutdown(Duration::from_secs(1)).await;
    }

    /// DQ9 (DB2-25): delivery is at-most-once, so every way a decided
    /// notification can end undelivered is counted under a pre-registered
    /// `notifier_push_dropped_total` reason, and a delivered one is not.
    #[test]
    fn every_undelivered_outcome_has_a_registered_dropped_reason() {
        for reason in [
            DropReason::QueueFull,
            DropReason::UserQueueFull,
            DropReason::ShuttingDown,
        ] {
            assert!(DROPPED_REASONS.contains(&reason.label()), "{reason:?}");
        }
        assert!(DROPPED_REASONS.contains(&"abandoned_on_shutdown"));
        assert_eq!(JobResult::Failed.dropped_reason(), Some("send_failed"));
        assert_eq!(JobResult::Error.dropped_reason(), Some("error"));
        for job_result in [JobResult::Failed, JobResult::Error] {
            let reason = job_result.dropped_reason().unwrap();
            assert!(DROPPED_REASONS.contains(&reason), "{reason}");
        }
        assert_eq!(JobResult::Delivered.dropped_reason(), None);
        assert_eq!(JobResult::NoSubscriptions.dropped_reason(), None);
        assert_eq!(
            JobResult::BookkeepingFailed.dropped_reason(),
            None,
            "delivered; the risk there is a duplicate, not a drop"
        );
    }
}
