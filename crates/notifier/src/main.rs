//! `notifier`: polls `line_status_history/train_movement_events` by
//! watermark and sends Web Push notifications for real severity/status
//! transitions on a user's pinned lines/tracked trains. See
//! docs/superpowers/specs/2026-09-02-line-status-notifications-design.md.

mod break_notices;
mod cancel_reason;
mod config;
mod decision;
mod hold;
mod leave_reminder;
mod leg_failures;
mod line_recheck;
mod push_ids;
mod push_queue;
mod push_service;
mod queries;
mod send;
#[cfg(test)]
mod settings_db_tests;
mod skip_check;
#[cfg(test)]
mod test_log;
mod vapid_key;
mod web_push;
mod webhook;
#[cfg(all(test, feature = "insecure-test-egress"))]
mod webhook_e2e_tests;

// The test-only seam that lets a webhook reach 127.0.0.1 over http
// (`WebhookSender::unguarded_for_tests`) can never be in a release build.
#[cfg(all(feature = "insecure-test-egress", not(debug_assertions)))]
compile_error!("the insecure-test-egress feature is for debug test builds only");

use std::time::Duration;

use chrono::{DateTime, Utc};
use clap::Parser;
use config::Config;
use leg_failures::LegFailures;
use push_queue::{Delivered, PgBackend, PushJob, PushQueue};
use send::{NotificationPayload, Pusher};
use sqlx::PgPool;

/// The queue every cycle hands its notifications to. See `push_queue`.
type Queue = PushQueue<PgBackend>;

/// Builds one of the four poll-cycle `tokio::time::Interval`s ticked in
/// `main`'s own `select!`, ticking every `interval_secs` -- with
/// `MissedTickBehavior::Delay` rather than the default `Burst`.
///
/// `Burst` fires every missed tick back-to-back with zero gap once a cycle
/// overruns its own interval (a slow DB query, a slow Web Push send) --
/// exactly when the database or push service is already struggling, it
/// would pile up a burst of immediate follow-up cycles instead of settling
/// back into its normal cadence. `Delay` instead waits a fresh
/// `interval_secs` from whenever the overrun tick actually completes, so a
/// slow cycle degrades to a slower cadence, never a thundering-herd burst.
/// Each of the four intervals below is its own independent `Interval`
/// value (they tick on different cadences inside one `select!`), so each
/// needs this set individually -- there is no single shared `Interval` to
/// configure once. Same fix, same rationale, as `common::poller_loop`'s
/// own `poll_interval_with_delay_on_overrun`/`aggregator`'s own
/// `cycle_interval`/`enricher`'s own `ticking_interval`. Split into its own
/// function so the configuration is directly assertable in a unit test via
/// `Interval::missed_tick_behavior()`, since the missed-tick BEHAVIOR
/// itself (skipping ticks under a real overrun) isn't practically
/// observable without a slow, flaky, real-time test.
fn poll_interval(interval_secs: u64) -> tokio::time::Interval {
    let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

/// The `cycle` labels of the notifier's cycle metrics, one per loop below.
const LINE_STATUS_CYCLE: &str = "line_status";
const FORWARD_QUEUE_CYCLE: &str = "forward_queue";
const SKIP_CHECK_CYCLE: &str = "skip_check";
/// Hourly by default, so the chart's 15-minute alert leaves it out.
const TEMPLATE_SWEEP_CYCLE: &str = "template_sweep";
/// The "an app was connected" notices (delegated-access spec 2026-10-14
/// §5.3), run on the skip-check interval right after that cycle.
const GRANT_NOTICE_CYCLE: &str = "grant_notice";
/// Auto-suggest notices for broken journeys (`break_notices`).
const JOURNEY_BREAKS_CYCLE: &str = "journey_breaks";
/// The predicted-late-start check (DS-127).
const PREDICTED_START_CYCLE: &str = "predicted_start";
/// Quiet hours (DS-153): held pushes released once the user's quiet hours
/// end (`hold::run_release_cycle`), on the main poll's tick.
const HELD_RELEASE_CYCLE: &str = "held_release";
/// One follow-up with the reason for a cancellation push sent without it
/// (`cancel_reason`), on the forward-queue cadence.
const CANCEL_REASON_CYCLE: &str = "cancel_reason";
/// Regular journeys' leave-by reminders and morning summary (§5.3).
const LEAVE_REMINDER_CYCLE: &str = "leave_reminder";
/// Users given a grant notice per cycle (one notice each).
const GRANT_NOTICE_BATCH: i64 = 100;

/// The cycles whose `notifier_cycles_total` and
/// `notifier_last_success_timestamp_seconds` series this process exports:
/// every cycle that runs. A switched-off cycle is left out, since
/// registering one sets a last-success time nothing would ever refresh.
fn exported_cycles(
    leave_reminders_enabled: bool,
    predicted_start_enabled: bool,
) -> Vec<&'static str> {
    let mut cycles = vec![
        LINE_STATUS_CYCLE,
        HELD_RELEASE_CYCLE,
        FORWARD_QUEUE_CYCLE,
        SKIP_CHECK_CYCLE,
        TEMPLATE_SWEEP_CYCLE,
        GRANT_NOTICE_CYCLE,
        JOURNEY_BREAKS_CYCLE,
        CANCEL_REASON_CYCLE,
    ];
    if predicted_start_enabled {
        cycles.push(PREDICTED_START_CYCLE);
    }
    if leave_reminders_enabled {
        cycles.push(LEAVE_REMINDER_CYCLE);
    }
    cycles
}

/// The Postgres pool size when `DATABASE_MAX_CONNECTIONS` is unset.
const DB_POOL_SIZE: u32 = 5;

/// What `--print-config-defaults` prints (`ds_runtime::service_args`).
fn config_defaults() -> ds_runtime::service_args::ConfigDefaults {
    ds_runtime::service_args::ConfigDefaults::for_config::<Config>("notifier")
        .postgres_pool(DB_POOL_SIZE)
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    ds_runtime::service_args::exit_if_print_config_defaults(config_defaults);
    ds_runtime::logging::exit_code(run().await)
}

#[expect(
    clippy::too_many_lines,
    reason = "long but linear; splitting it would scatter its shared state across helpers"
)]
async fn run() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    let config = Config::parse();

    // Fail fast on a zero poll interval -- `tokio::time::interval` below
    // panics outright on a zero `Duration` with no context at all; see
    // `Config::validate`'s own doc comment.
    config.validate()?;

    // Fail fast rather than silently no-op every cycle -- matches
    // crates/api/src/app.rs's existing `ensure!(!config.internal_token.is_empty(), ...)`
    // posture (see this plan's Error handling section).
    anyhow::ensure!(
        !config.vapid_private_key.is_empty(),
        "vapid_private_key (--vapid-private-key / VAPID_PRIVATE_KEY) must not be empty"
    );
    anyhow::ensure!(
        !config.vapid_public_key.is_empty(),
        "vapid_public_key (--vapid-public-key / VAPID_PUBLIC_KEY) must not be empty"
    );
    anyhow::ensure!(
        !config.vapid_subject.is_empty(),
        "vapid_subject (--vapid-subject / VAPID_SUBJECT) must not be empty"
    );

    ds_runtime::logging::init_with_filter(
        "notifier",
        ds_runtime::logging::EnvFilter::new(&config.log_level),
    );

    // Parse the private key once, in any accepted format, and refuse to
    // start on a key the configured public key does not belong to: every
    // existing subscription is bound to VAPID_PUBLIC_KEY, so signing with
    // anything else would fail every send. See `vapid_key`.
    let vapid_key = vapid_key::VapidKey::parse(config.vapid_private_key.expose())?;
    vapid_key.verify_public_key(&config.vapid_public_key)?;
    tracing::info!(
        format = vapid_key.format().as_str(),
        "VAPID private key loaded"
    );

    // A warning, not a refusal to start: some push services accept any
    // subject, so a running notifier may be delivering with this one.
    if !web_push::is_contact(&config.vapid_subject) {
        tracing::warn!(
            "VAPID_SUBJECT is not a mailto: or https: address (RFC 8292); some push services \
             refuse every push signed with it"
        );
    }

    if config.metrics_enabled {
        ds_runtime::metrics::install(config.metrics_port)?;
        ds_store::pool::register_metrics();
    }

    let (ready, progress) = health_http::spawn_worker(&config.health);
    // INF-5: wait for Postgres (e.g. still in crash recovery after a node
    // reboot) instead of exiting into CrashLoopBackOff. `/healthz` stays
    // 503 until this returns; `/livez` stays 200 while it retries.
    // application_name, statement/idle-in-transaction timeouts and a short
    // acquire_timeout; see `ds_runtime::pg`. ds_store's wrapper adds the
    // db_pool_* metrics.
    let pool = ds_store::pool::PoolSettings::from_env("distant-signal-notifier", DB_POOL_SIZE)?
        .connect_until_ready(config.database_url.expose(), Some(&progress))
        .await?;
    // The schema gate (spec §12.2): no loop and no readiness until the
    // schema and grants this build needs are there; exits after 15 minutes.
    ds_store::schema::wait_for_schema(&pool, ds_store::schema::DbRole::Notifier, Some(&progress))
        .await?;
    ready.store(true, std::sync::atomic::Ordering::Relaxed);

    // Sends run on this pool's workers, never inline in the loop below
    // (SVC-02): a cycle only decides and enqueues, so a slow or tarpitting
    // push endpoint can no longer hold up any cycle.
    let queue = PushQueue::start(
        PgBackend::new(
            pool.clone(),
            Pusher::new(vapid_key, &config.vapid_subject, config.push_ttl_secs),
        )
        .with_webhooks(config.webhook_delivery()?),
        config.push_queue_config(),
    );

    let cooldown = chrono::Duration::minutes(config.cooldown_minutes);
    let cursor_grace = chrono::Duration::seconds(config.cursor_grace_seconds);
    // notifier_cycles_total{cycle,result} and
    // notifier_last_success_timestamp_seconds{cycle}, read by the chart's
    // DistantSignalNotifierCycleFailing (see ds_runtime::metrics::register_cycle).
    // A switched-off cycle never runs, so it exports nothing: registering
    // it would leave its startup timestamp to go stale and fire the alert.
    let leave_reminders_enabled = config.leave_reminders_enabled;
    // 0 turns the predicted-late-start check off (its arm never runs).
    let predicted_start_enabled = config.predicted_start_poll_interval_secs > 0;
    for cycle in exported_cycles(leave_reminders_enabled, predicted_start_enabled) {
        ds_runtime::metrics::register_cycle("notifier", cycle);
    }
    leave_reminder::register_metrics();
    tracing::info!(
        enabled = config.leave_reminders_enabled,
        usual_train = config.leave_reminders_usual_train_enabled,
        "leave-by reminders (LEAVE_REMINDERS_ENABLED, LEAVE_REMINDERS_USUAL_TRAIN_ENABLED)"
    );
    let leave_settings = leave_reminder::LeaveReminderSettings {
        max_pushes: config.leave_reminders_max_pushes_per_occurrence,
        move_threshold: chrono::Duration::minutes(config.leave_reminders_move_threshold_minutes),
        ttl_cap_secs: config.leave_reminders_ttl_secs,
        default_delay_threshold_minutes: config.train_delay_threshold_minutes,
        usual_train: config.leave_reminders_usual_train_enabled,
    };
    break_notices::set_enabled(config.journey_break_notices_enabled);
    break_notices::register_metrics();
    hold::register_metrics();
    tracing::info!(
        enabled = config.journey_break_notices_enabled,
        "journey break notices (JOURNEY_BREAK_NOTICES_ENABLED)"
    );
    queries::register_line_history_metrics();
    queries::register_forward_queue_metrics();
    let line_history_max_age = config.line_history_max_age();
    tracing::info!(
        line_history_max_age_secs = config.line_history_max_age_secs,
        "line-status history rows older than this are skipped (0: off)"
    );
    let mut interval = poll_interval(config.poll_interval_secs);
    let mut forward_interval = poll_interval(config.forward_queue_poll_interval_secs);
    let mut skip_check_interval = poll_interval(config.skip_check_poll_interval_secs);
    let mut template_sweep_interval = poll_interval(config.template_sweep_poll_interval_secs);
    let mut journey_breaks_interval = poll_interval(config.journey_breaks_poll_interval_secs);
    let mut predicted_start_interval =
        poll_interval(config.predicted_start_poll_interval_secs.max(1));
    let mut leave_reminder_interval = poll_interval(config.leave_reminders_poll_interval_secs);
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);
    loop {
        // Every arm is one cycle; the wait for the next tick is idle time
        // (`Progress::idle`), so only a single cycle running past
        // PROGRESS_STALL_SECS reads as a stall. Cycles only read/write the
        // DB and hand pushes to `PushQueue::enqueue` (which never awaits),
        // so the chart's 900s window is far above any healthy cycle.
        progress.beat();
        tokio::select! {
            () = &mut shutdown => {
                tracing::info!("shutdown signal received; draining the push queue");
                break;
            }
            _ = progress.idle(interval.tick()) => {
                let result = run_cycle(
                    &pool,
                    &queue,
                    Utc::now(),
                    cooldown,
                    config.train_delay_threshold_minutes,
                    cursor_grace,
                    line_history_max_age,
                )
                .await;
                if let Err(err) = &result {
                    tracing::error!(error = format!("{err:#}"), "notifier cycle failed; will retry next interval");
                }
                ds_runtime::metrics::record_cycle("notifier", LINE_STATUS_CYCLE, result.is_ok());
                let result = hold::run_release_cycle(
                    &pool,
                    &queue,
                    Utc::now(),
                    config.train_delay_threshold_minutes,
                )
                .await;
                if let Err(err) = &result {
                    tracing::error!(error = format!("{err:#}"), "notifier held-push release failed; will retry next interval");
                }
                ds_runtime::metrics::record_cycle("notifier", HELD_RELEASE_CYCLE, result.is_ok());
            }
            _ = progress.idle(forward_interval.tick()) => {
                let result = run_forward_queue_cycle(
                    &pool,
                    &queue,
                    Utc::now(),
                    config.train_delay_threshold_minutes,
                    cursor_grace,
                )
                .await;
                if let Err(err) = &result {
                    tracing::error!(error = format!("{err:#}"), "notifier forward-queue cycle failed; will retry next interval");
                }
                ds_runtime::metrics::record_cycle("notifier", FORWARD_QUEUE_CYCLE, result.is_ok());
                prune_forward_queue(&pool, Utc::now()).await;
                sample_forward_queue(&pool, Utc::now()).await;
                let result =
                    cancel_reason::run_reason_followup_cycle(&pool, &queue, Utc::now()).await;
                if let Err(err) = &result {
                    tracing::error!(error = format!("{err:#}"), "notifier cancellation-reason cycle failed; will retry next interval");
                }
                ds_runtime::metrics::record_cycle("notifier", CANCEL_REASON_CYCLE, result.is_ok());
            }
            _ = progress.idle(skip_check_interval.tick()) => {
                let result = run_skip_check_cycle(&pool, &queue, Utc::now()).await;
                if let Err(err) = &result {
                    tracing::error!(error = format!("{err:#}"), "notifier skip-check cycle failed; will retry next interval");
                }
                ds_runtime::metrics::record_cycle("notifier", SKIP_CHECK_CYCLE, result.is_ok());
                // New delegated grants, then new personal API tokens: both
                // are account-access notices, recorded as one cycle.
                let result = match run_grant_notice_cycle(&pool, &queue, Utc::now()).await {
                    Ok(()) => run_token_notice_cycle(&pool, &queue, Utc::now()).await,
                    Err(err) => Err(err),
                };
                if let Err(err) = &result {
                    tracing::error!(error = format!("{err:#}"), "notifier grant-notice cycle failed; will retry next interval");
                }
                ds_runtime::metrics::record_cycle("notifier", GRANT_NOTICE_CYCLE, result.is_ok());
            }
            _ = progress.idle(template_sweep_interval.tick()) => {
                let result = run_template_sweep_cycle(
                    &pool,
                    &queue,
                    Utc::now(),
                    config.auto_commit_lead_minutes,
                    config.template_mint_evening_hour,
                )
                .await;
                if let Err(err) = &result {
                    tracing::error!(error = format!("{err:#}"), "notifier template-sweep cycle failed; will retry next interval");
                }
                ds_runtime::metrics::record_cycle("notifier", TEMPLATE_SWEEP_CYCLE, result.is_ok());
            }
            _ = progress.idle(journey_breaks_interval.tick()) => {
                let result = break_notices::run_break_notice_cycle(
                    &pool,
                    &queue,
                    Utc::now(),
                    config.train_delay_threshold_minutes,
                )
                .await;
                if let Err(err) = &result {
                    tracing::error!(error = format!("{err:#}"), "notifier journey-breaks cycle failed; will retry next interval");
                }
                ds_runtime::metrics::record_cycle("notifier", JOURNEY_BREAKS_CYCLE, result.is_ok());
            }
            _ = progress.idle(leave_reminder_interval.tick()), if leave_reminders_enabled => {
                let result = leave_reminder::run_leave_reminder_cycle(
                    &pool,
                    &queue,
                    Utc::now(),
                    leave_settings,
                )
                .await;
                if let Err(err) = &result {
                    tracing::error!(error = format!("{err:#}"), "notifier leave-reminder cycle failed; will retry next interval");
                }
                ds_runtime::metrics::record_cycle("notifier", LEAVE_REMINDER_CYCLE, result.is_ok());
            }
            _ = progress.idle(predicted_start_interval.tick()), if predicted_start_enabled => {
                let result = run_predicted_start_cycle(
                    &pool,
                    &queue,
                    Utc::now(),
                    config.train_delay_threshold_minutes,
                )
                .await;
                if let Err(err) = &result {
                    tracing::error!(error = format!("{err:#}"), "notifier predicted-start cycle failed; will retry next interval");
                }
                ds_runtime::metrics::record_cycle("notifier", PREDICTED_START_CYCLE, result.is_ok());
            }
        }
    }

    let report = queue
        .shutdown(Duration::from_secs(config.push_shutdown_grace_secs))
        .await;
    if report.drained {
        tracing::info!("push queue drained; exiting");
    } else {
        tracing::warn!(
            abandoned = report.abandoned,
            "push queue did not drain within push_shutdown_grace_secs; abandoned the rest \
             (not recorded as sent, so re-decided after restart if still in the poll window)"
        );
    }
    Ok(())
}

/// Resolves on SIGTERM (what Kubernetes sends) or Ctrl-C.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sigterm) => {
                tokio::select! {
                    _ = sigterm.recv() => {}
                    _ = tokio::signal::ctrl_c() => {}
                }
            }
            Err(err) => {
                tracing::warn!(
                    error = format!("{err:#}"),
                    "could not install a SIGTERM handler; Ctrl-C only"
                );
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// How a log line names a line. A custom line's id is tied to its owner, so it
/// is not logged.
fn log_line_id(line_id: &str) -> &str {
    if line_id.starts_with("custom-") {
        "custom"
    } else {
        line_id
    }
}

/// A line push's deep link: a transit line (`metrolink:blue`) opens its
/// tram line page, `/transit/metrolink/lines/blue` (transit spec §12.2);
/// every other line its National Rail or `TfL` line page.
fn line_url(line_id: &str) -> String {
    match common::transit::QualifiedLineId::parse(line_id) {
        Ok(id) => format!("/transit/{}/lines/{}", id.network(), id.line()),
        Err(_) => format!("/lines/{line_id}"),
    }
}

/// Hands one decided notification on through the quiet-hours step
/// (`hold::dispatch`): to the push queue, which never blocks (see
/// `push_queue`'s module doc for what happens when it refuses one), or to
/// `notification_holds` until the user's quiet hours end.
async fn enqueue_push(
    pool: &PgPool,
    queue: &Queue,
    user_id: &str,
    payload: NotificationPayload,
    delivered: Delivered,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    hold::dispatch(
        pool,
        queue,
        PushJob {
            user_id: user_id.to_string(),
            payload,
            delivered,
            decided_at: now,
        },
    )
    .await
}

async fn run_cycle(
    pool: &PgPool,
    queue: &Queue,
    now: DateTime<Utc>,
    cooldown: chrono::Duration,
    train_delay_threshold_minutes: i32,
    cursor_grace: chrono::Duration,
    line_history_max_age: Option<chrono::Duration>,
) -> anyhow::Result<()> {
    // --- Lines (Decision 2/3/5) ---
    let line_cursor = queries::read_cursor(pool, "line_status_history").await?;
    // Rows older than LINE_HISTORY_MAX_AGE_SECS are skipped but still
    // advance the cursor (ingest plan 3c.4).
    let (line_candidates, line_window) = queries::poll_line_candidates_with_max_age(
        pool,
        line_cursor.last_processed_id,
        queries::LINE_POLL_BATCH_ROWS,
        line_history_max_age,
    )
    .await?;
    // Only a line's newest transition may notify (`newest_candidate_per_line`).
    let line_candidates = queries::newest_candidate_per_line(line_candidates);

    for candidate in &line_candidates {
        // Mirrors `notify_train_candidates`'s own per-candidate log, and is
        // the only production read of `LineCandidate::id` now that the
        // watermark advances over every row POLLED rather than over the
        // candidate ids alone (see `queries::poll_line_candidates`) -- worth
        // keeping precisely because "which history row did this push come
        // from" is the first question asked when a notification looks wrong.
        tracing::debug!(
            line_status_history_id = candidate.id,
            line_id = log_line_id(&candidate.line_id),
            previous_rank = candidate.previous_rank,
            new_rank = candidate.new_rank,
            "line notification candidate"
        );
        let user_ids = queries::pinned_users_for_line(pool, &candidate.line_id).await?;
        for user_id in user_ids {
            let state =
                queries::line_notification_state(pool, &user_id, &candidate.line_id).await?;
            let (last_notified_rank, last_notified_at) = match state {
                Some((rank, at)) => (Some(rank), Some(at)),
                None => (None, None),
            };
            let decision = decision::decide_user_notification(
                candidate.previous_rank,
                candidate.new_rank,
                last_notified_rank,
                last_notified_at,
                now,
                cooldown,
            );
            if decision != decision::NotifyDecision::NotifyNow {
                continue;
            }

            let payload = NotificationPayload {
                title: "Line status changed".to_string(),
                body: format!("{} has a new status.", candidate.line_id),
                url: line_url(&candidate.line_id),
                tag: format!("line-{}", candidate.line_id),
                renotify: false,
            };
            enqueue_push(
                pool,
                queue,
                &user_id,
                payload,
                Delivered::Line {
                    line_id: candidate.line_id.clone(),
                    rank: candidate.new_rank,
                },
                now,
            )
            .await?;
        }
    }
    queries::advance_cursor_with_grace_bounded(
        pool,
        "line_status_history",
        &line_cursor,
        line_window,
        now,
        cursor_grace,
    )
    .await?;
    // A de-escalation the cooldown held back, now that it has passed.
    line_recheck::recheck_deferred_deescalations(pool, queue, now, cooldown).await?;

    // --- Trains (Decision 4) ---
    let train_cursor = queries::read_cursor(pool, "train_movement_events").await?;
    let (train_candidates, train_window) = queries::poll_train_candidates(
        pool,
        train_cursor.last_processed_id,
        train_delay_threshold_minutes,
        queries::TRAIN_POLL_BATCH_ROWS,
    )
    .await?;
    notify_train_candidates(pool, queue, &train_candidates, now).await?;
    queries::advance_cursor_with_grace_bounded(
        pool,
        "train_movement_events",
        &train_cursor,
        train_window,
        now,
        cursor_grace,
    )
    .await?;

    Ok(())
}

/// The train-notification-sending body shared by `run_cycle`'s own
/// `train_movement_events` poll AND `run_forward_queue_cycle`'s faster
/// `notifier_forward_queue` poll (Task 18) -- ONE decision path fed by two
/// inputs, never a second, divergent copy of the cooldown/escalation send
/// logic (per the design spec's own §6 non-goal on redesigning escalation
/// logic).
async fn notify_train_candidates(
    pool: &PgPool,
    queue: &Queue,
    candidates: &[queries::TrainCandidate],
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    for candidate in candidates {
        tracing::info!(
            trains_id = candidate.trains_id,
            previous_rank = candidate.previous_rank,
            new_rank = candidate.new_rank,
            "train notification candidate"
        );
        // The state row can vanish between the candidate poll and here (the
        // aggregator's trains prune cascades to it). That is a data
        // condition, not a failed cycle: skip this candidate instead of
        // aborting the cycle before its cursor advance (DB2-27).
        // The status is re-read (the row can vanish, see below); the delay is
        // the candidate's own, at the subscriber's stop on public times.
        let delay_minutes = candidate.delay_minutes;
        let Some((status, _working_delay_minutes)) =
            current_train_state(pool, candidate.trains_id).await?
        else {
            tracing::warn!(
                trains_id = candidate.trains_id,
                "train_current_state row disappeared before the notification was built; skipping"
            );
            continue;
        };
        // One push per user per train (mid-journey changes spec §6.3): an
        // open break on a journey using this train owns its push.
        if break_notices::enabled()
            && break_notices::break_owns_train(
                pool,
                &candidate.user_id,
                candidate.tracked_train_id,
                now,
            )
            .await?
        {
            tracing::info!(
                trains_id = candidate.trains_id,
                "train push deferred to the journey's break notice"
            );
            continue;
        }
        let journey_context =
            queries::journey_leg_for_train_subscription(pool, candidate.tracked_train_id).await?;
        // Where the train now runs and why (DS-184, `cancel_reason`).
        let cancel_copy = if status == "cancelled" {
            let summary = cancel_reason::summary_for_train(pool, candidate.trains_id).await;
            Some(cancel_reason::CancelCopy::from_summary(summary.as_ref()))
        } else {
            None
        };
        let from_station = queries::irish_from_station(pool, candidate.tracked_train_id).await?;
        let payload = build_train_notification_payload(
            &candidate.tracked_train_public_id,
            &status,
            delay_minutes,
            journey_context.as_ref(),
            cancel_copy.as_ref(),
            from_station.as_deref(),
        );
        // Without its reason yet, the push may get one follow-up.
        let awaiting_reason = cancel_copy.as_ref().is_some_and(|c| c.reason.is_none());
        enqueue_push(
            pool,
            queue,
            &candidate.user_id,
            payload,
            Delivered::Train {
                tracked_train_id: candidate.tracked_train_id,
                status,
                delay_minutes,
                awaiting_reason,
            },
            now,
        )
        .await?;
    }
    Ok(())
}

/// A station in push copy: its name, else its code. Push text is short, so
/// "Name" rather than the site's "Name (CODE)"; see docs/style-guide.md,
/// "Journey names".
fn push_station(crs: &str, name: Option<&str>) -> String {
    name.filter(|name| !name.trim().is_empty())
        .unwrap_or(crs)
        .to_string()
}

/// "York to Newcastle", or `None` without both ends. Like the site's
/// `routeLabel`, both ends degrade to codes together ("YRK to NCL") rather
/// than mixing a name with a bare code.
fn push_route(
    origin_crs: Option<&str>,
    origin_name: Option<&str>,
    destination_crs: Option<&str>,
    destination_name: Option<&str>,
) -> Option<String> {
    let (origin_crs, destination_crs) = (origin_crs?, destination_crs?);
    let named = |name: Option<&str>| name.is_some_and(|name| !name.trim().is_empty());
    Some(if named(origin_name) && named(destination_name) {
        format!(
            "{} to {}",
            push_station(origin_crs, origin_name),
            push_station(destination_crs, destination_name)
        )
    } else {
        format!("{origin_crs} to {destination_crs}")
    })
}

/// How a push names a whole journey: its custom name in quotes, else
/// "your journey to <where it ends>" (the LAST leg's destination, the
/// site's naming rule), else "your journey".
fn push_journey_label(ctx: &queries::JourneyLegContext) -> String {
    if let Some(name) = ctx
        .journey_name
        .as_deref()
        .map(str::trim)
        .filter(|n| !n.is_empty())
    {
        return format!("'{name}'");
    }
    match ctx.journey_destination_crs.as_deref() {
        Some(crs) => format!(
            "your journey to {}",
            push_station(crs, ctx.journey_destination_name.as_deref())
        ),
        None => "your journey".to_string(),
    }
}

/// Builds the delay/cancellation `NotificationPayload` -- journey/leg-aware
/// when `journey_context` names a genuine multi-leg journey (`total_legs >
/// 1`), otherwise byte-for-byte today's plain copy (Judgment Call 5). CRS
/// codes, not resolved station names, in the multi-leg body (Judgment
/// Call 6). Extracted out of `notify_train_candidates` as its own pure
/// function so this copy-building logic (the ONLY thing §5.1 changes,
/// design spec's own framing) is independently testable without a database.
///
/// A cancellation is worded from `cancel_copy` (DS-184, `cancel_reason`):
/// "was cancelled", "terminates at York", "now starts from York" or "is
/// part cancelled", then "Reason: <text>." when the reason is known; `None`
/// words it as a plain cancellation.
///
/// `from_station` names the station an Iarnród Éireann train was tracked
/// from ([`queries::irish_from_station`]): its delay push says "Your train
/// from Dublin Connolly is delayed", since the train has no GB route to
/// name it by. `None` for every GB train.
fn build_train_notification_payload(
    tracked_train_public_id: &str,
    status: &str,
    delay_minutes: Option<i32>,
    journey_context: Option<&queries::JourneyLegContext>,
    cancel_copy: Option<&cancel_reason::CancelCopy>,
    from_station: Option<&str>,
) -> NotificationPayload {
    let is_cancelled = status == "cancelled";
    let plain = cancel_reason::CancelCopy::from_summary(None);
    let cancel = cancel_copy.unwrap_or(&plain);
    let reason = cancel.reason_sentence();

    let multi_leg = journey_context.filter(|ctx| ctx.total_legs > 1);
    let Some(ctx) = multi_leg else {
        // Fallback: no journey_legs row, or a trivial one-leg journey --
        // today's copy/URL, with the cancellation's place and reason.
        return NotificationPayload {
            title: match (is_cancelled, from_station) {
                (true, _) => format!("Your train {}", cancel.predicate()),
                (false, Some(from)) => format!("Your train from {from} is delayed"),
                (false, None) => "Your train is delayed".to_string(),
            },
            body: match delay_minutes {
                Some(minutes) if !is_cancelled => {
                    format!("Now running about {minutes} minutes late.")
                }
                _ => reason
                    .filter(|_| is_cancelled)
                    .unwrap_or_else(|| "Check the latest status.".to_string()),
            },
            url: push_ids::train_url(tracked_train_public_id),
            tag: push_ids::train_tag(tracked_train_public_id),
            renotify: false,
        };
    };

    let journey_label = push_journey_label(ctx);
    let route = push_route(
        ctx.origin_crs.as_deref(),
        ctx.origin_name.as_deref(),
        ctx.destination_crs.as_deref(),
        ctx.destination_name.as_deref(),
    );

    let title = if is_cancelled {
        format!(
            "Leg {} of {journey_label} {}",
            ctx.leg_position,
            cancel.predicate()
        )
    } else {
        format!("Leg {} of {journey_label} is delayed", ctx.leg_position)
    };
    let with_reason = |sentence: String| match &reason {
        Some(reason) => format!("{sentence} {reason}"),
        None => sentence,
    };
    let body = match (is_cancelled, delay_minutes, &route) {
        (true, _, Some(route)) => {
            with_reason(format!("The {route} service {}.", cancel.predicate()))
        }
        (true, _, None) => with_reason(format!("This service {}.", cancel.predicate())),
        (false, Some(minutes), Some(route)) => {
            format!("{route}, now running about {minutes} minutes late.")
        }
        (false, Some(minutes), None) => format!("Now running about {minutes} minutes late."),
        (false, None, _) => "Check the latest status.".to_string(),
    };

    NotificationPayload {
        title,
        body,
        url: format!("/journeys/{}", ctx.journey_public_id),
        tag: push_ids::train_tag(tracked_train_public_id), // still the same underlying tracked-train row
        renotify: false,
    }
}

/// The predicted-late-start check (DS-127, spec decision Q2): pushes a
/// high-confidence predicted late start at or above the delay threshold,
/// once, to each subscriber with notifications on. It is recorded as a
/// delay push for an `awaiting_activation` train, so the escalation-only
/// rule then keeps the delay push for the same lateness from repeating it.
async fn run_predicted_start_cycle(
    pool: &PgPool,
    queue: &Queue,
    now: DateTime<Utc>,
    delay_threshold_minutes: i32,
) -> anyhow::Result<()> {
    let candidates =
        predicted_start_pushes(pool, delay_threshold_minutes, now, break_notices::enabled())
            .await?;
    for candidate in candidates {
        tracing::info!(
            trains_id = candidate.trains_id,
            previous_rank = candidate.previous_rank,
            late_minutes = candidate.late_minutes,
            "predicted late start notification candidate"
        );
        let journey_context =
            queries::journey_leg_for_train_subscription(pool, candidate.tracked_train_id).await?;
        let payload = build_predicted_start_payload(
            &candidate.tracked_train_public_id,
            candidate.late_minutes,
            journey_context.as_ref(),
        );
        enqueue_push(
            pool,
            queue,
            &candidate.user_id,
            payload,
            Delivered::Train {
                tracked_train_id: candidate.tracked_train_id,
                status: "awaiting_activation".to_string(),
                delay_minutes: Some(candidate.late_minutes),
                awaiting_reason: false,
            },
            now,
        )
        .await?;
    }
    Ok(())
}

/// The predicted late starts to push this cycle. One push per user per
/// train (mid-journey changes spec §6.3) holds here as on the delay path:
/// with break notices on (`defer_to_breaks`), an open break on a journey
/// using the train owns its push, so the break notice is the only one.
async fn predicted_start_pushes(
    pool: &PgPool,
    delay_threshold_minutes: i32,
    now: DateTime<Utc>,
    defer_to_breaks: bool,
) -> anyhow::Result<Vec<queries::PredictedStartCandidate>> {
    let candidates =
        queries::predicted_start_candidates(pool, delay_threshold_minutes, now).await?;
    if !defer_to_breaks {
        return Ok(candidates);
    }
    let mut pushes = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        if break_notices::break_owns_train(
            pool,
            &candidate.user_id,
            candidate.tracked_train_id,
            now,
        )
        .await?
        {
            tracing::info!(
                trains_id = candidate.trains_id,
                "predicted-start push deferred to the journey's break notice"
            );
            continue;
        }
        pushes.push(candidate);
    }
    Ok(pushes)
}

/// The predicted-late-start push (DS-127). Worded as an expectation, with
/// why ("the incoming train is running late"), never as a fact. Same URL
/// and tag as the delay push, so a later delay or cancellation push
/// replaces it on the device.
fn build_predicted_start_payload(
    tracked_train_public_id: &str,
    late_minutes: i32,
    journey_context: Option<&queries::JourneyLegContext>,
) -> NotificationPayload {
    let body_tail = format!(
        "expected to start about {late_minutes} minutes late: the incoming train is running late."
    );
    let tag = push_ids::train_tag(tracked_train_public_id);
    let Some(ctx) = journey_context.filter(|ctx| ctx.total_legs > 1) else {
        return NotificationPayload {
            title: "Your train may start late".to_string(),
            body: format!("It is {body_tail}"),
            url: push_ids::train_url(tracked_train_public_id),
            tag,
            renotify: false,
        };
    };
    let journey_label = push_journey_label(ctx);
    let route = push_route(
        ctx.origin_crs.as_deref(),
        ctx.origin_name.as_deref(),
        ctx.destination_crs.as_deref(),
        ctx.destination_name.as_deref(),
    );
    NotificationPayload {
        title: format!("Leg {} of {journey_label} may start late", ctx.leg_position),
        body: match route {
            Some(route) => format!("The {route} service is {body_tail}"),
            None => format!("It is {body_tail}"),
        },
        url: format!("/journeys/{}", ctx.journey_public_id),
        tag,
        renotify: false,
    }
}

/// The forward queue's own, faster-cadence cycle (Task 17/18) -- a second
/// INPUT into `notify_train_candidates`'s same cooldown/escalation logic,
/// never a second decision path. Advances its own `notifier_cursor` row
/// (name `"notifier_forward_queue"`), independent of `run_cycle`'s own
/// `"train_movement_events"` cursor.
async fn run_forward_queue_cycle(
    pool: &PgPool,
    queue: &Queue,
    now: DateTime<Utc>,
    train_delay_threshold_minutes: i32,
    cursor_grace: chrono::Duration,
) -> anyhow::Result<()> {
    let cursor = queries::read_cursor(pool, "notifier_forward_queue").await?;
    let (touched_trains_ids, window) = queries::poll_forward_queue(
        pool,
        cursor.last_processed_id,
        queries::FORWARD_QUEUE_POLL_BATCH_ROWS,
    )
    .await?;
    for trains_id in touched_trains_ids {
        let candidates =
            queries::candidates_for_trains_id(pool, trains_id, train_delay_threshold_minutes)
                .await?;
        notify_train_candidates(pool, queue, &candidates, now).await?;
    }
    queries::advance_cursor_with_grace_bounded(
        pool,
        "notifier_forward_queue",
        &cursor,
        window,
        now,
        cursor_grace,
    )
    .await?;
    Ok(())
}

/// Deletes the consumed forward-queue rows older than
/// [`queries::FORWARD_QUEUE_CONSUMED_KEEP`] after a cycle. A failure only
/// logs: the rows wait for the next cycle, and nothing depends on it.
async fn prune_forward_queue(pool: &PgPool, now: DateTime<Utc>) {
    if let Err(err) =
        queries::prune_consumed_forward_queue(pool, now, queries::FORWARD_QUEUE_CONSUMED_KEEP).await
    {
        tracing::warn!(
            error = format!("{err:#}"),
            "could not prune notifier_forward_queue's consumed rows"
        );
    }
}

/// Samples `notifier_forward_queue`'s size and oldest unconsumed row into
/// `notifier_forward_queue_rows` / `notifier_forward_queue_oldest_age_seconds`
/// (see [`queries::FORWARD_QUEUE_ROWS_METRIC`]) after every forward-queue
/// cycle, whatever its result. A failed read only logs and leaves the
/// gauges at their last value: it is not part of forwarding, and a database
/// that refuses this also fails the cycle, which
/// `DistantSignalNotifierCycleFailing` already covers.
async fn sample_forward_queue(pool: &PgPool, now: DateTime<Utc>) {
    match queries::forward_queue_stats(pool).await {
        Ok(stats) => queries::publish_forward_queue_stats(&stats, now),
        Err(err) => {
            tracing::warn!(
                error = format!("{err:#}"),
                "could not read notifier_forward_queue's size; gauges keep their last value"
            );
        }
    }
}

/// The station-skip check's own cycle (Task 9, §5.2) -- a full poll of
/// today's committed journey legs every `skip_check_poll_interval_secs`,
/// not cursor/watermark-based (see `config.rs`'s own doc comment on why).
/// Each leg is judged independently against its own
/// `journey_leg_notification_state` row -- `decide_skip_notification`'s
/// escalation-only shape, same discipline as every other notification path
/// in this crate: state is written only after a successful send.
///
/// `now` is INJECTED, not read from the clock inside here -- same
/// convention `run_template_sweep_cycle` already establishes (see its own
/// doc comment), needed here for the same reason: which day's committed
/// legs this cycle checks is now a direct function of `now`'s London-local
/// date (see below), so that has to be controllable from a test.
/// The push a new delegated-access grant sends to each of the user's
/// devices: who can now do what, and where to disconnect it.
fn grant_notice_payload(grant: &queries::NewGrantRow) -> NotificationPayload {
    let has = |scope: &str| grant.scopes.iter().any(|s| s == scope);
    let abilities: Vec<&str> = [
        ("journeys:write", "save"),
        ("journeys:read", "read"),
        ("journeys:delete", "delete"),
    ]
    .into_iter()
    .filter(|(scope, _)| has(scope))
    .map(|(_, verb)| verb)
    .collect();
    let journeys = match abilities.as_slice() {
        [] => None,
        [only] => Some(format!("{only} your journeys")),
        [first @ .., last] => Some(format!("{} and {last} your journeys", first.join(", "))),
    };
    // `preferences:read` (DS-153): read only.
    let settings = has("preferences:read").then_some("see your notification settings");
    let what = match (journeys, settings) {
        (Some(journeys), Some(settings)) => format!("{journeys}, and {settings}"),
        (Some(journeys), None) => journeys,
        (None, Some(settings)) => settings.to_string(),
        (None, None) => "use your journeys".to_string(),
    };
    NotificationPayload {
        title: format!("{} connected", grant.client_display_name),
        body: format!(
            "{} can now {what}. Not you? Disconnect it in Connected apps.",
            grant.client_display_name
        ),
        url: "/account/connected-apps".to_string(),
        tag: format!("grant-created-{}", grant.id),
        renotify: false,
    }
}

/// The push a new personal API token sends to each of the user's devices
/// (docs/specs/personal-api-tokens.md §15 decision 3): which token, and
/// where to revoke it if the user did not create it.
fn token_notice_payload(token: &queries::NewTokenRow) -> NotificationPayload {
    NotificationPayload {
        title: "New API token created".to_string(),
        body: format!(
            "A personal API token called \"{}\" can now read your Distant Signal data. \
             Not you? Revoke it in Connected apps.",
            token.name
        ),
        url: "/account/connected-apps".to_string(),
        tag: format!("token-created-{}", token.id),
        renotify: false,
    }
}

/// Enqueues one notice per user for the oldest unrevoked personal API
/// token whose notice has not gone out, the same way as
/// [`run_grant_notice_cycle`]. Runs in the grant notice's cycle.
async fn run_token_notice_cycle(
    pool: &PgPool,
    queue: &Queue,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    for token in queries::poll_new_tokens(pool, GRANT_NOTICE_BATCH).await? {
        enqueue_push(
            pool,
            queue,
            &token.user_id,
            token_notice_payload(&token),
            Delivered::TokenCreated { token_id: token.id },
            now,
        )
        .await?;
    }
    Ok(())
}

/// Enqueues one notice per user for the oldest active grant whose notice
/// has not gone out, whatever its age. A worker records `push_notified_at`
/// once it is delivered (or the user has no push subscription), so each
/// grant gets exactly one notice; a failed or dropped send is decided again
/// next cycle, and a user's next grant waits for the next cycle.
async fn run_grant_notice_cycle(
    pool: &PgPool,
    queue: &Queue,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    for grant in queries::poll_new_grants(pool, GRANT_NOTICE_BATCH).await? {
        enqueue_push(
            pool,
            queue,
            &grant.user_id,
            grant_notice_payload(&grant),
            Delivered::GrantCreated { grant_id: grant.id },
            now,
        )
        .await?;
    }
    Ok(())
}

async fn run_skip_check_cycle(
    pool: &PgPool,
    queue: &Queue,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    // London-local calendar date, NOT `now.date_naive()` (bare UTC) --
    // `journey_legs.service_date` is always a London-local calendar date
    // (same convention `run_template_sweep_cycle` already establishes for
    // `today` above), so during the UTC/London date-boundary gap (BST,
    // UTC+1: 00:00-01:00 London is still "yesterday" in UTC) a bare-UTC
    // `today` checked the WRONG day's legs for up to an hour after London
    // midnight -- this cycle's own 90-second-default poll would then find
    // zero committed legs for the correct (London) day and silently skip
    // every skip-check for that hour, exactly the same recurring
    // UTC-vs-London-date bug class already fixed for
    // `routes::trains`'s own `london_now` split.
    let today = common::zone::london_date(now);
    let legs = queries::list_committed_legs_for_today(pool, today).await?;

    // A leg that keeps failing must not cost the legs after it their pushes.
    let mut failures = LegFailures::new("skipped-stop check");
    for leg in &legs {
        check_skipped_stop(pool, queue, leg, now)
            .await
            .or_else(|err| failures.next_leg(err, "skipped stop", leg.journey_leg_id))?;
    }
    failures.finish()
}

/// [`run_skip_check_cycle`] for one leg: tells its owner when a stop at
/// either end of it is newly skipped.
async fn check_skipped_stop(
    pool: &PgPool,
    queue: &Queue,
    leg: &queries::CommittedLeg,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    let is_skipped = skip_check::leg_is_skipped(pool, leg).await?;
    let was_skipped = queries::skip_notification_state(pool, &leg.user_id, leg.journey_leg_id)
        .await?
        .unwrap_or(false);

    // Mirrors notify_train_candidates's own tracing::info! on its
    // candidates -- also the only production (non-test) read of
    // CommittedLeg::trains_id, which leg_is_skipped itself never needs
    // (it matches purely by CRS code, not by the shared physical-train
    // id), so this line is what keeps that field genuinely wired up
    // rather than dead outside of queries.rs's own tests.
    tracing::debug!(
        journey_leg_id = leg.journey_leg_id,
        trains_id = leg.trains_id,
        is_skipped,
        was_skipped,
        "skip-check leg evaluated"
    );

    if decision::decide_skip_notification(was_skipped, is_skipped)
        != decision::NotifyDecision::NotifyNow
    {
        return Ok(());
    }
    // One push per user per train (mid-journey changes spec §6.3): a
    // break the train triggered that already says it no longer stops
    // where planned is this push (review finding N3,
    // `break_notices::skipped_stop_break`).
    if break_notices::enabled() {
        let state =
            break_notices::train_break_state(pool, &leg.user_id, leg.tracked_train_id, now).await?;
        let deferral = break_notices::skipped_stop_break(&state);
        if deferral != break_notices::SkippedStopBreak::None {
            if deferral == break_notices::SkippedStopBreak::Told {
                queries::upsert_skip_notification_state(
                    pool,
                    &leg.user_id,
                    leg.journey_leg_id,
                    true,
                    now,
                )
                .await?;
            }
            tracing::info!(
                journey_leg_id = leg.journey_leg_id,
                "skipped-stop push deferred to the journey's break notice"
            );
            return Ok(());
        }
    }

    let payload = NotificationPayload {
        title: "A stop on your journey is being skipped".to_string(),
        body: format!(
            "Your service between {} and {} is no longer calling at one of those stops today.",
            push_station(&leg.origin_crs, leg.origin_name.as_deref()),
            push_station(&leg.destination_crs, leg.destination_name.as_deref())
        ),
        url: format!("/journeys/{}", leg.journey_public_id),
        tag: push_ids::leg_skip_tag(&leg.journey_leg_public_id),
        renotify: false,
    };

    enqueue_push(
        pool,
        queue,
        &leg.user_id,
        payload,
        Delivered::SkippedStop {
            journey_leg_id: leg.journey_leg_id,
        },
        now,
    )
    .await?;
    Ok(())
}

/// The recurring-journey materialization sweep's own cycle (Task 4/5,
/// spec §3.1-3.2). "Today" is a plain Europe/London calendar date (see
/// this plan's Architecture section for why not a rail day) -- computed
/// once per tick from `now` and used for all three stages (mint,
/// auto-commit, manual reminder). From `evening_hour` (London) stage 1
/// also mints tomorrow's occurrences, so a regular journey shows under
/// "Upcoming" the evening before (regular journeys design §4.3); stages 2
/// and 3 still only look at today, so tomorrow's legs commit and remind on
/// the day. Today is minted on every tick as well, which catches a
/// template made or resumed after the evening tick.
///
/// `now` is INJECTED, not read from the clock inside here -- the same
/// convention `api::data::reconciliation::retry_schedule_enrichment_for_nr_primary_trains`
/// and `train_tracking::validate_pin(pin, now)` already establish in this
/// workspace. Which candidate this sweep commits a leg to is now a direct
/// function of the time of day it runs at (see
/// `decision::commit_check_window`), so that time of day has to be
/// controllable from a test rather than being whatever the clock happened to
/// read while the suite ran.
async fn run_template_sweep_cycle(
    pool: &PgPool,
    queue: &Queue,
    now: DateTime<Utc>,
    auto_commit_lead_minutes: i64,
    evening_hour: u32,
) -> anyhow::Result<()> {
    let (today, tomorrow) = decision::template_mint_dates(now, evening_hour);
    // One person's failure costs nobody else their reminder: it is told at
    // the end.
    let mut failures = LegFailures::new("template sweep");

    // --- Stage 1: mint due occurrences (today, and tomorrow from the evening) ---
    for date in std::iter::once(today).chain(tomorrow) {
        mint_due_occurrences(pool, date, &mut failures).await?;
    }

    // --- Stage 2: commit-check due unmatched auto legs ---
    for leg in queries::unmatched_auto_legs_for_commit_check(pool, today).await? {
        commit_check_leg(pool, queue, &leg, now, auto_commit_lead_minutes)
            .await
            .or_else(|err| failures.next_leg(err, "commit-check", leg.journey_leg_id))?;
    }

    // --- Stage 2b: regular journeys the api's plan sweep found no way for ---
    notify_no_service_target_legs(
        pool,
        queue,
        now,
        today,
        auto_commit_lead_minutes,
        &mut failures,
    )
    .await?;

    // --- Stage 3: remind 'manual' legs to pick a train ---
    remind_manual_legs(
        pool,
        queue,
        now,
        today,
        auto_commit_lead_minutes,
        &mut failures,
    )
    .await?;
    failures.finish()
}

/// Stage 2 of [`run_template_sweep_cycle`] for one leg: commits it to a
/// train once it is due, or says that there is none.
async fn commit_check_leg(
    pool: &PgPool,
    queue: &Queue,
    leg: &queries::CommitCheckLeg,
    now: DateTime<Utc>,
    lead_minutes: i64,
) -> anyhow::Result<()> {
    // A template leg is allowed to carry no time window at all (see
    // `api::data::journey_templates::validate_template_leg`'s own doc
    // comment) -- `unmatched_auto_legs_for_commit_check` does not filter
    // such a leg out, so any subset of the four bounds can be `None`
    // here. `decision::commit_check_window` classifies that subset;
    // read its doc comment for the "due from midnight, so committed to
    // an overnight train at the first tick after midnight" bug that
    // replaced `unwrap_or(NaiveTime::MIN)` with this.
    let window = decision::commit_check_window(
        leg.depart_after,
        leg.depart_before,
        leg.arrive_after,
        leg.arrive_before,
    );
    // Fully open: no stated time, so nothing to pick against but the
    // clock, and the first hourly tick of the day would commit it to
    // the first train of the day (DS-375). Left unmatched instead, as
    // if the template were 'manual'; the website asks for a time, and
    // the api refuses 'auto' for such a leg from now on.
    let Some(bound) = window.due_check_bound() else {
        return Ok(());
    };
    let Some(due_bound_utc) = london_to_utc(leg.service_date.and_time(bound)) else {
        return Ok(()); // nonexistent local time (spring-forward gap) -- best-effort, skip this tick
    };
    if !decision::is_due_for_commit_check(now, due_bound_utc, lead_minutes) {
        return Ok(());
    }

    let candidates = queries::schedule_candidates_for_leg(
        pool,
        &leg.origin_crs,
        &leg.destination_crs,
        leg.service_date,
        leg.depart_after,
        leg.depart_before,
        leg.arrive_after,
        leg.arrive_before,
    )
    .await?;

    if candidates.is_empty() {
        // "No service was found" is only honest if we actually HAVE
        // today's timetable. Zero candidates against an unpublished day
        // (a fresh environment, a schedule-reference outage, a late CIF
        // delivery) is indistinguishable at this point from zero
        // candidates against a real, complete timetable -- and this
        // notification fires AT MOST ONCE per leg, ever
        // (`decide_unmatched_notification`), so a false one sent now
        // permanently silences the genuine one a real problem would
        // warrant later this morning. Same "an empty result set can't
        // tell you which of the two it is, so probe the day" reasoning
        // `api::data::queries::schedule_destination_departures_published_for`
        // already encodes for its own 404-versus-`200 []` split.
        if !queries::schedule_published_for(pool, leg.service_date).await? {
            tracing::info!(
                journey_leg_id = leg.journey_leg_id,
                service_date = %leg.service_date,
                "no schedule published for this leg's service date yet; deferring the \
                 no-service-found determination to a later tick rather than notifying"
            );
            return Ok(());
        }
        // The owner turned "needs attention" pushes off (DS-153).
        if !leg.notify_attention {
            return Ok(());
        }
        let already_notified =
            queries::unmatched_notification_state(pool, &leg.user_id, leg.journey_leg_id)
                .await?
                .unwrap_or(false);
        if decision::decide_unmatched_notification(already_notified)
            != decision::NotifyDecision::NotifyNow
        {
            return Ok(());
        }
        enqueue_needs_attention(pool, queue, leg, now).await?;
        return Ok(());
    }

    let now_local = common::zone::london_time(now);
    // `(day_offset, scheduled)` per candidate, not bare `scheduled` --
    // `now_local` is always day_offset 0 here (this leg's
    // `service_date` is `today`, by the `unmatched_auto_legs_for_commit_check`
    // query's own scoping), so a genuine overnight candidate whose
    // `day_offset` regressed past midnight before reaching this leg's
    // origin must still compare correctly against it. See
    // `decision::pick_nearest_to_now_candidate`'s own doc comment.
    let day_offset_times: Vec<(u8, chrono::NaiveTime, bool)> = candidates
        .iter()
        .map(|c| (c.day_offset, c.scheduled, c.is_train))
        .collect();
    // A leg that names its own earliest time keeps nearest-to-now (an
    // already-departed candidate is a legitimate answer there -- the
    // sweep may just be running behind the window the user chose). A leg
    // with NO lower bound instead takes the next candidate still
    // upcoming, so "any train" can never resolve to one that has already
    // left. See `decision::commit_check_window`.
    // Trains first: a bus or ferry is timetable-only (no live alerts),
    // so it is chosen only when no train fits the leg at all.
    let winner_idx = if window.names_an_earliest_time() {
        decision::pick_preferring_trains(&day_offset_times, |times| {
            decision::pick_nearest_to_now_candidate(times, now_local)
        })
    } else {
        decision::pick_preferring_trains(&day_offset_times, |times| {
            decision::pick_next_upcoming_candidate(times, now_local)
        })
    };
    let Some(winner_idx) = winner_idx else {
        // Only reachable for an open-ended leg whose every candidate has
        // already departed (nearest-to-now is `None` for an empty slice
        // alone, already excluded above). Deliberately silent: candidates
        // DO exist for this route today, so this is not the
        // "no service found" case either -- there is simply nothing left
        // to board today, and nothing worth pushing about.
        tracing::debug!(
            journey_leg_id = leg.journey_leg_id,
            candidates = candidates.len(),
            "every candidate for this open-ended leg has already departed; leaving it \
             unmatched rather than committing it to a train that has left"
        );
        return Ok(());
    };
    let train_uid = &candidates[winner_idx].train_uid;

    // Enriching find-or-create, NOT the bare one: a bare `trains` row
    // leaves `origin_crs`/`destination_crs`/`scheduled_departure` NULL,
    // which `create_subscription_for_train` then copies (as NULLs) into
    // the new subscription's own `pin_*` columns -- and with
    // `pin_destination_crs` NULL, `skip_check::leg_is_skipped` has no
    // Darwin departure to match against, so station-skip detection could
    // never fire for an auto-committed leg at all. This is the
    // auto-commit path's counterpart to the enrichment the MANUAL pick
    // route already runs (`api::routes::journeys::post_leg_train` ->
    // `routes::train::enrich_shared_train`); see
    // `queries::find_or_create_train_with_cif_schedule` for why the
    // notifier does the CIF half itself rather than reaching into that
    // (unreachable, api-crate) function.
    let trains_id =
        queries::find_or_create_train_with_cif_schedule(pool, train_uid, leg.service_date).await?;
    // Subscribe-and-commit as ONE transaction: on the no-op path (the
    // user picked a train by hand at the same moment) the subscription
    // this would otherwise have left behind is rolled back with it,
    // instead of lingering and pushing notifications for a train they
    // never chose. See `queries::auto_commit_leg_to_train`.
    if queries::auto_commit_leg_to_train(pool, leg.journey_leg_id, trains_id, &leg.user_id)
        .await?
        .is_some()
    {
        tracing::info!(
            journey_leg_id = leg.journey_leg_id,
            train_uid,
            "auto-committed leg to its chosen candidate"
        );
    } else {
        tracing::warn!(
            journey_leg_id = leg.journey_leg_id,
            "leg was committed by a concurrent actor before this tick finished; rolled back \
         the subscription created for it rather than orphaning it"
        );
    }
    Ok(())
}

/// "Your regular journey needs attention" for one leg, once (the caller
/// checks `notify_attention` and the once-only rule): `Delivered::Unmatched`
/// records it, under the leg's unmatched tag.
async fn enqueue_needs_attention(
    pool: &PgPool,
    queue: &Queue,
    leg: &queries::CommitCheckLeg,
    now: DateTime<Utc>,
) -> anyhow::Result<()> {
    let payload = NotificationPayload {
        title: "Your regular journey needs attention".to_string(),
        body: needs_attention_body(
            &push_route(
                Some(&leg.origin_crs),
                leg.origin_name.as_deref(),
                Some(&leg.destination_crs),
                leg.destination_name.as_deref(),
            )
            .unwrap_or_default(),
            leg,
        ),
        url: format!("/journeys/{}", leg.journey_public_id),
        tag: push_ids::leg_unmatched_tag(&leg.journey_leg_public_id),
        renotify: false,
    };
    enqueue_push(
        pool,
        queue,
        &leg.user_id,
        payload,
        Delivered::Unmatched {
            journey_leg_id: leg.journey_leg_id,
        },
        now,
    )
    .await
}

/// The "needs attention" text. The notifier searched the whole window of a leg
/// it looks for a train for itself. The api's plan sweep says `no_service` for a
/// regular journey also when trains still run: it only took off a withdrawn one,
/// the others have left or are cancelled, or none goes with the owner's edits.
/// So the text says that there are no trains only when the sweep does
/// (`CommitCheckLeg::no_trains`).
fn needs_attention_body(route: &str, leg: &queries::CommitCheckLeg) -> String {
    if leg.regular_plan_status.as_deref() != Some("no_service") {
        return format!("No {route} service was found for today within your usual window.");
    }
    if !leg.other_train_picked
        && let Some(none) = leg.no_trains()
        && let Some(text) = no_trains_body(leg, &none)
    {
        return text;
    }
    let what = if leg.other_train_picked {
        "the rest of your journey"
    } else {
        "your journey"
    };
    format!("We couldn't plan {what} today. Tap to pick a train for {route}.")
}

/// [`needs_attention_body`] when the timetable has no train for the regular
/// journey, with the time it was looked for and any other limit of the search:
/// trains may run at another time or another way. `None` for a target unknown
/// here, or when the regular journey's stations have changed since.
fn no_trains_body(leg: &queries::CommitCheckLeg, none: &queries::NoTrains) -> Option<String> {
    let searched = |station: Option<&str>, crs: &str| {
        station.is_some_and(|station| station.eq_ignore_ascii_case(crs))
    };
    if !searched(leg.template_origin_crs.as_deref(), &none.origin_crs)
        || !searched(
            leg.template_destination_crs.as_deref(),
            &none.destination_crs,
        )
    {
        return None;
    }
    let route = push_route(
        leg.template_origin_crs.as_deref(),
        leg.template_origin_name.as_deref(),
        leg.template_destination_crs.as_deref(),
        leg.template_destination_name.as_deref(),
    )?;
    let when = match none.target_kind.as_str() {
        "arrive_by" => "arrive by",
        "depart_after" => "leave after",
        _ => return None,
    };
    let time = none.target_time.format("%H:%M");
    let limits = if none.limited {
        " We kept to your limits on route, operators and changes."
    } else {
        ""
    };
    Some(format!(
        "We found no trains from {route} today that {when} {time}.{limits} Tap to see your \
         journey."
    ))
}

/// Stage 2b of [`run_template_sweep_cycle`] (regular journeys phase 3,
/// §6.5): templates with a target are planned by the api's plan sweep, not
/// stage 2, so their "needs attention" push reads the sweep's
/// `no_service` (decided only on a published day) instead of an empty
/// candidate list. One push a journey, for the first of its legs that is due:
/// the day is planned as one. Same push and tag as stage 2's, sent
/// from the same lead before the leg's window, in either mode (a remind
/// mode journey with no way there gets this instead of the pick reminder).
async fn notify_no_service_target_legs(
    pool: &PgPool,
    queue: &Queue,
    now: DateTime<Utc>,
    today: chrono::NaiveDate,
    lead_minutes: i64,
    failures: &mut LegFailures,
) -> anyhow::Result<()> {
    let mut told: Option<String> = None;
    for leg in queries::no_service_target_legs(pool, today).await? {
        if told.as_ref() == Some(&leg.journey_public_id) {
            continue;
        }
        match notify_no_service_leg(pool, queue, &leg, now, lead_minutes).await {
            Ok(true) => told = Some(leg.journey_public_id),
            Ok(false) => {}
            Err(err) => failures.next_leg(err, "needs attention", leg.journey_leg_id)?,
        }
    }
    Ok(())
}

/// [`notify_no_service_target_legs`] for one leg: `true` when it was pushed.
async fn notify_no_service_leg(
    pool: &PgPool,
    queue: &Queue,
    leg: &queries::CommitCheckLeg,
    now: DateTime<Utc>,
    lead_minutes: i64,
) -> anyhow::Result<bool> {
    if !leg.notify_attention {
        return Ok(false);
    }
    let window = decision::commit_check_window(
        leg.depart_after,
        leg.depart_before,
        leg.arrive_after,
        leg.arrive_before,
    );
    let Some(bound) = window.due_check_bound() else {
        return Ok(false);
    };
    let Some(due_bound_utc) = london_to_utc(leg.service_date.and_time(bound)) else {
        return Ok(false);
    };
    if !decision::is_due_for_commit_check(now, due_bound_utc, lead_minutes) {
        return Ok(false);
    }
    enqueue_needs_attention(pool, queue, leg, now).await?;
    Ok(true)
}

/// Stage 1 of [`run_template_sweep_cycle`] for one service date: mints
/// every due template's occurrence. `materialize_due_template_occurrence`
/// is the idempotency key (one occurrence per template and date) and
/// honours the skip tombstones, so a second tick, or the same date minted
/// in the evening and again the next morning, mints nothing new.
async fn mint_due_occurrences(
    pool: &PgPool,
    date: chrono::NaiveDate,
    failures: &mut LegFailures,
) -> anyhow::Result<()> {
    for template in queries::due_templates_for(pool, date).await? {
        match queries::materialize_due_template_occurrence(
            pool,
            template.id,
            &template.user_id,
            date,
        )
        .await
        {
            Ok(Some(journey_id)) => {
                tracing::info!(
                    template_id = template.id,
                    journey_id,
                    service_date = %date,
                    "materialized a template occurrence"
                );
            }
            Ok(None) => {} // already materialized, skipped, or paused
            Err(err) if queries::is_lock_timeout(&err) => {
                tracing::warn!(template_id = template.id, service_date = %date, "something else holds the template's owner, as an account deletion does; will retry the occurrence next cycle");
            }
            Err(err) if leg_failures::database_failed(&err) => return Err(err),
            Err(err) => {
                failures.count();
                tracing::error!(error = format!("{err:#}"), template_id = template.id, service_date = %date, "failed to materialize template occurrence; will retry next cycle");
            }
        }
    }
    Ok(())
}

/// Stage 3 of [`run_template_sweep_cycle`]: the "pick your train" reminder
/// for today's unmatched legs of `'manual'` ("remind me, don't guess")
/// templates (design doc §3.3 and §4.2, Phase D). One push per leg, from
/// the same lead before the leg's window that `'auto'` commits at, until
/// the leg's latest stated time (`decision::decide_template_reminder`).
/// Deep-links to the journey, whose open leg card is the train picker.
///
/// Sent state is the leg's `last_notified_unmatched` (written by the push
/// worker on delivery, `Delivered::Unmatched`), shared with the `'auto'`
/// "needs attention" push: each tells the user the leg needs them, so a
/// leg gets one or the other, once. It shares that push's tag too, so a
/// device shows at most one. Quiet hours don't send it (`hold::gate`'s
/// `NotNow`): the next tick decides it again, while the window lasts.
/// A leg with no time at all has no window to remind ahead of and is
/// skipped; the website asks for a time. Off with `template_attention`.
async fn remind_manual_legs(
    pool: &PgPool,
    queue: &Queue,
    now: DateTime<Utc>,
    today: chrono::NaiveDate,
    lead_minutes: i64,
    failures: &mut LegFailures,
) -> anyhow::Result<()> {
    for leg in queries::unmatched_manual_legs_for_reminder(pool, today).await? {
        remind_manual_leg(pool, queue, &leg, now, lead_minutes)
            .await
            .or_else(|err| failures.next_leg(err, "pick reminder", leg.journey_leg_id))?;
    }
    Ok(())
}

/// [`remind_manual_legs`] for one leg.
async fn remind_manual_leg(
    pool: &PgPool,
    queue: &Queue,
    leg: &queries::CommitCheckLeg,
    now: DateTime<Utc>,
    lead_minutes: i64,
) -> anyhow::Result<()> {
    // No way there today: stage 2b's "needs attention" is the push.
    if !leg.notify_attention || leg.regular_plan_status.as_deref() == Some("no_service") {
        return Ok(());
    }
    let window = decision::commit_check_window(
        leg.depart_after,
        leg.depart_before,
        leg.arrive_after,
        leg.arrive_before,
    );
    let (Some(first), Some(last)) = (
        window.due_check_bound(),
        decision::latest_stated_time(
            leg.depart_after,
            leg.depart_before,
            leg.arrive_after,
            leg.arrive_before,
        ),
    ) else {
        return Ok(());
    };
    let (Some(first_utc), Some(last_utc)) = (
        london_to_utc(leg.service_date.and_time(first)),
        london_to_utc(leg.service_date.and_time(last)),
    ) else {
        return Ok(()); // a spring-forward gap: best effort, as stage 2
    };
    let already_notified =
        queries::unmatched_notification_state(pool, &leg.user_id, leg.journey_leg_id)
            .await?
            .unwrap_or(false);
    if decision::decide_template_reminder(now, first_utc, last_utc, lead_minutes, already_notified)
        != decision::NotifyDecision::NotifyNow
    {
        return Ok(());
    }
    let route = push_route(
        Some(&leg.origin_crs),
        leg.origin_name.as_deref(),
        Some(&leg.destination_crs),
        leg.destination_name.as_deref(),
    )
    .unwrap_or_default();
    let payload = NotificationPayload {
        title: "Pick today's train".to_string(),
        body: pick_reminder_body(&route, leg),
        url: pick_reminder_url(&leg.journey_public_id, leg.has_usual_itinerary),
        tag: push_ids::leg_unmatched_tag(&leg.journey_leg_public_id),
        renotify: false,
    };
    enqueue_push(
        pool,
        queue,
        &leg.user_id,
        payload,
        Delivered::Unmatched {
            journey_leg_id: leg.journey_leg_id,
        },
        now,
    )
    .await?;
    Ok(())
}

/// The pick reminder's text (regular journeys §6.5). With the api's plan
/// sweep's suggestion it names the train, honestly by why it was chosen:
/// "Pick your train for Woking to London Waterloo. Your usual 08:12 is on
/// today's timetable. Leave by 07:57 for it.", "The 08:14 is by your usual
/// train company, within 5 minutes of your usual." when the usual
/// operator's nearest train is not the usual one (a retime with a new
/// UID), or, when no usual train was found that day, "We couldn't find
/// your usual train today, so the 08:40 looks the best fit." ("closest"
/// means only the first of these, everywhere). The leave-by comes from the shared leave-by SQL (the station
/// buffer, the timetable's departure), and is left out when there is none:
/// no buffer, or the day's best train, which has no leave-by. Otherwise,
/// as before.
fn pick_reminder_body(route: &str, leg: &queries::CommitCheckLeg) -> String {
    let suggested = (leg.regular_plan_status.as_deref() == Some("suggested"))
        .then_some(leg.plan_departure)
        .flatten();
    let Some(departure) = suggested else {
        return format!("Your {route} journey is coming up. Tap to pick your train.");
    };
    let clock = |at: DateTime<Utc>| common::zone::london_local(at).format("%H:%M").to_string();
    match leg.plan_reason.as_deref() {
        Some("best") => format!(
            "Pick your train for {route}. We couldn't find your usual train today, so the {} \
             looks the best fit.",
            clock(departure)
        ),
        reason => {
            let time = clock(leg.plan_leave_by_departure.unwrap_or(departure));
            let which = if reason == Some("same_operator") {
                format!(
                    "The {time} is by your usual train company, within 5 minutes of your usual."
                )
            } else {
                format!("Your usual {time} is on today's timetable.")
            };
            match leg.plan_leave_by {
                Some(leave_by) => format!(
                    "Pick your train for {route}. {which} Leave by {} for it.",
                    clock(leave_by)
                ),
                None => format!("Pick your train for {route}. {which}"),
            }
        }
    }
}

/// The pick reminder's link: the journey, with `?pick=usual` when its
/// template has a usual itinerary, so the page puts the usual train first
/// (regular journeys design §4.3).
fn pick_reminder_url(journey_public_id: &str, has_usual_itinerary: bool) -> String {
    if has_usual_itinerary {
        format!("/journeys/{journey_public_id}?pick=usual")
    } else {
        format!("/journeys/{journey_public_id}")
    }
}

/// Resolves a `service_date` + local wall-clock TIME to the UTC instant it
/// names -- same `LocalResult` handling as
/// `crates/api::data::eta_blend::london_to_utc` (duplicated, per this
/// crate's crate-boundary constraint; that one is `pub(crate)` and
/// unreachable from here anyway).
fn london_to_utc(naive: chrono::NaiveDateTime) -> Option<DateTime<Utc>> {
    common::zone::london_to_utc_earliest(naive)
}

/// `None` when the train has no current-state row (any more).
async fn current_train_state(
    pool: &PgPool,
    trains_id: i64,
) -> anyhow::Result<Option<(String, Option<i32>)>> {
    use sqlx::Row;
    let row =
        sqlx::query("SELECT status, delay_minutes FROM train_current_state WHERE trains_id = $1")
            .bind(trains_id)
            .fetch_optional(pool)
            .await?;
    row.map(|row| Ok((row.try_get("status")?, row.try_get("delay_minutes")?)))
        .transpose()
}

/// Test-only drivers for the DB-gated cycle tests: run one cycle against a
/// fresh push queue (local-test sender), then wait for every push it
/// enqueued to finish -- so a test asserting a `*_notification_state` row
/// sees the worker's bookkeeping, exactly as a synchronous send used to
/// leave it.
#[cfg(test)]
mod drain_support {
    use super::*;

    pub(crate) fn test_queue(pool: &PgPool) -> Queue {
        PushQueue::start(
            PgBackend::new(
                pool.clone(),
                Pusher::for_local_tests(Duration::from_millis(500)),
            ),
            push_queue::PushQueueConfig {
                workers: 4,
                capacity: 64,
                per_user_in_flight: 2,
                per_user_queued: 16,
                prune_after_timeouts: 3,
            },
        )
    }

    /// Waits until `count` other connections to this database wait for a lock.
    pub(crate) async fn wait_for_lock_waiters(pool: &PgPool, count: i64) {
        for _ in 0..200 {
            let waiting: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM pg_stat_activity \
                 WHERE wait_event_type = 'Lock' AND datname = current_database() \
                   AND pid <> pg_backend_pid()",
            )
            .fetch_one(pool)
            .await
            .expect("read pg_stat_activity");
            if waiting >= count {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("nothing waited");
    }

    pub(crate) async fn drain(queue: Queue) {
        queue.wait_idle().await;
        let report = queue.shutdown(Duration::from_secs(5)).await;
        assert!(report.drained, "the test push queue must drain");
    }

    pub(crate) async fn cycle_and_drain(
        pool: &PgPool,
        now: DateTime<Utc>,
        cooldown: chrono::Duration,
        train_delay_threshold_minutes: i32,
        cursor_grace: chrono::Duration,
    ) -> anyhow::Result<()> {
        cycle_and_drain_with_max_age(
            pool,
            now,
            cooldown,
            train_delay_threshold_minutes,
            cursor_grace,
            None,
        )
        .await
    }

    /// [`cycle_and_drain`] with `LINE_HISTORY_MAX_AGE_SECS` (plan 3c.4).
    pub(crate) async fn cycle_and_drain_with_max_age(
        pool: &PgPool,
        now: DateTime<Utc>,
        cooldown: chrono::Duration,
        train_delay_threshold_minutes: i32,
        cursor_grace: chrono::Duration,
        line_history_max_age: Option<chrono::Duration>,
    ) -> anyhow::Result<()> {
        let queue = test_queue(pool);
        let result = run_cycle(
            pool,
            &queue,
            now,
            cooldown,
            train_delay_threshold_minutes,
            cursor_grace,
            line_history_max_age,
        )
        .await;
        drain(queue).await;
        result
    }

    /// One template sweep with the evening mint off (hour 24), as before
    /// it existed: these callers assert on today's occurrence alone.
    pub(crate) async fn sweep_and_drain(
        pool: &PgPool,
        now: DateTime<Utc>,
        auto_commit_lead_minutes: i64,
    ) -> anyhow::Result<()> {
        sweep_with_evening_mint_and_drain(pool, now, auto_commit_lead_minutes, 24).await
    }

    pub(crate) async fn sweep_with_evening_mint_and_drain(
        pool: &PgPool,
        now: DateTime<Utc>,
        auto_commit_lead_minutes: i64,
        evening_hour: u32,
    ) -> anyhow::Result<()> {
        let queue = test_queue(pool);
        let result =
            run_template_sweep_cycle(pool, &queue, now, auto_commit_lead_minutes, evening_hour)
                .await;
        drain(queue).await;
        result
    }

    pub(crate) async fn skip_check_and_drain(
        pool: &PgPool,
        now: DateTime<Utc>,
    ) -> anyhow::Result<()> {
        let queue = test_queue(pool);
        let result = run_skip_check_cycle(pool, &queue, now).await;
        drain(queue).await;
        result
    }
}

#[cfg(test)]
mod poll_interval_tests {
    use super::poll_interval;

    /// Regression for the "L1 -- `MissedTickBehavior::Burst` still default"
    /// finding: `poll_interval` backs all four of `main`'s independent
    /// `select!` intervals (`interval`/`forward_interval`/
    /// `skip_check_interval`/`template_sweep_interval`), so asserting it
    /// here covers all four -- each must opt into `Delay`, not leave
    /// `Burst` as the default, so an overrun cycle doesn't fire a burst of
    /// back-to-back catch-up cycles.
    #[tokio::test]
    async fn poll_interval_defaults_to_delay_not_burst_on_a_missed_tick() {
        let interval = poll_interval(60);
        assert_eq!(
            interval.missed_tick_behavior(),
            tokio::time::MissedTickBehavior::Delay
        );
    }
}

#[cfg(test)]
mod copy_tests {
    use super::*;

    #[test]
    fn a_transit_line_links_to_its_tram_line_page() {
        assert_eq!(line_url("metrolink:blue"), "/transit/metrolink/lines/blue");
        assert_eq!(line_url("northern"), "/lines/northern");
        assert_eq!(line_url("tfl-victoria"), "/lines/tfl-victoria");
    }

    /// `train_subscriptions.public_id` of the train tracked as 7.
    const TRAIN_PID: &str = "t_00000000000000000000000000000007";

    fn ctx(total_legs: i64, journey_name: Option<&str>) -> queries::JourneyLegContext {
        queries::JourneyLegContext {
            journey_public_id: "j_00000000000000000000000000000042".to_string(),
            journey_name: journey_name.map(str::to_string),
            leg_position: 2,
            total_legs,
            origin_crs: Some("WAV".to_string()),
            origin_name: Some("Wakefield Westgate".to_string()),
            destination_crs: Some("KGX".to_string()),
            destination_name: Some("London Kings Cross".to_string()),
            journey_destination_crs: Some("BTN".to_string()),
            journey_destination_name: Some("Brighton".to_string()),
        }
    }

    #[test]
    fn a_predicted_late_start_is_worded_as_an_expectation() {
        let payload = build_predicted_start_payload(TRAIN_PID, 12, None);
        assert_eq!(payload.title, "Your train may start late");
        assert_eq!(
            payload.body,
            "It is expected to start about 12 minutes late: the incoming train is running late."
        );
        assert_eq!(
            payload.url,
            "/train/by-id/t_00000000000000000000000000000007"
        );
        // The delay push's tag: a later delay or cancellation replaces it.
        assert_eq!(payload.tag, "train-t_00000000000000000000000000000007");

        let context = ctx(3, Some("Weekend in Edinburgh"));
        let payload = build_predicted_start_payload(TRAIN_PID, 12, Some(&context));
        assert_eq!(
            payload.title,
            "Leg 2 of 'Weekend in Edinburgh' may start late"
        );
        assert_eq!(
            payload.body,
            "The Wakefield Westgate to London Kings Cross service is expected to start about 12 \
             minutes late: the incoming train is running late."
        );
        assert_eq!(payload.url, "/journeys/j_00000000000000000000000000000042");
    }

    #[test]
    fn no_journey_context_falls_back_to_todays_exact_copy() {
        let payload =
            build_train_notification_payload(TRAIN_PID, "en_route", Some(18), None, None, None);
        assert_eq!(payload.title, "Your train is delayed");
        assert_eq!(payload.body, "Now running about 18 minutes late.");
        assert_eq!(
            payload.url,
            "/train/by-id/t_00000000000000000000000000000007"
        );
        assert_eq!(payload.tag, "train-t_00000000000000000000000000000007");
    }

    /// An Iarnród Éireann train's delay push names where it was tracked
    /// from (design §8); no station leaves today's copy.
    #[test]
    fn an_irish_delay_says_where_it_was_tracked_from() {
        let payload = build_train_notification_payload(
            TRAIN_PID,
            "en_route",
            Some(16),
            None,
            None,
            Some("Dublin Connolly"),
        );
        assert_eq!(payload.title, "Your train from Dublin Connolly is delayed");
        assert_eq!(payload.body, "Now running about 16 minutes late.");
        assert_eq!(
            payload.url,
            "/train/by-id/t_00000000000000000000000000000007"
        );
    }

    #[test]
    fn a_one_leg_journey_also_falls_back_to_todays_exact_copy() {
        let context = ctx(1, Some("Weekend in Edinburgh"));
        let payload = build_train_notification_payload(
            TRAIN_PID,
            "cancelled",
            None,
            Some(&context),
            None,
            None,
        );
        assert_eq!(payload.title, "Your train was cancelled");
        assert_eq!(
            payload.url,
            "/train/by-id/t_00000000000000000000000000000007"
        );
    }

    #[test]
    fn a_multi_leg_journey_names_the_leg_and_journey() {
        let context = ctx(3, Some("Weekend in Edinburgh"));
        let payload = build_train_notification_payload(
            TRAIN_PID,
            "en_route",
            Some(18),
            Some(&context),
            None,
            None,
        );
        assert_eq!(payload.title, "Leg 2 of 'Weekend in Edinburgh' is delayed");
        assert_eq!(
            payload.body,
            "Wakefield Westgate to London Kings Cross, now running about 18 minutes late."
        );
        assert_eq!(payload.url, "/journeys/j_00000000000000000000000000000042");
        assert_eq!(payload.tag, "train-t_00000000000000000000000000000007");
    }

    #[test]
    fn an_unnamed_multi_leg_journey_falls_back_to_a_generic_journey_label() {
        let context = ctx(2, None);
        let payload = build_train_notification_payload(
            TRAIN_PID,
            "en_route",
            Some(5),
            Some(&context),
            None,
            None,
        );
        assert_eq!(
            payload.title,
            "Leg 2 of your journey to Brighton is delayed"
        );
    }

    #[test]
    fn an_unnamed_journey_with_no_known_end_says_your_journey() {
        let mut context = ctx(2, None);
        context.journey_destination_crs = None;
        context.journey_destination_name = None;
        let payload = build_train_notification_payload(
            TRAIN_PID,
            "en_route",
            Some(5),
            Some(&context),
            None,
            None,
        );
        assert_eq!(payload.title, "Leg 2 of your journey is delayed");
    }

    #[test]
    fn an_unnamed_journey_whose_end_has_no_name_uses_its_code() {
        let mut context = ctx(2, Some("   "));
        context.journey_destination_name = None;
        let payload = build_train_notification_payload(
            TRAIN_PID,
            "cancelled",
            None,
            Some(&context),
            None,
            None,
        );
        assert_eq!(payload.title, "Leg 2 of your journey to BTN was cancelled");
    }

    #[test]
    fn a_leg_route_with_one_unresolved_name_uses_codes_on_both_ends() {
        let mut context = ctx(2, None);
        context.destination_name = None;
        let payload = build_train_notification_payload(
            TRAIN_PID,
            "en_route",
            Some(5),
            Some(&context),
            None,
            None,
        );
        assert_eq!(
            payload.body,
            "WAV to KGX, now running about 5 minutes late."
        );
    }

    #[test]
    fn a_multi_leg_cancellation_names_the_route_when_known() {
        let context = ctx(2, Some("Weekend in Edinburgh"));
        let payload = build_train_notification_payload(
            TRAIN_PID,
            "cancelled",
            None,
            Some(&context),
            None,
            None,
        );
        assert_eq!(
            payload.title,
            "Leg 2 of 'Weekend in Edinburgh' was cancelled"
        );
        assert_eq!(
            payload.body,
            "The Wakefield Westgate to London Kings Cross service was cancelled."
        );
    }

    #[test]
    fn a_multi_leg_journey_with_no_leg_origin_destination_omits_the_route() {
        let mut context = ctx(2, Some("Weekend in Edinburgh"));
        context.origin_crs = None;
        context.destination_crs = None;
        let payload = build_train_notification_payload(
            TRAIN_PID,
            "en_route",
            Some(5),
            Some(&context),
            None,
            None,
        );
        assert_eq!(payload.body, "Now running about 5 minutes late.");
    }

    fn copy(what: cancel_reason::CancelWhat, reason: Option<&str>) -> cancel_reason::CancelCopy {
        cancel_reason::CancelCopy {
            what,
            reason: reason.map(str::to_string),
        }
    }

    #[test]
    fn a_cancellation_push_says_where_the_train_now_runs_and_why() {
        let terminates = copy(
            cancel_reason::CancelWhat::TerminatesAt("York".to_string()),
            Some("Signal failure"),
        );
        let payload = build_train_notification_payload(
            TRAIN_PID,
            "cancelled",
            None,
            None,
            Some(&terminates),
            None,
        );
        assert_eq!(payload.title, "Your train terminates at York");
        assert_eq!(payload.body, "Reason: Signal failure.");
        assert_eq!(payload.tag, "train-t_00000000000000000000000000000007");

        let full = copy(cancel_reason::CancelWhat::Cancelled, Some("Driver"));
        let payload =
            build_train_notification_payload(TRAIN_PID, "cancelled", None, None, Some(&full), None);
        assert_eq!(payload.title, "Your train was cancelled");
        assert_eq!(payload.body, "Reason: Driver.");

        // No reason yet: today's body.
        let starts = copy(
            cancel_reason::CancelWhat::StartsFrom("Leeds".to_string()),
            None,
        );
        let payload = build_train_notification_payload(
            TRAIN_PID,
            "cancelled",
            None,
            None,
            Some(&starts),
            None,
        );
        assert_eq!(payload.title, "Your train now starts from Leeds");
        assert_eq!(payload.body, "Check the latest status.");
    }

    #[test]
    fn a_multi_leg_cancellation_push_names_the_place_and_reason() {
        let context = ctx(2, Some("Weekend in Edinburgh"));
        let terminates = copy(
            cancel_reason::CancelWhat::TerminatesAt("Doncaster".to_string()),
            Some("Signal failure"),
        );
        let payload = build_train_notification_payload(
            TRAIN_PID,
            "cancelled",
            None,
            Some(&context),
            Some(&terminates),
            None,
        );
        assert_eq!(
            payload.title,
            "Leg 2 of 'Weekend in Edinburgh' terminates at Doncaster"
        );
        assert_eq!(
            payload.body,
            "The Wakefield Westgate to London Kings Cross service terminates at Doncaster. \
             Reason: Signal failure."
        );
        let part = copy(cancel_reason::CancelWhat::PartCancelled, None);
        let payload = build_train_notification_payload(
            TRAIN_PID,
            "cancelled",
            None,
            Some(&context),
            Some(&part),
            None,
        );
        assert_eq!(
            payload.body,
            "The Wakefield Westgate to London Kings Cross service is part cancelled."
        );
    }

    #[test]
    fn a_delay_push_ignores_any_cancellation_copy() {
        let full = copy(cancel_reason::CancelWhat::Cancelled, Some("Driver"));
        let payload = build_train_notification_payload(
            TRAIN_PID,
            "en_route",
            Some(18),
            None,
            Some(&full),
            None,
        );
        assert_eq!(payload.title, "Your train is delayed");
        assert_eq!(payload.body, "Now running about 18 minutes late.");
    }
}

#[cfg(test)]
mod db_tests {
    use super::drain_support::*;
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

    /// DB2-27: a candidate whose `train_current_state` row has vanished is
    /// skipped; it used to abort the whole cycle (and its cursor advance)
    /// with `RowNotFound`.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                a_vanished_train_state_skips_the_candidate_instead_of_failing -- --ignored \
                --test-threads=1`"]
    async fn a_vanished_train_state_skips_the_candidate_instead_of_failing() {
        let pool = connect().await;
        let queue = test_queue(&pool);
        let candidates = [queries::TrainCandidate {
            tracked_train_id: -2_700_027,
            tracked_train_public_id: String::new(),
            // No trains row (so no state row) has a negative id.
            trains_id: -2_700_027,
            user_id: "TEST-DB227-USER".to_string(),
            new_rank: 2,
            previous_rank: 0,
            delay_minutes: None,
        }];
        notify_train_candidates(&pool, &queue, &candidates, Utc::now())
            .await
            .expect("a missing state row must not fail the cycle");
        assert_eq!(queue.depth() + queue.in_flight(), 0, "nothing is sent");
        let report = queue.shutdown(Duration::from_secs(5)).await;
        assert!(report.drained);
    }

    /// One push per user per train (mid-journey changes spec §6.3) holds
    /// for DS-127's predicted late start too: an open break with
    /// suggestions on a journey using the train owns its push, so the
    /// predicted-start push stays quiet while break notices are on, and
    /// goes out as before when they are off or the journey is muted.
    /// Fixtures the notifier's role may not write go in through the
    /// migration owner when it is set.
    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "scenario test: the fixtures read top to bottom"
    )]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                a_journey_break_owns_the_predicted_start_push -- --ignored --test-threads=1`"]
    async fn a_journey_break_owns_the_predicted_start_push() {
        let pool = connect().await;
        let fixtures = match std::env::var("MIGRATION_DATABASE_URL") {
            Ok(url) => PgPoolOptions::new()
                .connect(&url)
                .await
                .expect("owner pool"),
            Err(_) => pool.clone(),
        };
        let date = chrono::NaiveDate::from_ymd_opt(2099, 7, 14).expect("date");
        let user = "TEST-PREDICTED-START-BREAK";
        let cleanup = async |fixtures: &PgPool| {
            for sql in [
                "DELETE FROM journeys WHERE user_id = $1",
                "DELETE FROM train_subscriptions WHERE user_id = $1",
                "DELETE FROM users WHERE id = $1",
            ] {
                sqlx::query(sql)
                    .bind(user)
                    .execute(fixtures)
                    .await
                    .expect(sql);
            }
            for sql in [
                "DELETE FROM trains WHERE service_date = $1",
                "DELETE FROM schedule_turnarounds WHERE service_date = $1",
            ] {
                sqlx::query(sql)
                    .bind(date)
                    .execute(fixtures)
                    .await
                    .expect(sql);
            }
        };
        cleanup(&fixtures).await;
        seed_user(&fixtures, user).await;

        let now = Utc::now();
        sqlx::query(
            "INSERT INTO schedule_turnarounds (service_date, uid, prev_service_date, prev_uid, \
             booked_turnaround_minutes, link, origin_tiploc, platform, departs_at) \
             VALUES ($1, 'PSB0001', $1, 'PSB0000', 9, 'inferred', 'YORK', '3', $2)",
        )
        .bind(date)
        .bind(now + chrono::Duration::minutes(30))
        .execute(&fixtures)
        .await
        .expect("turnaround");
        let ours: i64 = sqlx::query_scalar(
            "INSERT INTO trains (train_uid, service_date) VALUES ('PSB0001', $1) RETURNING id",
        )
        .bind(date)
        .fetch_one(&fixtures)
        .await
        .expect("our train");
        let incoming: i64 = sqlx::query_scalar(
            "INSERT INTO trains (train_uid, service_date) VALUES ('PSB0000', $1) RETURNING id",
        )
        .bind(date)
        .fetch_one(&fixtures)
        .await
        .expect("incoming train");
        // 20 late on a 9-minute turnaround: a high-confidence 15 late.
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
        let journey: i64 =
            sqlx::query_scalar("INSERT INTO journeys (user_id) VALUES ($1) RETURNING id")
                .bind(user)
                .fetch_one(&fixtures)
                .await
                .expect("journey");
        let leg: i64 = sqlx::query_scalar(
            "INSERT INTO journey_legs (journey_id, leg_order, origin_crs, destination_crs, \
                 service_date, train_subscription_id, match_mode) \
             VALUES ($1, 1, 'YRK', 'KGX', $2, $3, 'manual') RETURNING id",
        )
        .bind(journey)
        .bind(date)
        .bind(subscription)
        .fetch_one(&fixtures)
        .await
        .expect("leg");
        sqlx::query(
            "INSERT INTO journey_breaks (journey_id, user_id, cause, fault, severity, \
                 trigger_leg_id, break_position, fingerprint, suggestions) \
             VALUES ($1, $2, 'connection_missed', 'operator', 1, $3, 1, 'f', \
                 '{\"suggestions\": []}')",
        )
        .bind(journey)
        .bind(user)
        .bind(leg)
        .execute(&fixtures)
        .await
        .expect("break");

        let ours_pushed = |pushes: &[queries::PredictedStartCandidate]| {
            pushes.iter().any(|c| c.tracked_train_id == subscription)
        };
        // Break notices off: the predicted start pushes as before.
        let pushes = predicted_start_pushes(&pool, 15, now, false)
            .await
            .expect("pushes");
        assert!(ours_pushed(&pushes));
        // On: the open break owns the train's push.
        let pushes = predicted_start_pushes(&pool, 15, now, true)
            .await
            .expect("pushes");
        assert!(!ours_pushed(&pushes));
        // A muted journey's break sends nothing, so the train pushes again.
        sqlx::query("UPDATE journeys SET suggestions_muted = TRUE WHERE id = $1")
            .bind(journey)
            .execute(&fixtures)
            .await
            .expect("mute");
        let pushes = predicted_start_pushes(&pool, 15, now, true)
            .await
            .expect("pushes");
        assert!(ours_pushed(&pushes));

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

    async fn cleanup(pool: &PgPool, user_id: &str, line_id: &str) {
        sqlx::query("DELETE FROM line_notification_state WHERE user_id = $1")
            .bind(user_id)
            .execute(pool)
            .await
            .expect("cleanup state");
        sqlx::query("DELETE FROM push_subscriptions WHERE user_id = $1")
            .bind(user_id)
            .execute(pool)
            .await
            .expect("cleanup subs");
        sqlx::query("DELETE FROM pinned_lines WHERE user_id = $1")
            .bind(user_id)
            .execute(pool)
            .await
            .expect("cleanup pins");
        sqlx::query("DELETE FROM line_status_history WHERE line_id = $1")
            .bind(line_id)
            .execute(pool)
            .await
            .expect("cleanup history");
        sqlx::query("DELETE FROM notifier_cursor WHERE name = 'line_status_history'")
            .execute(pool)
            .await
            .expect("cleanup cursor");
        sqlx::query("DELETE FROM users WHERE id = $1")
            .bind(user_id)
            .execute(pool)
            .await
            .expect("cleanup user");
    }

    fn status_json(severity: common::Severity) -> serde_json::Value {
        let status = common::LineStatus {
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

    /// End-to-end: seeds a `pinned_lines` row + two `line_status_history`
    /// rows for the same `line_id` at different ranks, runs `run_cycle`
    /// once, and asserts the DB side effect (`line_notification_state`) --
    /// NOT send success, which isn't meaningfully testable without a real
    /// push endpoint (see this plan's Task 6, Step 4 and the spec's own
    /// Testing section). A second `run_cycle` with no new data must not
    /// panic and must leave the state unchanged (idempotent).
    ///
    /// Deliberately seeds NO `push_subscriptions` row: the push queue's
    /// worker only advances `line_notification_state` when a send actually
    /// succeeds OR the user has zero subscriptions ("still counts as
    /// handled" -- see `push_queue`'s module doc) -- a subscription
    /// pointed at an invalid endpoint would genuinely fail the send and
    /// (correctly) leave the state untouched, which would make this test
    /// non-deterministic about what it's actually checking. The
    /// subscription row's own lifecycle (round-trip, delete-on-expiry) is
    /// already covered in isolation by `queries::tests::push_subscriptions_round_trip_and_self_cleanup_on_delete`.
    #[tokio::test]
    #[ignore = "requires a live database; see the plan's Global Constraints for the \
                DATABASE_URL incantation, then run with `cargo test -p notifier \
                run_cycle -- --ignored --test-threads=1`"]
    async fn run_cycle_notifies_a_real_transition_and_is_idempotent_on_replay() {
        let pool = connect().await;
        let user_id = "TEST-NOTIFIER-CYCLE-USER";
        let line_id = "TEST-NOTIFIER-CYCLE-LINE";
        cleanup(&pool, user_id, line_id).await;
        seed_user(&pool, user_id).await;

        sqlx::query(
            "INSERT INTO pinned_lines (user_id, line_id, pinned_at) VALUES ($1, $2, NOW())",
        )
        .bind(user_id)
        .bind(line_id)
        .execute(&pool)
        .await
        .expect("seed pin");

        sqlx::query("INSERT INTO line_status_history (line_id, statuses, computed_at) VALUES ($1, $2, NOW())")
            .bind(line_id)
            .bind(status_json(common::Severity::GoodService))
            .execute(&pool)
            .await
            .expect("seed first history row");
        sqlx::query("INSERT INTO line_status_history (line_id, statuses, computed_at) VALUES ($1, $2, NOW())")
            .bind(line_id)
            .bind(status_json(common::Severity::SevereDelays))
            .execute(&pool)
            .await
            .expect("seed second (transitioned) history row");

        let cooldown = chrono::Duration::minutes(20);
        // `Duration::zero()` grace: this test asserts the line-notification
        // side effect of a single cycle, and a real grace window would hold
        // the watermark back for the whole of it -- the grace window's own
        // behavior is asserted directly by
        // `queries::tests::advance_cursor_with_grace_*` instead.
        let grace = chrono::Duration::zero();
        cycle_and_drain(&pool, Utc::now(), cooldown, 15, grace)
            .await
            .expect("run_cycle must return Ok even though the send itself fails against an invalid endpoint");

        let (rank, _at) = queries::line_notification_state(&pool, user_id, line_id)
            .await
            .expect("read state")
            .expect("a notification_state row must exist after a real transition, even if the actual push send failed");
        assert!(rank > 0, "state should reflect the escalated rank");

        // Idempotent replay: no new history, must not panic and must
        // leave the state unchanged.
        cycle_and_drain(&pool, Utc::now(), cooldown, 15, grace)
            .await
            .expect("second run_cycle must also return Ok");
        let (rank_after_replay, _) = queries::line_notification_state(&pool, user_id, line_id)
            .await
            .expect("read state again")
            .expect("state must still exist");
        assert_eq!(
            rank_after_replay, rank,
            "a replay with no new data must not change the stored state"
        );

        cleanup(&pool, user_id, line_id).await;
    }

    async fn seed_line_transition(pool: &PgPool, line_id: &str, user_ids: &[&str]) -> i64 {
        for user_id in user_ids {
            seed_user(pool, user_id).await;
            sqlx::query(
                "INSERT INTO pinned_lines (user_id, line_id, pinned_at) VALUES ($1, $2, NOW())",
            )
            .bind(user_id)
            .bind(line_id)
            .execute(pool)
            .await
            .expect("seed pin");
        }
        let mut last_id = 0;
        for severity in [
            common::Severity::GoodService,
            common::Severity::SevereDelays,
        ] {
            last_id = sqlx::query_scalar::<_, i64>(
                "INSERT INTO line_status_history (line_id, statuses, computed_at) \
                 VALUES ($1, $2, NOW()) RETURNING id",
            )
            .bind(line_id)
            .bind(status_json(severity))
            .fetch_one(pool)
            .await
            .expect("seed history row");
        }
        last_id
    }

    async fn seed_subscription(pool: &PgPool, user_id: &str, endpoint: &str) {
        sqlx::query(
            "INSERT INTO push_subscriptions (user_id, endpoint, p256dh, auth) VALUES ($1, $2, $3, $4)",
        )
        .bind(user_id)
        .bind(endpoint)
        .bind(send::tests::TEST_P256DH)
        .bind(send::tests::TEST_AUTH)
        .execute(pool)
        .await
        .expect("seed push subscription");
    }

    /// SVC-02 end to end: a user whose 20 subscriptions all point at a
    /// tarpit is notified in the same cycle as a user with a healthy
    /// endpoint. The cycle itself returns without waiting on either send,
    /// and the healthy user's push is delivered and recorded while the
    /// tarpit user's is still hanging.
    ///
    /// The bounds are causal, not performance ones: the tarpit never
    /// answers and the per-attempt timeout is a minute, so a cycle that
    /// waited on it, or a healthy push queued behind it, would take at
    /// least that long, and "still hanging" is checked directly (the
    /// tarpit job is still in flight). Tight wall-clock bounds here could
    /// fail on a loaded CI runner.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                a_tarpit_user -- --ignored --test-threads=1`"]
    async fn a_tarpit_user_delays_neither_the_cycle_nor_another_users_push() {
        const PER_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(60);
        let pool = connect().await;
        let (tarpit_user, fine_user) = ("TEST-NOTIFIER-TARPIT-USER", "TEST-NOTIFIER-FINE-USER");
        let line_id = "TEST-NOTIFIER-TARPIT-LINE";
        cleanup(&pool, tarpit_user, line_id).await;
        cleanup(&pool, fine_user, line_id).await;
        seed_line_transition(&pool, line_id, &[tarpit_user, fine_user]).await;

        let tarpit = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(201).set_delay(10 * PER_ATTEMPT_TIMEOUT))
            .mount(&tarpit)
            .await;
        let fine = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(201))
            .expect(1)
            .mount(&fine)
            .await;
        for i in 0..20 {
            seed_subscription(&pool, tarpit_user, &format!("{}/tarpit-{i}", tarpit.uri())).await;
        }
        seed_subscription(&pool, fine_user, &format!("{}/fine", fine.uri())).await;

        let queue = PushQueue::start(
            PgBackend::new(pool.clone(), Pusher::for_local_tests(PER_ATTEMPT_TIMEOUT)),
            push_queue::PushQueueConfig {
                workers: 8,
                capacity: 64,
                per_user_in_flight: 2,
                per_user_queued: 16,
                prune_after_timeouts: 3,
            },
        );
        let started = std::time::Instant::now();
        run_cycle(
            &pool,
            &queue,
            Utc::now(),
            chrono::Duration::minutes(20),
            15,
            chrono::Duration::zero(),
            None,
        )
        .await
        .expect("run_cycle");
        let cycle_took = started.elapsed();
        assert!(
            cycle_took < PER_ATTEMPT_TIMEOUT,
            "the cycle must not wait on any push send (took {cycle_took:?})"
        );

        // Well inside the tarpit's timeout, however slow the runner.
        let deadline = started + PER_ATTEMPT_TIMEOUT / 2;
        loop {
            if queries::line_notification_state(&pool, fine_user, line_id)
                .await
                .expect("read state")
                .is_some()
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the healthy user's push must land well inside the tarpit's timeout"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        // Causality, not timing: the healthy push was recorded while the
        // tarpit user's job is still in flight (its sends still hanging).
        // The healthy job may still be finishing its bookkeeping, so wait
        // for it to leave; the tarpit job can't, for a minute.
        while queue.in_flight() > 1 {
            assert!(
                std::time::Instant::now() < deadline,
                "the healthy user's job must finish"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            queue.in_flight(),
            1,
            "the tarpit user's job is still hanging after the healthy push landed"
        );
        assert!(
            queries::line_notification_state(&pool, tarpit_user, line_id)
                .await
                .expect("read state")
                .is_none(),
            "nothing is recorded for the tarpit user while its sends hang"
        );

        queue.shutdown(Duration::from_millis(10)).await;
        cleanup(&pool, tarpit_user, line_id).await;
        cleanup(&pool, fine_user, line_id).await;
    }

    /// DB2-25, made explicit: when every send for a notification fails, no
    /// state row is written, the cursor still advances, and the row is
    /// retried only while the cursor's grace window keeps re-reading it --
    /// here, with a zero grace window, exactly one more cycle. After that
    /// the transition is not re-sent (no re-sending forever).
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                a_failed_line_push -- --ignored --test-threads=1`"]
    async fn a_failed_line_push_is_retried_within_the_grace_window_then_dropped() {
        let pool = connect().await;
        let user_id = "TEST-NOTIFIER-FAILING-USER";
        let line_id = "TEST-NOTIFIER-FAILING-LINE";
        cleanup(&pool, user_id, line_id).await;
        let last_history_id = seed_line_transition(&pool, line_id, &[user_id]).await;

        let failing = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::method("POST"))
            .respond_with(wiremock::ResponseTemplate::new(500))
            // Two cycles see the row, each makes 3 fast attempts at a 5xx.
            .expect(6)
            .mount(&failing)
            .await;
        seed_subscription(&pool, user_id, &format!("{}/p", failing.uri())).await;

        for _ in 0..3 {
            cycle_and_drain(
                &pool,
                Utc::now(),
                chrono::Duration::minutes(20),
                15,
                chrono::Duration::zero(),
            )
            .await
            .expect("run_cycle");
        }

        assert!(
            queries::line_notification_state(&pool, user_id, line_id)
                .await
                .expect("read state")
                .is_none(),
            "an undelivered notification is never recorded as sent"
        );
        let cursor = queries::read_cursor(&pool, "line_status_history")
            .await
            .expect("read cursor");
        assert!(
            cursor.last_processed_id >= last_history_id,
            "the cursor advances past the rows even though the push failed"
        );
        failing.verify().await;
        cleanup(&pool, user_id, line_id).await;
    }
}

#[cfg(test)]
#[expect(
    clippy::too_many_lines,
    reason = "test code: scenario tests read top to bottom"
)]
mod sweep_cycle_tests {
    use super::drain_support::*;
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
        sqlx::query("DELETE FROM users WHERE id = $1")
            .bind(user_id)
            .execute(pool)
            .await
            .ok();
    }

    /// A fixed Europe/London wall-clock instant on `date`, as the UTC
    /// `now` `run_template_sweep_cycle` takes. The whole point of injecting
    /// `now` is that WHICH candidate an open-window leg commits to is a
    /// function of the time of day the sweep runs at, so these tests pin
    /// that time instead of inheriting whatever the clock reads.
    fn london_now(date: chrono::NaiveDate, hour: u32, minute: u32) -> DateTime<Utc> {
        london_to_utc(
            date.and_hms_opt(hour, minute, 0)
                .expect("valid wall-clock time"),
        )
        .expect("a real (non-spring-forward-gap) London local time")
    }

    /// Seeds one `'auto'`-mode, active, due-today template with ONE leg
    /// carrying exactly the four window bounds given (all `None` = the
    /// fully-open leg today's time-flexible-templates feature added support
    /// for). Returns the template id.
    async fn seed_auto_template(
        pool: &PgPool,
        user_id: &str,
        name: &str,
        today: chrono::NaiveDate,
        depart_after: Option<chrono::NaiveTime>,
        depart_before: Option<chrono::NaiveTime>,
    ) -> i64 {
        let template_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates \
                (user_id, custom_name, default_match_mode, days_of_week, active) \
             VALUES ($1, $2, 'auto', $3, TRUE) RETURNING id",
        )
        .bind(user_id)
        .bind(name)
        .bind(decision::weekday_bit(today))
        .fetch_one(pool)
        .await
        .expect("seed template");

        sqlx::query(
            "INSERT INTO journey_template_legs \
                (template_id, leg_order, origin_crs, destination_crs, depart_after, depart_before) \
             VALUES ($1, 1, 'RDG', 'WOK', $2, $3)",
        )
        .bind(template_id)
        .bind(depart_after)
        .bind(depart_before)
        .execute(pool)
        .await
        .expect("seed template leg");

        template_id
    }

    /// One published RDG -> WOK departure for `today` at `(hour, minute)`,
    /// `day_offset` 0 -- the shape `queries::schedule_candidates_for_leg`
    /// matches (`main.destination_crs = 'WOK'` satisfies its reachability
    /// arm directly).
    async fn seed_departure(
        pool: &PgPool,
        today: chrono::NaiveDate,
        train_uid: &str,
        hour: u32,
        minute: u32,
    ) {
        sqlx::query(
            "INSERT INTO schedule_destination_departures \
                (service_date, destination_crs, scheduled, day_offset, train_uid, origin_crs, \
                 true_origin_crs, destination_arrival, destination_arrival_day_offset) \
             VALUES ($1, 'WOK', $2, 0, $3, 'RDG', 'RDG', $2, 0)",
        )
        .bind(today)
        .bind(chrono::NaiveTime::from_hms_opt(hour, minute, 0).expect("valid scheduled departure"))
        .bind(train_uid)
        .execute(pool)
        .await
        .expect("seed published schedule row");
    }

    /// Reads back the `train_uid` an auto-committed leg actually ended up
    /// bound to, following `journey_legs -> train_subscriptions -> trains`.
    async fn committed_train_uid(pool: &PgPool, template_id: i64) -> Option<String> {
        sqlx::query_scalar(
            "SELECT t.train_uid FROM journeys j \
             JOIN journey_legs jl ON jl.journey_id = j.id \
             JOIN train_subscriptions ts ON ts.id = jl.train_subscription_id \
             JOIN trains t ON t.id = ts.trains_id \
             WHERE j.source_template_id = $1",
        )
        .bind(template_id)
        .fetch_optional(pool)
        .await
        .expect("read the committed train's own uid")
    }

    /// Full teardown for one template-driven fixture: the minted journey (and
    /// its legs/notification-state, by cascade), the subscription and
    /// `trains` rows the auto-commit created, every seeded schedule row, the
    /// template, its tombstones, and the user.
    async fn cleanup_template_fixture(pool: &PgPool, user_id: &str, template_id: i64) {
        sqlx::query(
            "DELETE FROM train_subscriptions WHERE user_id = $1 AND trains_id IN ( \
                 SELECT id FROM trains WHERE train_uid LIKE 'TEST-SWEEP-%' \
             )",
        )
        .bind(user_id)
        .execute(pool)
        .await
        .ok();
        sqlx::query("DELETE FROM journeys WHERE source_template_id = $1")
            .bind(template_id)
            .execute(pool)
            .await
            .ok();
        sqlx::query("DELETE FROM train_subscriptions WHERE user_id = $1")
            .bind(user_id)
            .execute(pool)
            .await
            .ok();
        sqlx::query("DELETE FROM trains WHERE train_uid LIKE 'TEST-SWEEP-%'")
            .execute(pool)
            .await
            .ok();
        sqlx::query(
            "DELETE FROM schedule_destination_departures WHERE train_uid LIKE 'TEST-SWEEP-%'",
        )
        .execute(pool)
        .await
        .ok();
        sqlx::query("DELETE FROM journey_template_skipped_dates WHERE template_id = $1")
            .bind(template_id)
            .execute(pool)
            .await
            .ok();
        sqlx::query("DELETE FROM journey_templates WHERE id = $1")
            .bind(template_id)
            .execute(pool)
            .await
            .ok();
        cleanup_user(pool, user_id).await;
    }

    /// Today's own Europe/London calendar date -- must match exactly what
    /// `run_template_sweep_cycle` itself computes (see that function's own
    /// doc comment), so a seeded template's `days_of_week` bit and a seeded
    /// leg's/schedule row's `service_date` actually line up with what the
    /// cycle looks for as "today" when these tests run for real.
    fn today_london() -> chrono::NaiveDate {
        common::zone::london_date(Utc::now())
    }

    /// End-to-end: seeds one `'auto'`-mode template + one template leg + a
    /// published `schedule_destination_departures` row inside the (very
    /// generous, so this test is not time-of-day-dependent) lead window,
    /// runs `run_template_sweep_cycle` once, and asserts BOTH stages fired
    /// in that same tick -- a `journeys` row was minted (stage 1) AND its
    /// leg was auto-committed to the seeded train (stage 2). A second run
    /// must mint no second journey and must not re-commit the leg to a
    /// different `train_subscription_id`.
    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                run_template_sweep_cycle_mints_and_auto_commits_then_is_idempotent \
                -- --ignored --test-threads=1`"]
    async fn run_template_sweep_cycle_mints_and_auto_commits_then_is_idempotent() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-CYCLE-COMMIT-USER";
        let train_uid = "TEST-SWEEP-CYCLE-COMMIT-UID";
        seed_user(&pool, user_id).await;
        let today = today_london();

        let template_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates (user_id, custom_name, default_match_mode, days_of_week, active) \
             VALUES ($1, 'E2E Auto Template', 'auto', $2, TRUE) RETURNING id",
        )
        .bind(user_id)
        .bind(decision::weekday_bit(today))
        .fetch_one(&pool)
        .await
        .expect("seed template");

        sqlx::query(
            "INSERT INTO journey_template_legs \
                (template_id, leg_order, origin_crs, destination_crs, depart_after) \
             VALUES ($1, 1, 'RDG', 'WOK', '00:00:00')",
        )
        .bind(template_id)
        .execute(&pool)
        .await
        .expect("seed template leg");

        sqlx::query(
            "INSERT INTO schedule_destination_departures \
                (service_date, destination_crs, scheduled, train_uid, origin_crs) \
             VALUES ($1, 'WOK', '09:05:00', $2, 'RDG')",
        )
        .bind(today)
        .bind(train_uid)
        .execute(&pool)
        .await
        .expect("seed published schedule row");

        let (log, guard) = test_log::Log::capture();
        sweep_and_drain(
            &pool,
            Utc::now(),
            1440, // generous lead window -- a seeded 00:00:00 depart_after is always "due" by the time this test runs
        )
        .await
        .expect("first run_template_sweep_cycle must succeed");
        drop(guard);
        let log = log.text();
        assert!(log.contains("auto-committed leg"), "{log}");
        // With `=`: the captured SQL names these columns too.
        for field in ["tracking_id=", "subscription_id=", "tracked_train_id="] {
            assert!(!log.contains(field), "{field}: {log}");
        }

        let journey_id: i64 =
            sqlx::query_scalar("SELECT id FROM journeys WHERE source_template_id = $1")
                .bind(template_id)
                .fetch_one(&pool)
                .await
                .expect("a journey must have been minted for this template in the first run");

        let (match_mode, train_subscription_id): (String, Option<i64>) = sqlx::query_as(
            "SELECT match_mode, train_subscription_id FROM journey_legs WHERE journey_id = $1",
        )
        .bind(journey_id)
        .fetch_one(&pool)
        .await
        .expect("the minted leg must exist");
        assert_eq!(
            match_mode, "auto",
            "the leg must have been auto-committed in the SAME tick as its own minting"
        );
        let train_subscription_id =
            train_subscription_id.expect("a train_subscription_id must be set on auto-commit");

        sweep_and_drain(&pool, Utc::now(), 1440)
            .await
            .expect("second run_template_sweep_cycle must also succeed");

        let journeys_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM journeys WHERE source_template_id = $1")
                .bind(template_id)
                .fetch_one(&pool)
                .await
                .expect("count journeys after replay");
        assert_eq!(
            journeys_count, 1,
            "a replay with the occurrence already materialized must not mint a second journey"
        );

        let (match_mode_after, train_subscription_id_after): (String, Option<i64>) =
            sqlx::query_as(
                "SELECT match_mode, train_subscription_id FROM journey_legs WHERE journey_id = $1",
            )
            .bind(journey_id)
            .fetch_one(&pool)
            .await
            .expect("the leg must still exist after replay");
        assert_eq!(match_mode_after, "auto");
        assert_eq!(
            train_subscription_id_after,
            Some(train_subscription_id),
            "a replay of an already-committed leg must not re-commit it to a different train_subscription_id"
        );

        sqlx::query("DELETE FROM journeys WHERE id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .ok(); // cascades journey_legs + journey_leg_notification_state
        sqlx::query("DELETE FROM train_subscriptions WHERE id = $1")
            .bind(train_subscription_id)
            .execute(&pool)
            .await
            .ok();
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
        sqlx::query("DELETE FROM journey_templates WHERE id = $1")
            .bind(template_id)
            .execute(&pool)
            .await
            .ok(); // cascades journey_template_legs
        cleanup_user(&pool, user_id).await;
    }

    /// End-to-end: an `'auto'` template leg with NO time window at all is
    /// minted but never auto-committed (DS-375), even with candidates
    /// published for the day and at any hour. It used to be committed to
    /// the next train at whichever tick saw it first, which at the first
    /// hourly tick of the day is the first train of the day. Nor is it
    /// pushed about: no "needs attention" (it has candidates) and no
    /// reminder (no window to remind ahead of).
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                run_template_sweep_cycle_never_auto_commits_a_leg_with_no_time_window \
                -- --ignored --test-threads=1`"]
    async fn run_template_sweep_cycle_never_auto_commits_a_leg_with_no_time_window() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-CYCLE-OPEN-WINDOW-USER";
        let today = today_london();
        seed_user(&pool, user_id).await;
        let template_id = seed_auto_template(
            &pool,
            user_id,
            "E2E Open Window Auto Template",
            today,
            None,
            None,
        )
        .await;
        seed_departure(&pool, today, "TEST-SWEEP-OPEN-FIRST", 5, 30).await;
        seed_departure(&pool, today, "TEST-SWEEP-OPEN-COMMUTER", 8, 15).await;

        for (hour, minute) in [(0, 37), (7, 30), (12, 0)] {
            sweep_and_drain(&pool, london_now(today, hour, minute), 120)
                .await
                .expect("run_template_sweep_cycle must succeed");
        }

        let (leg_id, match_mode, train_subscription_id) =
            template_leg_state(&pool, template_id).await;
        assert_eq!(match_mode, "unmatched");
        assert_eq!(train_subscription_id, None);
        assert_eq!(
            queries::unmatched_notification_state(&pool, user_id, leg_id)
                .await
                .expect("read unmatched state"),
            None,
            "a leg with no time is not pushed about"
        );

        cleanup_template_fixture(&pool, user_id, template_id).await;
    }

    /// Today's minted leg of a one-leg template: `(id, match_mode,
    /// train_subscription_id)`.
    async fn template_leg_state(pool: &PgPool, template_id: i64) -> (i64, String, Option<i64>) {
        sqlx::query_as(
            "SELECT jl.id, jl.match_mode, jl.train_subscription_id FROM journey_legs jl \
             JOIN journeys j ON j.id = jl.journey_id WHERE j.source_template_id = $1",
        )
        .bind(template_id)
        .fetch_one(pool)
        .await
        .expect("today's journey must have been minted")
    }

    /// Seeds one `'manual'` ("remind me, don't guess") template, due today,
    /// with one RDG to WOK leg leaving between `depart_after` and
    /// `depart_before`. Returns the template id.
    async fn seed_manual_template(
        pool: &PgPool,
        user_id: &str,
        today: chrono::NaiveDate,
        depart_after: Option<chrono::NaiveTime>,
        depart_before: Option<chrono::NaiveTime>,
    ) -> i64 {
        let template_id = seed_auto_template(
            pool,
            user_id,
            "E2E Manual Reminder",
            today,
            depart_after,
            depart_before,
        )
        .await;
        sqlx::query(
            "UPDATE journey_templates SET default_match_mode = 'manual', auto_commit_rule = NULL \
             WHERE id = $1",
        )
        .bind(template_id)
        .execute(pool)
        .await
        .expect("make the template manual");
        template_id
    }

    /// When the leg's reminder was recorded as sent, if it was.
    async fn reminded_at(pool: &PgPool, user_id: &str, leg_id: i64) -> Option<DateTime<Utc>> {
        sqlx::query_scalar(
            "SELECT last_notified_unmatched_at FROM journey_leg_notification_state \
             WHERE user_id = $1 AND journey_leg_id = $2 AND last_notified_unmatched",
        )
        .bind(user_id)
        .bind(leg_id)
        .fetch_optional(pool)
        .await
        .expect("read reminder state")
        .flatten()
    }

    /// DS-1213: an account deleted while the sweep runs costs nobody else
    /// their train or their reminder, and one that only holds its row is
    /// tried again next time.
    #[tokio::test]
    #[ignore = "requires a live database: DATABASE_URL"]
    async fn an_account_deleted_mid_sweep_stops_nobody_elses_legs() {
        const GONE: &str = "TEST-SWEEP-GONE-USER";
        const COMMITS: &str = "TEST-SWEEP-GONE-COMMITS-USER";
        const REMINDED: &str = "TEST-SWEEP-GONE-REMINDED-USER";
        let pool = connect().await;
        let today = today_london();
        let after = chrono::NaiveTime::from_hms_opt(8, 0, 0);
        let before = chrono::NaiveTime::from_hms_opt(8, 10, 0);
        for user_id in [GONE, COMMITS, REMINDED] {
            cleanup_user(&pool, user_id).await;
            seed_user(&pool, user_id).await;
        }
        let gone = seed_auto_template(&pool, GONE, "Gone", today, after, before).await;
        let lock_account = async || {
            let mut tx = pool.begin().await.expect("begin");
            sqlx::query("SELECT id FROM users WHERE id = $1 FOR UPDATE")
                .bind(GONE)
                .execute(&mut *tx)
                .await
                .expect("hold the user");
            tx
        };

        // 05:00: the mint runs out of attempts, which is only a warning.
        let held = lock_account().await;
        let (log, guard) = test_log::Log::capture();
        sweep_and_drain(&pool, london_now(today, 5, 0), 120)
            .await
            .expect("sweep with the user held");
        drop(guard);
        let log = log.text();
        assert!(
            log.contains("will retry the occurrence next cycle"),
            "{log}"
        );
        assert!(!log.contains("failed to materialize"), "{log}");
        held.rollback().await.expect("let the user go");

        // Minted one at a time, so the leg to fail is listed first.
        sweep_and_drain(&pool, london_now(today, 5, 0), 120)
            .await
            .expect("mint at 05:00");
        let commits = seed_auto_template(&pool, COMMITS, "Commits", today, after, before).await;
        let reminded = seed_manual_template(&pool, REMINDED, today, after, before).await;
        sweep_and_drain(&pool, london_now(today, 5, 0), 120)
            .await
            .expect("mint at 05:00");
        seed_departure(&pool, today, "TEST-SWEEP-GONE-0805", 8, 5).await;

        // 07:00: the account goes while its leg's train is being saved.
        let mut deletion = lock_account().await;
        let (log, guard) = test_log::Log::capture();
        let (swept, ()) = tokio::join!(
            sweep_and_drain(&pool, london_now(today, 7, 0), 120),
            async {
                wait_for_lock_waiters(&pool, 1).await;
                sqlx::query("DELETE FROM users WHERE id = $1")
                    .bind(GONE)
                    .execute(&mut *deletion)
                    .await
                    .expect("delete the account");
                deletion.commit().await.expect("commit the deletion");
            }
        );
        drop(guard);
        swept.expect("one gone account is not a failed cycle");
        assert!(log.text().contains("skipping it"), "{}", log.text());
        let (_, match_mode, _) = template_leg_state(&pool, commits).await;
        assert_eq!(match_mode, "auto");
        let (leg_id, _, _) = template_leg_state(&pool, reminded).await;
        assert!(reminded_at(&pool, REMINDED, leg_id).await.is_some());

        for (user_id, template_id) in [(GONE, gone), (COMMITS, commits), (REMINDED, reminded)] {
            cleanup_template_fixture(&pool, user_id, template_id).await;
        }
    }

    fn reminder_leg(
        status: Option<&str>,
        reason: Option<&str>,
        departure: Option<&str>,
    ) -> queries::CommitCheckLeg {
        queries::CommitCheckLeg {
            journey_leg_id: 1,
            journey_leg_public_id: "l_00000000000000000000000000000001".to_string(),
            journey_public_id: "j_00000000000000000000000000000002".to_string(),
            user_id: "u".to_string(),
            origin_crs: "WOK".to_string(),
            destination_crs: "WAT".to_string(),
            origin_name: None,
            destination_name: None,
            service_date: chrono::NaiveDate::from_ymd_opt(2026, 11, 10).unwrap(),
            depart_after: None,
            depart_before: None,
            arrive_after: None,
            arrive_before: None,
            notify_attention: true,
            has_usual_itinerary: true,
            regular_plan_status: status.map(str::to_string),
            plan_no_trains: None,
            template_origin_crs: Some("WOK".to_string()),
            template_destination_crs: Some("WAT".to_string()),
            template_origin_name: Some("Woking".to_string()),
            template_destination_name: Some("London Waterloo".to_string()),
            other_train_picked: false,
            plan_reason: reason.map(str::to_string),
            plan_departure: departure.map(|d| d.parse().unwrap()),
            plan_leave_by: None,
            plan_leave_by_departure: None,
        }
    }

    /// `leg` with the leave-by the shared SQL gave it, timed from `from`.
    fn with_leave_by(
        leg: queries::CommitCheckLeg,
        leave_by: &str,
        from: &str,
    ) -> queries::CommitCheckLeg {
        queries::CommitCheckLeg {
            plan_leave_by: Some(leave_by.parse().unwrap()),
            plan_leave_by_departure: Some(from.parse().unwrap()),
            ..leg
        }
    }

    /// The pick reminder names the plan sweep's suggestion (§6.5), in
    /// London time (GMT in November), and keeps its old text without one.
    #[test]
    fn the_pick_reminder_names_the_suggested_train() {
        let route = "Woking to London Waterloo";
        let usual = reminder_leg(
            Some("suggested"),
            Some("usual"),
            Some("2026-11-10T08:12:00Z"),
        );
        assert_eq!(
            pick_reminder_body(route, &usual),
            "Pick your train for Woking to London Waterloo. Your usual 08:12 is on today's timetable."
        );
        let renamed = reminder_leg(
            Some("suggested"),
            Some("same_operator"),
            Some("2026-11-10T08:14:00Z"),
        );
        assert_eq!(
            pick_reminder_body(route, &renamed),
            "Pick your train for Woking to London Waterloo. The 08:14 is by your usual \
             train company, within 5 minutes of your usual."
        );
        let closest = reminder_leg(
            Some("suggested"),
            Some("best"),
            Some("2026-11-10T08:40:00Z"),
        );
        assert_eq!(
            pick_reminder_body(route, &closest),
            "Pick your train for Woking to London Waterloo. We couldn't find your usual train \
             today, so the 08:40 looks the best fit."
        );
        for leg in [
            reminder_leg(None, None, None),
            reminder_leg(Some("pending"), None, None),
            reminder_leg(
                Some("committed"),
                Some("usual"),
                Some("2026-11-10T08:12:00Z"),
            ),
        ] {
            assert_eq!(
                pick_reminder_body(route, &leg),
                "Your Woking to London Waterloo journey is coming up. Tap to pick your train."
            );
        }
        for leg in [usual, renamed, closest] {
            let body = pick_reminder_body(route, &leg);
            assert!(
                !body.contains(['\u{2014}', '\u{2013}', '\u{2026}', '\u{2192}']),
                "{body}"
            );
        }
    }

    /// Only the notifier's own search knows that there is no train: the plan
    /// sweep's `no_service` can mean that the others have left.
    #[test]
    fn needs_attention_only_says_there_is_no_train_after_the_notifiers_search() {
        let route = "Woking to London Waterloo";
        let mut leg = reminder_leg(None, None, None);
        assert_eq!(
            needs_attention_body(route, &leg),
            "No Woking to London Waterloo service was found for today within your usual window."
        );
        leg.regular_plan_status = Some("no_service".to_string());
        assert_eq!(
            needs_attention_body(route, &leg),
            "We couldn't plan your journey today. Tap to pick a train for Woking to London \
             Waterloo."
        );
        leg.other_train_picked = true;
        assert_eq!(
            needs_attention_body(route, &leg),
            "We couldn't plan the rest of your journey today. Tap to pick a train for Woking to \
             London Waterloo."
        );
    }

    /// With the sweep's word for it, the push says that there are no trains, and
    /// what was looked for; an unknown or missing reason leaves the text as it is.
    #[test]
    fn needs_attention_says_there_is_no_train_when_the_sweep_does() {
        let body = |reason: serde_json::Value, other_train_picked: bool| {
            let leg = queries::CommitCheckLeg {
                plan_no_trains: Some(sqlx::types::Json(reason)),
                other_train_picked,
                ..reminder_leg(Some("no_service"), None, None)
            };
            needs_attention_body("Woking to Clapham Junction", &leg)
        };
        let reason = |kind: &str, limited: bool| {
            serde_json::json!({"originCrs": "WOK", "destinationCrs": "WAT", "targetKind": kind,
                               "targetTime": "09:00:00", "limited": limited})
        };
        let mut elsewhere = reason("arrive_by", false);
        elsewhere["destinationCrs"] = "VIC".into();
        assert_eq!(
            body(reason("arrive_by", false), false),
            "We found no trains from Woking to London Waterloo today that arrive by 09:00. Tap to \
             see your journey."
        );
        assert_eq!(
            body(reason("depart_after", true), false),
            "We found no trains from Woking to London Waterloo today that leave after 09:00. \
             We kept to your limits on route, operators and changes. Tap to see your journey."
        );
        let neutral = "We couldn't plan your journey today. Tap to pick a train for Woking to \
                       Clapham Junction.";
        for unknown in [
            serde_json::Value::Null,
            serde_json::json!({}),
            serde_json::json!("later"),
            reason("pass_at", false),
            elsewhere,
        ] {
            assert_eq!(body(unknown.clone(), false), neutral, "{unknown}");
        }
        assert_eq!(
            body(reason("arrive_by", false), true),
            "We couldn't plan the rest of your journey today. Tap to pick a train for Woking to \
             Clapham Junction."
        );
    }

    /// The leave-by joins the pick reminder when the shared SQL computed
    /// one, from the timetable's departure (a retime the plan hasn't caught
    /// up with is in it), and never for the day's best or a missing buffer.
    #[test]
    fn the_pick_reminder_names_the_leave_by_when_there_is_one() {
        let route = "Woking to London Waterloo";
        let usual = with_leave_by(
            reminder_leg(
                Some("suggested"),
                Some("usual"),
                Some("2026-11-10T07:50:00Z"),
            ),
            "2026-11-10T07:35:00Z",
            "2026-11-10T07:50:00Z",
        );
        assert_eq!(
            pick_reminder_body(route, &usual),
            "Pick your train for Woking to London Waterloo. Your usual 07:50 is on today's timetable. \
             Leave by 07:35 for it."
        );
        // Retimed to 07:53 since the plan was made: the time and the
        // leave-by are the timetable's.
        let retimed = with_leave_by(
            reminder_leg(
                Some("suggested"),
                Some("usual"),
                Some("2026-11-10T07:50:00Z"),
            ),
            "2026-11-10T07:38:00Z",
            "2026-11-10T07:53:00Z",
        );
        assert_eq!(
            pick_reminder_body(route, &retimed),
            "Pick your train for Woking to London Waterloo. Your usual 07:53 is on today's timetable. \
             Leave by 07:38 for it."
        );
        let closest = with_leave_by(
            reminder_leg(
                Some("suggested"),
                Some("same_operator"),
                Some("2026-11-10T07:54:00Z"),
            ),
            "2026-11-10T07:39:00Z",
            "2026-11-10T07:54:00Z",
        );
        assert_eq!(
            pick_reminder_body(route, &closest),
            "Pick your train for Woking to London Waterloo. The 07:54 is by your usual \
             train company, within 5 minutes of your usual. Leave by 07:39 for it."
        );
        // The day's best has no leave-by (the SQL gives none); no buffer
        // gives none either: the text stays as it was.
        let best = reminder_leg(
            Some("suggested"),
            Some("best"),
            Some("2026-11-10T08:40:00Z"),
        );
        assert!(!pick_reminder_body(route, &best).contains("Leave by"));
        let unbuffered = reminder_leg(
            Some("suggested"),
            Some("usual"),
            Some("2026-11-10T07:50:00Z"),
        );
        assert_eq!(
            pick_reminder_body(route, &unbuffered),
            "Pick your train for Woking to London Waterloo. Your usual 07:50 is on today's timetable."
        );
        for leg in [usual, retimed, closest] {
            let body = pick_reminder_body(route, &leg);
            assert!(
                !body.contains(['\u{2014}', '\u{2013}', '\u{2026}', '\u{2192}']),
                "{body}"
            );
        }
    }

    #[test]
    fn the_pick_reminder_links_to_the_usual_train_when_there_is_one() {
        assert_eq!(
            pick_reminder_url("j_00000000000000000000000000000042", false),
            "/journeys/j_00000000000000000000000000000042"
        );
        assert_eq!(
            pick_reminder_url("j_00000000000000000000000000000042", true),
            "/journeys/j_00000000000000000000000000000042?pick=usual"
        );
    }

    /// The service dates of a template's minted occurrences, in order.
    async fn minted_dates(pool: &PgPool, template_id: i64) -> Vec<chrono::NaiveDate> {
        sqlx::query_scalar(
            "SELECT jl.service_date FROM journeys j \
             JOIN journey_legs jl ON jl.journey_id = j.id \
             WHERE j.source_template_id = $1 ORDER BY 1",
        )
        .bind(template_id)
        .fetch_all(pool)
        .await
        .expect("read minted dates")
    }

    /// The evening mint (regular journeys design §4.3): at 17:59 London only
    /// today is minted; from 18:00 tomorrow too; a second tick mints
    /// nothing; a skipped tomorrow stays unminted; hour 24 never mints
    /// tomorrow. On 29 Mar 2026 (clocks forward) 18:00 is 17:00 UTC.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                the_evening_mint_adds_tomorrow_once_and_respects_skips \
                -- --ignored --test-threads=1`"]
    async fn the_evening_mint_adds_tomorrow_once_and_respects_skips() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-EVENING-USER";
        seed_user(&pool, user_id).await;
        let day = chrono::NaiveDate::from_ymd_opt(2026, 11, 10).expect("date");
        let next = day.succ_opt().expect("date");
        let after = next.succ_opt().expect("date");
        let template_id = seed_manual_template(
            &pool,
            user_id,
            day,
            chrono::NaiveTime::from_hms_opt(8, 0, 0),
            chrono::NaiveTime::from_hms_opt(8, 10, 0),
        )
        .await;
        sqlx::query("UPDATE journey_templates SET days_of_week = 127 WHERE id = $1")
            .bind(template_id)
            .execute(&pool)
            .await
            .expect("due every day");

        sweep_with_evening_mint_and_drain(&pool, london_now(day, 17, 59), 120, 18)
            .await
            .expect("sweep at 17:59");
        assert_eq!(minted_dates(&pool, template_id).await, vec![day]);

        sweep_with_evening_mint_and_drain(&pool, london_now(day, 18, 0), 120, 18)
            .await
            .expect("sweep at 18:00");
        assert_eq!(minted_dates(&pool, template_id).await, vec![day, next]);

        sweep_with_evening_mint_and_drain(&pool, london_now(day, 18, 15), 120, 18)
            .await
            .expect("sweep at 18:15");
        assert_eq!(
            minted_dates(&pool, template_id).await,
            vec![day, next],
            "a second tick mints nothing"
        );

        // The day after is skipped: tomorrow's evening tick leaves it.
        sqlx::query(
            "INSERT INTO journey_template_skipped_dates (template_id, service_date) VALUES ($1, $2)",
        )
        .bind(template_id)
        .bind(after)
        .execute(&pool)
        .await
        .expect("skip the day after");
        sweep_with_evening_mint_and_drain(&pool, london_now(next, 18, 0), 120, 18)
            .await
            .expect("sweep the next evening");
        assert_eq!(minted_dates(&pool, template_id).await, vec![day, next]);

        // Hour 24: the evening mint is off.
        sweep_with_evening_mint_and_drain(&pool, london_now(after, 23, 0), 120, 24)
            .await
            .expect("sweep with the evening mint off");
        assert_eq!(minted_dates(&pool, template_id).await, vec![day, next]);

        // The spring clock change: 17:00 UTC is 18:00 BST on 29 Mar 2026.
        let spring = chrono::NaiveDate::from_ymd_opt(2026, 3, 29).expect("date");
        let at = |h| spring.and_hms_opt(h, 59, 0).expect("time").and_utc();
        sweep_with_evening_mint_and_drain(&pool, at(16), 120, 18)
            .await
            .expect("sweep at 17:59 BST");
        assert!(
            !minted_dates(&pool, template_id)
                .await
                .contains(&spring.succ_opt().expect("date"))
        );
        sweep_with_evening_mint_and_drain(&pool, at(17), 120, 18)
            .await
            .expect("sweep at 18:59 BST");
        assert!(
            minted_dates(&pool, template_id)
                .await
                .contains(&spring.succ_opt().expect("date"))
        );

        cleanup_template_fixture(&pool, user_id, template_id).await;
    }

    /// Phase D: a `'manual'` template's unmatched leg gets one "pick your
    /// train" push, from two hours before its window, and the sweep never
    /// picks a train for it.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                a_manual_template_leg_is_reminded_once_ahead_of_its_window \
                -- --ignored --test-threads=1`"]
    async fn a_manual_template_leg_is_reminded_once_ahead_of_its_window() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-REMIND-USER";
        let today = today_london();
        seed_user(&pool, user_id).await;
        let template_id = seed_manual_template(
            &pool,
            user_id,
            today,
            chrono::NaiveTime::from_hms_opt(8, 0, 0),
            chrono::NaiveTime::from_hms_opt(8, 10, 0),
        )
        .await;
        seed_departure(&pool, today, "TEST-SWEEP-REMIND-0805", 8, 5).await;

        // 05:30: today's journey is added, but it is too early to remind.
        sweep_and_drain(&pool, london_now(today, 5, 30), 120)
            .await
            .expect("sweep at 05:30");
        let (leg_id, _, _) = template_leg_state(&pool, template_id).await;
        assert_eq!(reminded_at(&pool, user_id, leg_id).await, None);

        // 06:30: inside the two hours; reminded.
        sweep_and_drain(&pool, london_now(today, 6, 30), 120)
            .await
            .expect("sweep at 06:30");
        let first = reminded_at(&pool, user_id, leg_id).await;
        assert!(first.is_some(), "the reminder must have been sent");

        // 07:30: not again.
        sweep_and_drain(&pool, london_now(today, 7, 30), 120)
            .await
            .expect("sweep at 07:30");
        assert_eq!(reminded_at(&pool, user_id, leg_id).await, first);

        let (_, match_mode, train_subscription_id) = template_leg_state(&pool, template_id).await;
        assert_eq!(match_mode, "unmatched", "a manual leg is never picked for");
        assert_eq!(train_subscription_id, None);

        cleanup_template_fixture(&pool, user_id, template_id).await;
    }

    /// No reminder for a manual leg whose window has already passed, one
    /// with no time at all, or one whose owner turned recurring journey
    /// notifications off.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                a_manual_template_leg_is_not_reminded_late_without_a_time_or_when_off \
                -- --ignored --test-threads=1`"]
    async fn a_manual_template_leg_is_not_reminded_late_without_a_time_or_when_off() {
        let pool = connect().await;
        let today = today_london();
        let eight = chrono::NaiveTime::from_hms_opt(8, 0, 0);
        let ten_past = chrono::NaiveTime::from_hms_opt(8, 10, 0);

        // The window has passed by the first tick that sees the leg.
        let user_id = "TEST-SWEEP-REMIND-LATE-USER";
        seed_user(&pool, user_id).await;
        let template_id = seed_manual_template(&pool, user_id, today, eight, ten_past).await;
        sweep_and_drain(&pool, london_now(today, 8, 30), 120)
            .await
            .expect("sweep at 08:30");
        let (leg_id, _, _) = template_leg_state(&pool, template_id).await;
        assert_eq!(reminded_at(&pool, user_id, leg_id).await, None, "too late");
        cleanup_template_fixture(&pool, user_id, template_id).await;

        // No time at all: nothing to remind ahead of.
        let user_id = "TEST-SWEEP-REMIND-OPEN-USER";
        seed_user(&pool, user_id).await;
        let template_id = seed_manual_template(&pool, user_id, today, None, None).await;
        for (hour, minute) in [(0, 37), (7, 30), (12, 0)] {
            sweep_and_drain(&pool, london_now(today, hour, minute), 120)
                .await
                .expect("sweep");
        }
        let (leg_id, _, _) = template_leg_state(&pool, template_id).await;
        assert_eq!(reminded_at(&pool, user_id, leg_id).await, None, "no time");
        cleanup_template_fixture(&pool, user_id, template_id).await;

        // Recurring journey notifications off.
        let user_id = "TEST-SWEEP-REMIND-OFF-USER";
        seed_user(&pool, user_id).await;
        sqlx::query(
            "INSERT INTO notification_preferences (user_id, template_attention) VALUES ($1, FALSE) \
             ON CONFLICT (user_id) DO UPDATE SET template_attention = FALSE",
        )
        .bind(user_id)
        .execute(&pool)
        .await
        .expect("turn recurring journey notifications off");
        let template_id = seed_manual_template(&pool, user_id, today, eight, ten_past).await;
        sweep_and_drain(&pool, london_now(today, 6, 30), 120)
            .await
            .expect("sweep at 06:30");
        let (leg_id, _, _) = template_leg_state(&pool, template_id).await;
        assert_eq!(
            reminded_at(&pool, user_id, leg_id).await,
            None,
            "turned off"
        );
        sqlx::query("DELETE FROM notification_preferences WHERE user_id = $1")
            .bind(user_id)
            .execute(&pool)
            .await
            .ok();
        cleanup_template_fixture(&pool, user_id, template_id).await;
    }

    /// End-to-end: seeds one `'auto'`-mode template + one template leg, and
    /// deliberately publishes ZERO `schedule_destination_departures` rows
    /// for that route/date. Runs `run_template_sweep_cycle` once, asserts
    /// the "needs attention" notification's DB side effect
    /// (`journey_leg_notification_state.last_notified_unmatched`) was
    /// written exactly once, then runs it again and asserts
    /// `last_notified_unmatched_at` is byte-for-byte unchanged -- the
    /// escalation-only, no-re-fire behavior `decision::decide_unmatched_notification`
    /// implements.
    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                run_template_sweep_cycle_notifies_once_on_zero_candidates_and_does_not_renotify \
                -- --ignored --test-threads=1`"]
    async fn run_template_sweep_cycle_notifies_once_on_zero_candidates_and_does_not_renotify() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-CYCLE-UNMATCHED-USER";
        seed_user(&pool, user_id).await;
        let today = today_london();

        let template_id: i64 = sqlx::query_scalar(
            "INSERT INTO journey_templates (user_id, custom_name, default_match_mode, days_of_week, active) \
             VALUES ($1, 'E2E Unmatched Template', 'auto', $2, TRUE) RETURNING id",
        )
        .bind(user_id)
        .bind(decision::weekday_bit(today))
        .fetch_one(&pool)
        .await
        .expect("seed template");

        sqlx::query(
            "INSERT INTO journey_template_legs \
                (template_id, leg_order, origin_crs, destination_crs, depart_after) \
             VALUES ($1, 1, 'RDG', 'WOK', '00:00:00')",
        )
        .bind(template_id)
        .execute(&pool)
        .await
        .expect("seed template leg");

        // Deliberately zero schedule_destination_departures rows for this
        // ROUTE -- but one row for an unrelated route on the same date, so
        // the day itself IS published. That distinction is load-bearing as of
        // the `schedule_published_for` guard added for review finding 7:
        // "zero candidates for this leg's route on a day we genuinely have
        // the timetable for" is the real no-service-found case this test
        // exercises, and it is now deliberately different from "zero
        // candidates because today's CIF delivery hasn't landed" (covered by
        // `no_service_found_is_not_notified_while_the_days_schedule_is_unpublished`,
        // which asserts the opposite outcome).
        sqlx::query(
            "INSERT INTO schedule_destination_departures \
                (service_date, destination_crs, scheduled, train_uid, origin_crs) \
             VALUES ($1, 'PAD', '11:00:00', 'TEST-SWEEP-UNMATCHED-OTHER-ROUTE-UID', 'SLO')",
        )
        .bind(today)
        .execute(&pool)
        .await
        .expect("seed an unrelated published row so the DAY counts as published");

        sweep_and_drain(&pool, Utc::now(), 1440)
            .await
            .expect("first run_template_sweep_cycle must succeed");

        let journey_id: i64 =
            sqlx::query_scalar("SELECT id FROM journeys WHERE source_template_id = $1")
                .bind(template_id)
                .fetch_one(&pool)
                .await
                .expect("a journey must have been minted for this template in the first run");
        let journey_leg_id: i64 =
            sqlx::query_scalar("SELECT id FROM journey_legs WHERE journey_id = $1")
                .bind(journey_id)
                .fetch_one(&pool)
                .await
                .expect("the minted leg must exist");

        let (last_notified_unmatched, last_notified_unmatched_at): (
            Option<bool>,
            Option<DateTime<Utc>>,
        ) = sqlx::query_as(
            "SELECT last_notified_unmatched, last_notified_unmatched_at \
             FROM journey_leg_notification_state WHERE user_id = $1 AND journey_leg_id = $2",
        )
        .bind(user_id)
        .bind(journey_leg_id)
        .fetch_one(&pool)
        .await
        .expect("a notification_state row must exist after the first run's zero-candidate branch");
        assert_eq!(last_notified_unmatched, Some(true));
        let first_at = last_notified_unmatched_at.expect("last_notified_unmatched_at must be set");

        sweep_and_drain(&pool, Utc::now(), 1440)
            .await
            .expect("second run_template_sweep_cycle must also succeed");

        let (_, last_notified_unmatched_at_after): (Option<bool>, Option<DateTime<Utc>>) =
            sqlx::query_as(
                "SELECT last_notified_unmatched, last_notified_unmatched_at \
                 FROM journey_leg_notification_state WHERE user_id = $1 AND journey_leg_id = $2",
            )
            .bind(user_id)
            .bind(journey_leg_id)
            .fetch_one(&pool)
            .await
            .expect("the notification_state row must still exist after replay");
        assert_eq!(
            last_notified_unmatched_at_after,
            Some(first_at),
            "a second run within the same window must not re-write last_notified_unmatched_at"
        );

        sqlx::query("DELETE FROM journeys WHERE id = $1")
            .bind(journey_id)
            .execute(&pool)
            .await
            .ok(); // cascades journey_legs + journey_leg_notification_state
        sqlx::query(
            "DELETE FROM schedule_destination_departures \
             WHERE train_uid = 'TEST-SWEEP-UNMATCHED-OTHER-ROUTE-UID'",
        )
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

    /// Gives a seeded template a target (regular journeys phase 1's
    /// columns): RDG to WOK, leave after 08:00.
    async fn make_target_template(pool: &PgPool, template_id: i64) {
        sqlx::query(
            "UPDATE journey_templates SET origin_crs = 'RDG', destination_crs = 'WOK', \
                    target_kind = 'depart_after', target_time = '08:00' WHERE id = $1",
        )
        .bind(template_id)
        .execute(pool)
        .await
        .expect("give the template a target");
    }

    /// Regular journeys phase 3 (§6.5): stage 2 leaves a template with a
    /// target to the api's plan sweep, even with a train in its window.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                stage_two_leaves_a_target_template_to_the_plan_sweep -- --ignored --test-threads=1`"]
    async fn stage_two_leaves_a_target_template_to_the_plan_sweep() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-TARGET-USER";
        let today = today_london();
        seed_user(&pool, user_id).await;
        let template_id = seed_auto_template(
            &pool,
            user_id,
            "E2E Target Template",
            today,
            chrono::NaiveTime::from_hms_opt(8, 0, 0),
            chrono::NaiveTime::from_hms_opt(8, 10, 0),
        )
        .await;
        make_target_template(&pool, template_id).await;
        seed_departure(&pool, today, "TEST-SWEEP-TARGET-0805", 8, 5).await;

        sweep_and_drain(&pool, london_now(today, 7, 0), 120)
            .await
            .expect("sweep at 07:00");
        let (leg_id, match_mode, train_subscription_id) =
            template_leg_state(&pool, template_id).await;
        assert_eq!(
            match_mode, "unmatched",
            "the plan sweep commits it, not stage 2"
        );
        assert_eq!(train_subscription_id, None);
        assert_eq!(reminded_at(&pool, user_id, leg_id).await, None);

        cleanup_template_fixture(&pool, user_id, template_id).await;
    }

    /// Regular journeys phase 3 (§6.5): the "needs attention" push for a
    /// template with a target comes from the plan sweep's `no_service`,
    /// once, from the lead before the window, in either mode; a remind
    /// mode journey with no way there gets it instead of the pick reminder.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                a_target_templates_no_service_is_pushed_once -- --ignored --test-threads=1`"]
    async fn a_target_templates_no_service_is_pushed_once() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-NO-SERVICE-USER";
        let today = today_london();
        seed_user(&pool, user_id).await;
        for mode in ["auto", "manual"] {
            let template_id = seed_auto_template(
                &pool,
                user_id,
                "E2E No Service",
                today,
                chrono::NaiveTime::from_hms_opt(8, 0, 0),
                chrono::NaiveTime::from_hms_opt(8, 10, 0),
            )
            .await;
            sqlx::query("UPDATE journey_templates SET default_match_mode = $2 WHERE id = $1")
                .bind(template_id)
                .bind(mode)
                .execute(&pool)
                .await
                .expect("set the mode");
            make_target_template(&pool, template_id).await;

            // 05:00: minted, and too early for anything.
            sweep_and_drain(&pool, london_now(today, 5, 0), 120)
                .await
                .expect("sweep at 05:00");
            let (leg_id, _, _) = template_leg_state(&pool, template_id).await;
            assert_eq!(reminded_at(&pool, user_id, leg_id).await, None, "{mode}");

            // Not planned yet (the sweep off): no push from an empty list.
            sweep_and_drain(&pool, london_now(today, 6, 30), 120)
                .await
                .expect("sweep at 06:30");
            if mode == "auto" {
                assert_eq!(reminded_at(&pool, user_id, leg_id).await, None, "{mode}");
            } else {
                // A remind mode leg still gets its pick reminder.
                assert!(reminded_at(&pool, user_id, leg_id).await.is_some());
                sqlx::query("DELETE FROM journey_leg_notification_state WHERE journey_leg_id = $1")
                    .bind(leg_id)
                    .execute(&pool)
                    .await
                    .expect("forget the reminder");
            }

            sqlx::query(
                "UPDATE journeys SET regular_plan_status = 'no_service', \
                        regular_plan = '{}', \
                        regular_planned_at = now() WHERE source_template_id = $1",
            )
            .bind(template_id)
            .execute(&pool)
            .await
            .expect("the sweep found no way there");
            sweep_and_drain(&pool, london_now(today, 6, 40), 120)
                .await
                .expect("sweep at 06:40");
            let first = reminded_at(&pool, user_id, leg_id).await;
            assert!(first.is_some(), "{mode}: needs attention must be sent");
            sweep_and_drain(&pool, london_now(today, 7, 0), 120)
                .await
                .expect("sweep at 07:00");
            assert_eq!(
                reminded_at(&pool, user_id, leg_id).await,
                first,
                "{mode}: once"
            );

            cleanup_template_fixture(&pool, user_id, template_id).await;
            seed_user(&pool, user_id).await;
        }
        cleanup_user(&pool, user_id).await;
    }

    /// The plan sweep found no way there for `journey_id` at `at`.
    async fn no_service_at(pool: &PgPool, journey_id: i64, at: DateTime<Utc>) {
        sqlx::query(
            "UPDATE journeys SET regular_plan_status = 'no_service', regular_plan = '{}', \
                    regular_planned_at = $2 WHERE id = $1",
        )
        .bind(journey_id)
        .bind(at)
        .execute(pool)
        .await
        .expect("the sweep found no way there");
    }

    /// Arrive by 09:00 on the 08:20, withdrawn at 08:17: every other train that
    /// would arrive in time has left, though the target is still to come. The
    /// push doesn't say that there were none.
    #[tokio::test]
    #[ignore = "requires a live database: DATABASE_URL"]
    async fn an_arrive_by_day_whose_other_trains_have_left_is_not_said_to_have_none() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-NO-SERVICE-ARRIVE-BY-USER";
        let today = today_london();
        seed_user(&pool, user_id).await;
        let template_id = seed_auto_template(
            &pool,
            user_id,
            "E2E Arrive By",
            today,
            chrono::NaiveTime::from_hms_opt(8, 15, 0),
            chrono::NaiveTime::from_hms_opt(8, 25, 0),
        )
        .await;
        make_target_template(&pool, template_id).await;
        sqlx::query(
            "UPDATE journey_templates SET target_kind = 'arrive_by', target_time = '09:00' \
             WHERE id = $1",
        )
        .bind(template_id)
        .execute(&pool)
        .await
        .expect("arrive by 09:00");
        seed_departure(&pool, today, "TEST-SWEEP-ARRIVE-BY-0750", 7, 50).await;
        sweep_and_drain(&pool, london_now(today, 5, 0), 120)
            .await
            .expect("sweep at 05:00");
        let (leg_id, _, _) = template_leg_state(&pool, template_id).await;
        let journey_id: i64 =
            sqlx::query_scalar("SELECT journey_id FROM journey_legs WHERE id = $1")
                .bind(leg_id)
                .fetch_one(&pool)
                .await
                .expect("the day");
        no_service_at(&pool, journey_id, london_now(today, 8, 17)).await;

        let text = async || {
            let legs = queries::no_service_target_legs(&pool, today)
                .await
                .expect("read the legs");
            let leg = legs
                .iter()
                .find(|leg| leg.journey_leg_id == leg_id)
                .expect("the day's leg");
            needs_attention_body("Reading to Woking", leg)
        };
        assert_eq!(
            text().await,
            "We couldn't plan your journey today. Tap to pick a train for Reading to Woking."
        );
        // The api's word that the timetable has no train.
        let no_trains = async |reason: &str| {
            sqlx::query(
                "UPDATE journeys SET regular_plan = jsonb_build_object('noTrains', $2::jsonb) \
                 WHERE id = $1",
            )
            .bind(journey_id)
            .bind(reason)
            .execute(&pool)
            .await
            .expect("store the reason");
        };
        no_trains(
            r#"{"originCrs": "RDG", "destinationCrs": "WOK",
                "targetKind": "arrive_by", "targetTime": "09:00:00",
                "limited": false}"#,
        )
        .await;
        let said = text().await;
        assert!(said.starts_with("We found no trains from "), "{said}");
        assert!(
            said.ends_with(" today that arrive by 09:00. Tap to see your journey."),
            "{said}"
        );
        no_trains("null").await;
        assert_eq!(
            text().await,
            "We couldn't plan your journey today. Tap to pick a train for Reading to Woking."
        );
        // With another train picked, it is about the rest.
        sqlx::query(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, origin_crs, destination_crs, service_date, match_mode) \
             VALUES ($1, 2, 'WOK', 'WAT', $2, 'auto')",
        )
        .bind(journey_id)
        .bind(today)
        .execute(&pool)
        .await
        .expect("a second leg");
        assert_eq!(
            text().await,
            "We couldn't plan the rest of your journey today. Tap to pick a train for Reading to \
             Woking."
        );
        sweep_and_drain(&pool, london_now(today, 8, 18), 120)
            .await
            .expect("sweep at 08:18");
        assert!(reminded_at(&pool, user_id, leg_id).await.is_some());

        cleanup_template_fixture(&pool, user_id, template_id).await;
        cleanup_user(&pool, user_id).await;
    }

    /// A day with two legs to pick a train for is one push, about the first.
    #[tokio::test]
    #[ignore = "requires a live database: DATABASE_URL"]
    async fn a_no_service_day_with_two_open_legs_is_pushed_once() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-NO-SERVICE-TWO-LEGS-USER";
        let today = today_london();
        seed_user(&pool, user_id).await;
        let template_id = seed_auto_template(
            &pool,
            user_id,
            "E2E No Service Twice",
            today,
            chrono::NaiveTime::from_hms_opt(8, 0, 0),
            chrono::NaiveTime::from_hms_opt(8, 10, 0),
        )
        .await;
        make_target_template(&pool, template_id).await;
        sweep_and_drain(&pool, london_now(today, 5, 0), 120)
            .await
            .expect("sweep at 05:00");
        let (first, _, _) = template_leg_state(&pool, template_id).await;
        let (journey_id, second): (i64, i64) = sqlx::query_as(
            "INSERT INTO journey_legs \
                (journey_id, leg_order, origin_crs, destination_crs, service_date, match_mode, \
                 depart_after, depart_before) \
             SELECT journey_id, 2, 'WOK', 'WAT', service_date, 'unmatched', '08:20', '08:30' \
             FROM journey_legs WHERE id = $1 RETURNING journey_id, id",
        )
        .bind(first)
        .fetch_one(&pool)
        .await
        .expect("a second leg");
        no_service_at(&pool, journey_id, london_now(today, 6, 30)).await;
        let legs = async || {
            let mut legs = queries::no_service_target_legs(&pool, today)
                .await
                .expect("read the legs");
            legs.retain(|leg| leg.user_id == user_id);
            legs
        };
        let read = legs().await;
        let ids: Vec<i64> = read.iter().map(|leg| leg.journey_leg_id).collect();
        assert_eq!(ids, [first, second]);
        assert!(read.iter().all(|leg| !leg.other_train_picked));

        // Both are inside the two hours, then again on later ticks.
        for (hour, minute) in [(6, 40), (6, 50), (7, 30)] {
            sweep_and_drain(&pool, london_now(today, hour, minute), 120)
                .await
                .expect("sweep");
            assert!(reminded_at(&pool, user_id, first).await.is_some());
            assert_eq!(reminded_at(&pool, user_id, second).await, None);
        }
        assert!(legs().await.is_empty());

        cleanup_template_fixture(&pool, user_id, template_id).await;
        cleanup_user(&pool, user_id).await;
    }

    /// Finding 1's regression test, at the real reported hour: the FIRST
    /// sweep tick after midnight, against a template leg with no time window
    /// at all ("RDG to PAD, no specific time" -- the shape today's
    /// time-flexible-templates feature made auto-committable).
    ///
    /// Before this fix, `main.rs` derived the leg's "earliest bound" as
    /// `depart_after.or(arrive_after).unwrap_or(NaiveTime::MIN)`, i.e. LONDON
    /// MIDNIGHT, so the leg was due from the very first tick of the day and
    /// `pick_nearest_to_now_candidate` was asked which candidate was nearest
    /// to 00:37. That is the 00:34 overnight service -- which has ALREADY
    /// DEPARTED, 3 minutes ago, and beats the 07:15 commuter service 6.5
    /// hours ahead on pure absolute distance. The leg was then flagged
    /// `'auto'` and never re-evaluated, so the user got delay/cancellation/
    /// skip pushes all day for a train they were never on.
    ///
    /// The next-upcoming fix made the sweep commit the 07:15 instead, but
    /// that was still a guess for a leg with no time; since DS-375 such a
    /// leg is never auto-committed at all.
    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                the_first_tick_after_midnight_does_not_bind_an_open_window_leg_to_a_departed_overnight_service \
                -- --ignored --test-threads=1`"]
    async fn the_first_tick_after_midnight_does_not_bind_an_open_window_leg_to_a_departed_overnight_service()
     {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-MIDNIGHT-USER";
        let overnight_uid = "TEST-SWEEP-MIDNIGHT-OVERNIGHT-UID";
        let commuter_uid = "TEST-SWEEP-MIDNIGHT-COMMUTER-UID";
        let today = today_london();
        seed_user(&pool, user_id).await;
        let template_id = seed_auto_template(
            &pool,
            user_id,
            "E2E Midnight Open Window",
            today,
            None, // no depart_after
            None, // no depart_before either -- fully open, every bound NULL
        )
        .await;
        seed_departure(&pool, today, overnight_uid, 0, 34).await;
        seed_departure(&pool, today, commuter_uid, 7, 15).await;

        // 00:37 -- an hourly sweep's first tick after midnight, exactly the
        // reported scenario.
        sweep_and_drain(&pool, london_now(today, 0, 37), 120)
            .await
            .expect("run_template_sweep_cycle must succeed");

        assert_eq!(
            committed_train_uid(&pool, template_id).await,
            None,
            "an open-window leg must not be committed at all (DS-375): not to the 00:34 \
             overnight service that had already departed, and not to {commuter_uid} either"
        );

        cleanup_template_fixture(&pool, user_id, template_id).await;
    }

    /// Finding 1's regression test at a mid-morning tick, for a leg with
    /// only an upper bound (11:00; one with none is never committed since
    /// DS-375), with THREE
    /// candidates -- the "realistic multi-candidate scenario" half of the
    /// same fix, and the one that proves the rule is "next upcoming", not
    /// merely "not an overnight train":
    ///
    /// * 00:34 -- last night's overnight service (what the pre-fix code
    ///   committed to at the first tick after midnight),
    /// * 09:10 -- departed 20 minutes ago, and therefore the NEAREST
    ///   candidate to a 09:30 `now` by absolute distance,
    /// * 10:15 -- the next service that has not yet left, 45 minutes out.
    ///
    /// Pre-fix selection picks 09:10 (20 < 45) and binds the user to a train
    /// that has already gone; post-fix picks 10:15.
    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                a_mid_morning_sweep_commits_an_open_window_leg_to_the_next_upcoming_service \
                -- --ignored --test-threads=1`"]
    async fn a_mid_morning_sweep_commits_an_open_window_leg_to_the_next_upcoming_service() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-MIDMORNING-USER";
        let overnight_uid = "TEST-SWEEP-MIDMORNING-OVERNIGHT-UID";
        let departed_uid = "TEST-SWEEP-MIDMORNING-DEPARTED-UID";
        let upcoming_uid = "TEST-SWEEP-MIDMORNING-UPCOMING-UID";
        let today = today_london();
        seed_user(&pool, user_id).await;
        let template_id = seed_auto_template(
            &pool,
            user_id,
            "E2E Mid-morning Open Window",
            today,
            None,
            chrono::NaiveTime::from_hms_opt(11, 0, 0), // "before 11:00", no lower bound
        )
        .await;
        seed_departure(&pool, today, overnight_uid, 0, 34).await;
        seed_departure(&pool, today, departed_uid, 9, 10).await;
        seed_departure(&pool, today, upcoming_uid, 10, 15).await;

        sweep_and_drain(&pool, london_now(today, 9, 30), 120)
            .await
            .expect("run_template_sweep_cycle must succeed");

        assert_eq!(
            committed_train_uid(&pool, template_id).await.as_deref(),
            Some(upcoming_uid),
            "with no lower bound, the sweep must pick the next service still to depart \
             (10:15) -- not the 09:10 that left 20 minutes ago (nearest by absolute distance), \
             and not last night's 00:34"
        );

        cleanup_template_fixture(&pool, user_id, template_id).await;
    }

    /// Auto-commit prefers a train: with a bus leaving sooner (09:40) and a
    /// train later (10:15), the leg is committed to the train; once only
    /// the bus fits (the train row gone), a fresh leg takes the bus.
    #[tokio::test]
    #[ignore = "requires a live database; run with `DATABASE_URL=... cargo test -p notifier \
                auto_commit_prefers_a_train_and_falls_back_to_a_bus -- --ignored --test-threads=1`"]
    async fn auto_commit_prefers_a_train_and_falls_back_to_a_bus() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-BUSPREF-USER";
        let bus_uid = "TEST-SWEEP-BUSPREF-BUS";
        let train_uid = "TEST-SWEEP-BUSPREF-TRAIN";
        let today = today_london();
        seed_user(&pool, user_id).await;
        let template_id = seed_auto_template(
            &pool,
            user_id,
            "E2E Bus Preference",
            today,
            chrono::NaiveTime::from_hms_opt(9, 0, 0),
            None,
        )
        .await;
        seed_departure(&pool, today, bus_uid, 9, 40).await;
        seed_departure(&pool, today, train_uid, 10, 15).await;
        sqlx::query(
            "INSERT INTO schedule_services (service_date, uid, mode, train_status, stp) \
             VALUES ($1, $2, 'replacement_bus', '5', 'O') \
             ON CONFLICT (service_date, uid) DO UPDATE SET mode = EXCLUDED.mode",
        )
        .bind(today)
        .bind(bus_uid)
        .execute(&pool)
        .await
        .expect("seed schedule_services");

        sweep_and_drain(&pool, london_now(today, 9, 30), 120)
            .await
            .expect("run_template_sweep_cycle must succeed");
        assert_eq!(
            committed_train_uid(&pool, template_id).await.as_deref(),
            Some(train_uid),
            "a train that fits beats a sooner replacement bus"
        );
        cleanup_template_fixture(&pool, user_id, template_id).await;

        // Only the bus left: it is taken rather than leaving the leg empty.
        seed_user(&pool, user_id).await;
        let template_id = seed_auto_template(
            &pool,
            user_id,
            "E2E Bus Fallback",
            today,
            chrono::NaiveTime::from_hms_opt(9, 0, 0),
            None,
        )
        .await;
        seed_departure(&pool, today, bus_uid, 9, 40).await;
        sweep_and_drain(&pool, london_now(today, 9, 30), 120)
            .await
            .expect("run_template_sweep_cycle must succeed");
        assert_eq!(
            committed_train_uid(&pool, template_id).await.as_deref(),
            Some(bus_uid),
            "with no train at all, the bus is the leg's service"
        );
        cleanup_template_fixture(&pool, user_id, template_id).await;
        sqlx::query("DELETE FROM schedule_services WHERE uid = $1")
            .bind(bus_uid)
            .execute(&pool)
            .await
            .ok();
    }

    /// Finding 1's other half: a leg that names ONLY an upper bound
    /// (`depart_before = 09:00` -- "any train, as long as it leaves before
    /// nine") was also swallowed by the `unwrap_or(NaiveTime::MIN)` fallback,
    /// so it too was due from midnight rather than from `lead_minutes` before
    /// the user's own latest acceptable time.
    ///
    /// Runs the sweep at 04:00 with a 120-minute lead window: the leg's real
    /// anchor is 09:00, so 04:00 is 5 hours early and NOTHING may be
    /// committed yet. Pre-fix, the leg was due at midnight and this tick
    /// would have bound it to the 05:50 -- a 5am train for someone who said
    /// "before 9".
    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                an_upper_bound_only_leg_is_not_due_until_its_own_bound_is_within_the_lead_window \
                -- --ignored --test-threads=1`"]
    async fn an_upper_bound_only_leg_is_not_due_until_its_own_bound_is_within_the_lead_window() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-UPPERBOUND-USER";
        let early_uid = "TEST-SWEEP-UPPERBOUND-EARLY-UID";
        let commuter_uid = "TEST-SWEEP-UPPERBOUND-COMMUTER-UID";
        let today = today_london();
        seed_user(&pool, user_id).await;
        let template_id = seed_auto_template(
            &pool,
            user_id,
            "E2E Upper Bound Only",
            today,
            None,                                     // no depart_after
            chrono::NaiveTime::from_hms_opt(9, 0, 0), // "before 09:00"
        )
        .await;
        seed_departure(&pool, today, early_uid, 5, 50).await;
        seed_departure(&pool, today, commuter_uid, 8, 20).await;

        sweep_and_drain(&pool, london_now(today, 4, 0), 120)
            .await
            .expect("run_template_sweep_cycle must succeed");

        assert_eq!(
            committed_train_uid(&pool, template_id).await,
            None,
            "a leg whose only bound is 'before 09:00' must not be committed at 04:00 -- its \
             commit-check is anchored on 09:00 minus the lead window, not on midnight"
        );

        // Now inside the lead window (07:30 is within 120 minutes of 09:00):
        // the same leg commits, and to the 08:20 rather than the 05:50 that
        // has already gone.
        sweep_and_drain(&pool, london_now(today, 7, 30), 120)
            .await
            .expect("second run_template_sweep_cycle must succeed");

        assert_eq!(
            committed_train_uid(&pool, template_id).await.as_deref(),
            Some(commuter_uid),
            "once inside the lead window the leg commits to the next upcoming service still \
             satisfying its own 'before 09:00' bound"
        );

        cleanup_template_fixture(&pool, user_id, template_id).await;
    }

    /// Finding 5: an auto-committed leg's shared `trains` row must carry
    /// CIF's own schedule, and the subscription minted for it must carry the
    /// matching `pin_*` values -- `pin_destination_crs` above all, since
    /// `skip_check::leg_is_skipped` matches a live Darwin departure board by
    /// exactly that column and could never fire while it was NULL.
    ///
    /// Before this fix the auto-commit called the BARE `find_or_create_train`
    /// (the manual "pick a train" route runs `enrich_shared_train` instead),
    /// so every one of these assertions read back NULL.
    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                an_auto_committed_leg_gets_an_enriched_trains_row_and_a_pinned_subscription \
                -- --ignored --test-threads=1`"]
    async fn an_auto_committed_leg_gets_an_enriched_trains_row_and_a_pinned_subscription() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-ENRICH-USER";
        let train_uid = "TEST-SWEEP-ENRICH-UID";
        let today = today_london();
        seed_user(&pool, user_id).await;
        let template_id = seed_auto_template(
            &pool,
            user_id,
            "E2E Enrichment",
            today,
            chrono::NaiveTime::from_hms_opt(9, 0, 0),
            None,
        )
        .await;
        seed_departure(&pool, today, train_uid, 23, 30).await;

        sweep_and_drain(&pool, london_now(today, 9, 30), 120)
            .await
            .expect("run_template_sweep_cycle must succeed");

        let (origin_crs, destination_crs, scheduled_departure): (
            Option<String>,
            Option<String>,
            Option<DateTime<Utc>>,
        ) = sqlx::query_as(
            "SELECT origin_crs, destination_crs, scheduled_departure FROM trains \
             WHERE train_uid = $1 AND service_date = $2",
        )
        .bind(train_uid)
        .bind(today)
        .fetch_one(&pool)
        .await
        .expect("the auto-commit must have created a trains row");
        assert_eq!(
            origin_crs.as_deref(),
            Some("RDG"),
            "the shared trains row must carry CIF's own true origin"
        );
        assert_eq!(
            destination_crs.as_deref(),
            Some("WOK"),
            "...and CIF's own terminus -- this is what create_subscription_for_train copies into \
             pin_destination_crs, which station-skip detection matches Darwin against"
        );
        assert_eq!(
            scheduled_departure,
            Some(london_now(today, 23, 30)),
            "...and the booked departure, as a real UTC instant"
        );

        let (pin_origin_crs, pin_destination_crs): (Option<String>, Option<String>) =
            sqlx::query_as(
                "SELECT ts.pin_origin_crs, ts.pin_destination_crs FROM journeys j \
                 JOIN journey_legs jl ON jl.journey_id = j.id \
                 JOIN train_subscriptions ts ON ts.id = jl.train_subscription_id \
                 WHERE j.source_template_id = $1",
            )
            .bind(template_id)
            .fetch_one(&pool)
            .await
            .expect("the auto-committed leg's subscription must exist");
        assert_eq!(pin_origin_crs.as_deref(), Some("RDG"));
        assert_eq!(
            pin_destination_crs.as_deref(),
            Some("WOK"),
            "the pin columns are copied from the trains row AT SUBSCRIPTION-CREATION TIME, so \
             enrichment has to happen before it -- with this NULL, skip detection is dead"
        );

        cleanup_template_fixture(&pool, user_id, template_id).await;
    }

    /// Finding 7: the zero-candidates branch must not claim "no service was
    /// found" on a day whose schedule has not published yet.
    ///
    /// Seeds an `'auto'` template whose route has no departures at all AND
    /// leaves the whole `service_date` unpublished (every
    /// `schedule_destination_departures` row for today is deleted first), then
    /// asserts NO `journey_leg_notification_state` row was written. That
    /// notification fires at most once per leg for ever
    /// (`decide_unmatched_notification`), so a false one sent at 00:37 -- before
    /// the day's CIF delivery has even landed -- permanently silences the
    /// genuine one a real problem would warrant later the same morning.
    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                no_service_found_is_not_notified_while_the_days_schedule_is_unpublished \
                -- --ignored --test-threads=1`"]
    async fn no_service_found_is_not_notified_while_the_days_schedule_is_unpublished() {
        let pool = connect().await;
        let user_id = "TEST-SWEEP-UNPUBLISHED-USER";
        let today = today_london();
        seed_user(&pool, user_id).await;
        let template_id =
            seed_auto_template(&pool, user_id, "E2E Unpublished Day", today, None, None).await;

        // The day is genuinely unpublished: no rows at all for this
        // service_date, which is what a fresh environment, a
        // schedule-reference outage or a late CIF delivery looks like.
        // Clears this suite's OWN leftovers first (a previous run that
        // panicked before its cleanup), never anything it didn't seed.
        sqlx::query(
            "DELETE FROM schedule_destination_departures \
             WHERE service_date = $1 AND train_uid LIKE 'TEST-%'",
        )
        .bind(today)
        .execute(&pool)
        .await
        .ok();
        let published_before: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM schedule_destination_departures WHERE service_date = $1",
        )
        .bind(today)
        .fetch_one(&pool)
        .await
        .expect("count today's published rows");
        assert_eq!(
            published_before, 0,
            "this test needs an unpublished day; another fixture has left rows for today behind"
        );

        sweep_and_drain(&pool, london_now(today, 0, 37), 120)
            .await
            .expect("run_template_sweep_cycle must succeed");

        let notified: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM journey_leg_notification_state s \
             JOIN journey_legs jl ON jl.id = s.journey_leg_id \
             JOIN journeys j ON j.id = jl.journey_id \
             WHERE j.source_template_id = $1 AND s.last_notified_unmatched",
        )
        .bind(template_id)
        .fetch_one(&pool)
        .await
        .expect("count unmatched notifications");
        assert_eq!(
            notified, 0,
            "'No RDG to WOK service was found for today' must not be sent while we simply do not \
             have today's timetable yet -- it can never be taken back"
        );

        cleanup_template_fixture(&pool, user_id, template_id).await;
    }

    /// Finding 2 (Low-severity): `run_skip_check_cycle` must scope
    /// "today's committed legs" by the London-local calendar date, not
    /// `now.date_naive()` (bare UTC) -- the same UTC/London date-boundary
    /// gap already fixed elsewhere in this codebase (`routes::trains`'s own
    /// `london_now` split, and this file's own `run_template_sweep_cycle`).
    ///
    /// 2026-07-15 is deep in BST (UTC+1): `23:30` UTC on that date is
    /// `00:30` London on `2026-07-16`. The committed leg's `service_date`
    /// is `2026-07-16` (the correct LONDON day) -- pre-fix, `now.date_naive()`
    /// would read `2026-07-15` (the UTC day) for this exact `now`, so
    /// `list_committed_legs_for_today` would look up the wrong day and find
    /// nothing, silently skipping every skip-check for this leg for the
    /// whole BST gap hour.
    ///
    /// No `push_subscriptions` row is seeded for this user, so the push
    /// queue's worker takes its documented "zero subscriptions still counts
    /// as handled" branch and
    /// `journey_leg_notification_state` gets written regardless of whether
    /// a real push was ever attempted -- letting this test observe "the leg
    /// was found and judged skipped" without needing a live push endpoint.
    #[tokio::test]
    #[ignore = "requires a live database with this plan's Task 3 migration already applied; \
                run with `DATABASE_URL=... cargo test -p notifier \
                skip_check_cycle_uses_londons_calendar_date_not_bare_utc_during_the_bst_gap \
                -- --ignored --test-threads=1`"]
    async fn skip_check_cycle_uses_londons_calendar_date_not_bare_utc_during_the_bst_gap() {
        let pool = connect().await;
        let user_id = "TEST-SKIP-CYCLE-BST-USER";
        let train_uid = "TEST-SKIP-CYCLE-BST-UID";
        let utc_date: chrono::NaiveDate = "2026-07-15".parse().unwrap();
        let london_service_date: chrono::NaiveDate = "2026-07-16".parse().unwrap();
        let now = DateTime::parse_from_rfc3339("2026-07-15T23:30:00+00:00")
            .unwrap()
            .with_timezone(&Utc);
        assert_eq!(
            now.date_naive(),
            utc_date,
            "sanity check: this `now` is still 2026-07-15 in bare UTC"
        );
        assert_eq!(
            common::zone::london_date(now),
            london_service_date,
            "sanity check: this `now` is already 2026-07-16 in Europe/London (BST, UTC+1)"
        );

        seed_user(&pool, user_id).await;

        let trains_id: i64 = sqlx::query_scalar(
            "INSERT INTO trains (train_uid, service_date, origin_crs) \
             VALUES ($1, $2, 'RDG') RETURNING id",
        )
        .bind(train_uid)
        .bind(london_service_date)
        .fetch_one(&pool)
        .await
        .expect("seed trains row");

        let train_subscription_id: i64 = sqlx::query_scalar(
            "INSERT INTO train_subscriptions \
                (user_id, service_date, pin_origin_crs, pin_destination_crs, \
                 pin_scheduled_departure, trains_id, resolution_status) \
             VALUES ($1, $2, 'RDG', 'PAD', $3, $4, 'resolved') RETURNING id",
        )
        .bind(user_id)
        .bind(london_service_date)
        .bind(london_service_date.and_hms_opt(9, 0, 0).unwrap().and_utc())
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
                (journey_id, leg_order, origin_crs, destination_crs, service_date, \
                 train_subscription_id, match_mode) \
             VALUES ($1, 1, 'RDG', 'WOK', $2, $3, 'manual') RETURNING id",
        )
        .bind(journey_id)
        .bind(london_service_date)
        .bind(train_subscription_id)
        .fetch_one(&pool)
        .await
        .expect("seed journey_legs row");

        // A live Darwin sample at the leg's own origin (RDG), on a through
        // service to PAD (the subscription's `pin_destination_crs`) that
        // skips WOK -- the leg's own destination -- today. Same fixture
        // shape as `skip_check::tests::seed_station_sample`.
        let departures = serde_json::json!([{
            "service_id": "test-skip-cycle-bst-service",
            "operator": "GW",
            "destination_crs": "PAD",
            "scheduled": "23:45",
            "estimated": "On time",
            "is_cancelled": false,
            "delay_minutes": 0,
            "skipped_stations": ["WOK"],
        }]);
        sqlx::query(
            "INSERT INTO station_samples (crs, polled_at, departures) VALUES ('RDG', NOW(), $1::jsonb) \
             ON CONFLICT (crs) DO UPDATE SET polled_at = EXCLUDED.polled_at, departures = EXCLUDED.departures",
        )
        .bind(departures)
        .execute(&pool)
        .await
        .expect("seed station_samples row");

        skip_check_and_drain(&pool, now)
            .await
            .expect("run_skip_check_cycle must succeed");

        let last_notified_skipped: Option<bool> = sqlx::query_scalar(
            "SELECT last_notified_skipped FROM journey_leg_notification_state \
             WHERE user_id = $1 AND journey_leg_id = $2",
        )
        .bind(user_id)
        .bind(journey_leg_id)
        .fetch_optional(&pool)
        .await
        .expect("read journey_leg_notification_state");
        assert_eq!(
            last_notified_skipped,
            Some(true),
            "the leg's service_date is 2026-07-16 (London-local, matching this now's London \
             date) -- if the cycle scoped its lookup by bare UTC date (2026-07-15) instead, this \
             leg would never be found and no notification_state row would exist at all"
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
            .bind(train_subscription_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM trains WHERE id = $1")
            .bind(trains_id)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM station_samples WHERE crs = 'RDG'")
            .execute(&pool)
            .await
            .ok();
        cleanup_user(&pool, user_id).await;
    }

    /// DS-1221: a leg whose station board can't be read fails every run. The
    /// legs around it are still checked, and the run counts as failed.
    #[tokio::test]
    #[ignore = "requires a live database: DATABASE_URL"]
    async fn a_leg_that_always_fails_blocks_no_other_skipped_stop_push() {
        const USER: &str = "TEST-SKIP-FAILING-USER";
        const DEPARTURES: &str = r#"[{"service_id": "test-skip-failing", "operator": "GW",
            "destination_crs": "PAD", "scheduled": "12:30", "estimated": "On time",
            "is_cancelled": false, "delay_minutes": 0, "skipped_stations": ["WOK"]}]"#;
        let pool = connect().await;
        let date: chrono::NaiveDate = "2026-07-17".parse().unwrap();
        let now = london_now(date, 12, 0);
        cleanup_user(&pool, USER).await;
        seed_user(&pool, USER).await;
        for (crs, departures) in [("ZQF", r#"[{"service_id": 1}]"#), ("ZQG", DEPARTURES)] {
            sqlx::query(
                "INSERT INTO station_samples (crs, polled_at, departures) \
                 VALUES ($1, NOW(), $2::jsonb) \
                 ON CONFLICT (crs) DO UPDATE SET departures = EXCLUDED.departures",
            )
            .bind(crs)
            .bind(serde_json::from_str::<serde_json::Value>(departures).expect("valid JSON"))
            .execute(&pool)
            .await
            .expect("seed a station board");
        }
        // The good leg is in the middle, so one that fails comes first
        // whichever way they are listed.
        let mut legs = Vec::new();
        let mut trains = Vec::new();
        for (n, origin) in ["ZQF", "ZQG", "ZQF"].into_iter().enumerate() {
            let trains_id: i64 = sqlx::query_scalar(
                "INSERT INTO trains (train_uid, service_date, origin_crs) \
                 VALUES ($1, $2, $3) RETURNING id",
            )
            .bind(format!("TEST-SKIP-FAILING-{n}"))
            .bind(date)
            .bind(origin)
            .fetch_one(&pool)
            .await
            .expect("seed a train");
            trains.push(trains_id);
            let subscription_id: i64 = sqlx::query_scalar(
                "INSERT INTO train_subscriptions \
                    (user_id, service_date, pin_origin_crs, pin_destination_crs, \
                     pin_scheduled_departure, trains_id, resolution_status) \
                 VALUES ($1, $2, $3, 'PAD', $4, $5, 'resolved') RETURNING id",
            )
            .bind(USER)
            .bind(date)
            .bind(origin)
            .bind(now)
            .bind(trains_id)
            .fetch_one(&pool)
            .await
            .expect("seed a tracked train");
            let journey_id: i64 = sqlx::query_scalar(
                "INSERT INTO journeys (user_id, custom_name) VALUES ($1, NULL) RETURNING id",
            )
            .bind(USER)
            .fetch_one(&pool)
            .await
            .expect("seed a journey");
            let leg_id: i64 = sqlx::query_scalar(
                "INSERT INTO journey_legs \
                    (journey_id, leg_order, origin_crs, destination_crs, service_date, \
                     train_subscription_id, match_mode) \
                 VALUES ($1, 1, $2, 'WOK', $3, $4, 'manual') RETURNING id",
            )
            .bind(journey_id)
            .bind(origin)
            .bind(date)
            .bind(subscription_id)
            .fetch_one(&pool)
            .await
            .expect("seed a leg");
            legs.push(leg_id);
        }

        let err = skip_check_and_drain(&pool, now)
            .await
            .expect_err("two legs failed");
        assert!(err.to_string().starts_with("2 failed"), "{err:#}");
        let told: Vec<i64> = sqlx::query_scalar(
            "SELECT journey_leg_id FROM journey_leg_notification_state \
             WHERE user_id = $1 AND last_notified_skipped",
        )
        .bind(USER)
        .fetch_all(&pool)
        .await
        .expect("read who was told");
        assert_eq!(told, [legs[1]]);

        cleanup_user(&pool, USER).await;
        sqlx::query("DELETE FROM trains WHERE id = ANY($1)")
            .bind(&trains)
            .execute(&pool)
            .await
            .ok();
        sqlx::query("DELETE FROM station_samples WHERE crs IN ('ZQF', 'ZQG')")
            .execute(&pool)
            .await
            .ok();
    }
}

#[cfg(test)]
mod token_notice_tests {
    use super::*;

    #[test]
    fn the_token_notice_names_the_token_and_where_to_revoke_it() {
        let payload = token_notice_payload(&queries::NewTokenRow {
            id: 42,
            user_id: "u".to_string(),
            name: "Kitchen display".to_string(),
        });
        assert_eq!(payload.title, "New API token created");
        assert!(
            payload.body.contains("\"Kitchen display\""),
            "{}",
            payload.body
        );
        assert!(payload.body.contains("Revoke it in Connected apps"));
        assert_eq!(payload.url, "/account/connected-apps");
        assert_eq!(payload.tag, "token-created-42");
    }
}

#[cfg(test)]
mod grant_notice_tests {
    use super::*;

    fn grant(scopes: &[&str]) -> queries::NewGrantRow {
        queries::NewGrantRow {
            id: 7,
            user_id: "u".to_string(),
            client_display_name: "Distant Signal assistant".to_string(),
            scopes: scopes.iter().map(ToString::to_string).collect(),
        }
    }

    #[test]
    fn the_notice_names_the_app_and_what_it_can_do() {
        let payload = grant_notice_payload(&grant(&["journeys:read", "journeys:write"]));
        assert_eq!(payload.title, "Distant Signal assistant connected");
        assert_eq!(
            payload.body,
            "Distant Signal assistant can now save and read your journeys. Not you? Disconnect \
             it in Connected apps."
        );
        assert_eq!(payload.url, "/account/connected-apps");
        assert_eq!(payload.tag, "grant-created-7");
        let all = grant_notice_payload(&grant(&[
            "journeys:delete",
            "journeys:read",
            "journeys:write",
        ]));
        assert!(
            all.body
                .contains("can now save, read and delete your journeys.")
        );
    }

    #[test]
    fn the_notice_names_reading_the_notification_settings() {
        let both = grant_notice_payload(&grant(&["journeys:read", "preferences:read"]));
        assert!(
            both.body.contains(
                "can now read your journeys, and see your notification settings. Not you?"
            ),
            "{}",
            both.body
        );
        let alone = grant_notice_payload(&grant(&["preferences:read"]));
        assert!(
            alone
                .body
                .contains("can now see your notification settings. Not you?"),
            "{}",
            alone.body
        );
    }
}

#[cfg(test)]
mod exported_cycles_tests {
    use super::*;

    #[test]
    fn a_switched_off_cycle_exports_no_series() {
        let cycles = exported_cycles(false, false);
        assert!(!cycles.contains(&LEAVE_REMINDER_CYCLE), "{cycles:?}");
        assert!(!cycles.contains(&PREDICTED_START_CYCLE), "{cycles:?}");
        assert!(cycles.contains(&LINE_STATUS_CYCLE), "{cycles:?}");
    }

    #[test]
    fn an_enabled_cycle_exports_its_series() {
        let cycles = exported_cycles(true, true);
        assert!(cycles.contains(&LEAVE_REMINDER_CYCLE), "{cycles:?}");
        assert!(cycles.contains(&PREDICTED_START_CYCLE), "{cycles:?}");
        assert_eq!(cycles.len(), 10);
    }

    /// The exported series themselves: with leave reminders off, the
    /// rendered scrape has no `leave_reminder` last-success gauge for the
    /// chart's `DistantSignalNotifierCycleFailing` to see go stale.
    #[test]
    fn registering_with_leave_reminders_off_exports_no_leave_reminder_gauge() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            for cycle in exported_cycles(false, true) {
                ds_runtime::metrics::register_cycle("notifier", cycle);
            }
        });
        let scrape = handle.render();
        assert!(
            scrape.contains("notifier_last_success_timestamp_seconds{cycle=\"line_status\"}"),
            "{scrape}"
        );
        assert!(
            scrape.contains("notifier_last_success_timestamp_seconds{cycle=\"predicted_start\"}"),
            "{scrape}"
        );
        assert!(!scrape.contains("cycle=\"leave_reminder\""), "{scrape}");
    }
}

/// Pins [`london_to_utc`]: a repeated London time resolves to its first
/// reading, a skipped one to `None`, around both clock changes of 2025 and
/// 2026. Expected values come from an independent implementation of the IANA
/// rules.
#[cfg(test)]
mod london_to_utc_pinning_tests {
    use super::*;

    /// `(London wall clock, UTC instant)`.
    #[rustfmt::skip]
    const CASES: &[(&str, Option<&str>)] = &[
        ("2025-03-30T00:00:00", Some("2025-03-30T00:00:00Z")),
        ("2025-03-30T00:30:00", Some("2025-03-30T00:30:00Z")),
        ("2025-03-30T00:59:00", Some("2025-03-30T00:59:00Z")),
        ("2025-03-30T01:00:00", None),
        ("2025-03-30T01:01:00", None),
        ("2025-03-30T01:30:00", None),
        ("2025-03-30T01:59:00", None),
        ("2025-03-30T02:00:00", Some("2025-03-30T01:00:00Z")),
        ("2025-03-30T02:01:00", Some("2025-03-30T01:01:00Z")),
        ("2025-03-30T02:30:00", Some("2025-03-30T01:30:00Z")),
        ("2025-03-30T03:00:00", Some("2025-03-30T02:00:00Z")),
        ("2025-03-29T23:30:00", Some("2025-03-29T23:30:00Z")),
        ("2025-03-29T23:59:00", Some("2025-03-29T23:59:00Z")),
        ("2025-10-26T00:00:00", Some("2025-10-25T23:00:00Z")),
        ("2025-10-26T00:30:00", Some("2025-10-25T23:30:00Z")),
        ("2025-10-26T00:59:00", Some("2025-10-25T23:59:00Z")),
        ("2025-10-26T01:00:00", Some("2025-10-26T00:00:00Z")),
        ("2025-10-26T01:01:00", Some("2025-10-26T00:01:00Z")),
        ("2025-10-26T01:30:00", Some("2025-10-26T00:30:00Z")),
        ("2025-10-26T01:59:00", Some("2025-10-26T00:59:00Z")),
        ("2025-10-26T02:00:00", Some("2025-10-26T02:00:00Z")),
        ("2025-10-26T02:01:00", Some("2025-10-26T02:01:00Z")),
        ("2025-10-26T02:30:00", Some("2025-10-26T02:30:00Z")),
        ("2025-10-26T03:00:00", Some("2025-10-26T03:00:00Z")),
        ("2025-10-25T23:30:00", Some("2025-10-25T22:30:00Z")),
        ("2025-10-25T23:59:00", Some("2025-10-25T22:59:00Z")),
        ("2026-03-29T00:00:00", Some("2026-03-29T00:00:00Z")),
        ("2026-03-29T00:30:00", Some("2026-03-29T00:30:00Z")),
        ("2026-03-29T00:59:00", Some("2026-03-29T00:59:00Z")),
        ("2026-03-29T01:00:00", None),
        ("2026-03-29T01:01:00", None),
        ("2026-03-29T01:30:00", None),
        ("2026-03-29T01:59:00", None),
        ("2026-03-29T02:00:00", Some("2026-03-29T01:00:00Z")),
        ("2026-03-29T02:01:00", Some("2026-03-29T01:01:00Z")),
        ("2026-03-29T02:30:00", Some("2026-03-29T01:30:00Z")),
        ("2026-03-29T03:00:00", Some("2026-03-29T02:00:00Z")),
        ("2026-03-28T23:30:00", Some("2026-03-28T23:30:00Z")),
        ("2026-03-28T23:59:00", Some("2026-03-28T23:59:00Z")),
        ("2026-10-25T00:00:00", Some("2026-10-24T23:00:00Z")),
        ("2026-10-25T00:30:00", Some("2026-10-24T23:30:00Z")),
        ("2026-10-25T00:59:00", Some("2026-10-24T23:59:00Z")),
        ("2026-10-25T01:00:00", Some("2026-10-25T00:00:00Z")),
        ("2026-10-25T01:01:00", Some("2026-10-25T00:01:00Z")),
        ("2026-10-25T01:30:00", Some("2026-10-25T00:30:00Z")),
        ("2026-10-25T01:59:00", Some("2026-10-25T00:59:00Z")),
        ("2026-10-25T02:00:00", Some("2026-10-25T02:00:00Z")),
        ("2026-10-25T02:01:00", Some("2026-10-25T02:01:00Z")),
        ("2026-10-25T02:30:00", Some("2026-10-25T02:30:00Z")),
        ("2026-10-25T03:00:00", Some("2026-10-25T03:00:00Z")),
        ("2026-10-24T23:30:00", Some("2026-10-24T22:30:00Z")),
        ("2026-10-24T23:59:00", Some("2026-10-24T22:59:00Z")),
        ("2026-01-15T00:00:00", Some("2026-01-15T00:00:00Z")),
        ("2026-01-15T00:30:00", Some("2026-01-15T00:30:00Z")),
        ("2026-01-15T01:30:00", Some("2026-01-15T01:30:00Z")),
        ("2026-01-15T02:30:00", Some("2026-01-15T02:30:00Z")),
        ("2026-01-15T08:22:00", Some("2026-01-15T08:22:00Z")),
        ("2026-01-15T23:59:00", Some("2026-01-15T23:59:00Z")),
        ("2026-07-15T00:00:00", Some("2026-07-14T23:00:00Z")),
        ("2026-07-15T00:30:00", Some("2026-07-14T23:30:00Z")),
        ("2026-07-15T01:30:00", Some("2026-07-15T00:30:00Z")),
        ("2026-07-15T02:30:00", Some("2026-07-15T01:30:00Z")),
        ("2026-07-15T08:22:00", Some("2026-07-15T07:22:00Z")),
        ("2026-07-15T23:59:00", Some("2026-07-15T22:59:00Z")),
    ];

    #[test]
    fn london_to_utc_matches_the_table() {
        for &(wall, expected) in CASES {
            let naive: chrono::NaiveDateTime = wall.parse().unwrap();
            let expected: Option<DateTime<Utc>> = expected.map(|raw| raw.parse().unwrap());
            assert_eq!(london_to_utc(naive), expected, "{wall} London");
        }
    }
}
