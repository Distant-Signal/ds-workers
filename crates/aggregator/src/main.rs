//! `aggregator`: periodically recomputes every line's status from
//! incidents + LDBWS samples and writes it to `line_status`/
//! `line_status_history`. See
//! `docs/superpowers/specs/2026-07-06-aggregator-read-api-design.md` for
//! the original design, and
//! `docs/superpowers/specs/2026-07-09-custom-lines-and-blended-stats-design.md`
//! for the custom-lines addition.

mod aggregation;
mod archive;
mod archive_expiry;
mod config;
mod darwin_shadow;
mod dedup;
mod full_coverage_window;
mod no_trains;
mod queries;
mod sample_filter;

use std::collections::HashMap;
use std::time::Duration;

use clap::Parser;
use common::segments::SegmentRegistry;
use common::{Defaults, LineDefinition, LineStatus, LineStatusReport};
use config::Config;
use dedup::SeenServiceLedger;

/// The Postgres pool size when `DATABASE_MAX_CONNECTIONS` is unset.
const DB_POOL_SIZE: u32 = 10;

/// What `--print-config-defaults` prints (`ds_runtime::service_args`).
fn config_defaults() -> ds_runtime::service_args::ConfigDefaults {
    ds_runtime::service_args::ConfigDefaults::for_config::<Config>("aggregator")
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

    ds_runtime::logging::init("aggregator");

    let config = Config::parse();
    // Fails startup on an enabled-but-incomplete archive config; `None`
    // (the default) keeps every prune delete-only, exactly as before.
    let archiver = archive::Archiver::from_args(&config.archive)?;
    if let Some(archiver) = &archiver {
        tracing::info!(?archiver, "cold archive enabled for retention prunes");
    }
    // Client-side archive expiry: `None` unless ARCHIVE_EXPIRY_ENABLED.
    // Fails startup on an unsafe setting (retention under the 90-day
    // floor, a short or protected prefix).
    let expirer = archive_expiry::ExpirySettings::from_args(
        &config.archive.expiry,
        config.archive.archive_enabled,
        &config.archive.archive_s3_prefix,
    )?
    .zip(archiver.as_ref())
    .map(|(settings, archiver)| archiver.expirer(settings));
    if let Some(expirer) = &expirer {
        tracing::info!(?expirer, "cold archive expiry enabled");
    }
    if config.metrics_enabled {
        ds_runtime::metrics::install(config.metrics_port)?;
        ds_store::pool::register_metrics();
    }
    full_coverage_window::init_metrics();
    let window_settings =
        full_coverage_window::WindowSettings::from_args(&config.full_coverage_window);
    tracing::info!(
        mode = window_settings.mode.as_str(),
        allowlist = ?window_settings.allowlist,
        min_rank = window_settings.min_rank,
        "windowed full-coverage severity"
    );
    let (ready, progress) = health_http::spawn_worker(&config.health);
    // INF-5: wait for Postgres (e.g. still in crash recovery after a node
    // reboot) instead of exiting into CrashLoopBackOff. `/healthz` stays
    // 503 until this returns; `/livez` stays 200 while it retries.
    // application_name, statement/idle-in-transaction timeouts and a short
    // acquire_timeout; see `ds_runtime::pg`. The retention prunes and archive
    // batches raise the statement timeout for their own transactions.
    // ds_store's wrapper adds the db_pool_* metrics.
    let pool = ds_store::pool::PoolSettings::from_env("distant-signal-aggregator", DB_POOL_SIZE)?
        .connect_until_ready(config.database_url.expose(), Some(&progress))
        .await?;
    // The schema gate (spec §12.2): no loop and no readiness until the
    // schema and grants this build needs are there; exits after 15 minutes.
    ds_store::schema::wait_for_schema(&pool, ds_store::schema::DbRole::Aggregator, Some(&progress))
        .await?;
    ready.store(true, std::sync::atomic::Ordering::Relaxed);

    let static_lines: HashMap<String, LineDefinition> = config
        .lines
        .iter()
        .map(|l| (l.id.clone(), l.clone()))
        .collect();
    tracing::info!(count = static_lines.len(), "loaded static line catalogue");
    // Which board departures count for a line (SAMPLE_FILTER_MODE, legacy
    // by default). The touch sets are a pure function of the catalogue
    // loaded above, so they are computed once here.
    let sample_relevance =
        sample_filter::SampleRelevance::new(config.sample_filter_mode, &config.lines)
            .with_min_affected_trains(config.min_affected_trains);
    tracing::info!(
        mode = sample_relevance.mode().as_str(),
        touch_lines = sample_relevance.touch_line_count(),
        min_affected_trains = sample_relevance.min_affected_trains(),
        "sample filter"
    );
    sample_filter::init_metrics(&sample_relevance);

    let defaults = Defaults {
        // FULL_COVERAGE_SPARSE_MIN_CANCELLED: the chart's knob for rule A;
        // a line's severity_overrides still win over it.
        full_coverage_sparse_min_cancelled: config
            .full_coverage_window
            .full_coverage_sparse_min_cancelled,
        ..Defaults::default()
    };

    // Lives for the whole process, threaded into every cycle -- this is
    // exactly what makes the dedup ledger "in-memory, restart-scoped"
    // rather than per-cycle: a service seen on cycle N must still be
    // recognized as already-counted on cycle N+1. See `dedup`'s module
    // docs for why a process-lifetime, non-persisted ledger is judged
    // sufficient.
    let mut dedup_ledger = SeenServiceLedger::new();

    if archiver.is_some() {
        // Registered at 0 so the chart's archive alert sees the first
        // failure with a plain increase().
        for name in [
            "aggregator_archive_upload_failures_total",
            "aggregator_archive_batches_changed_total",
        ] {
            metrics::counter!(ds_runtime::metrics::metric_name(name)).increment(0);
        }
    }
    if archiver.as_ref().is_some_and(|a| a.archives("trains")) {
        // aggregator_archive_cycles_total{cycle="trains",result} and
        // aggregator_archive_last_success_timestamp_seconds, seeded to
        // process start like every other cycle gauge, so the chart's
        // DistantSignalArchiveStale neither fires on a fresh pod nor stays
        // silent on one whose every archive cycle fails.
        ds_runtime::metrics::register_cycle(ARCHIVE_METRICS_SERVICE, ARCHIVE_TRAINS_CYCLE);
    }
    register_retention_metrics();
    // Its own task: a slow LIST or a store outage touches neither
    // aggregation nor the retention prunes.
    let mut expiry = expirer.map(|expirer| {
        archive_expiry::init_metrics(expirer.settings());
        tokio::spawn(archive_expiry::expiry_loop(expirer))
    });
    darwin_shadow::init_metrics(config.sample_source);
    if config.sample_source == darwin_shadow::SampleSource::Shadow {
        tracing::info!("darwin shadow sampling enabled; LDBWS still decides every line");
        // Detached: it only reads and records, so neither its failures nor
        // its pace touch the live loop.
        tokio::spawn(darwin_shadow::shadow_loop(
            pool.clone(),
            static_lines.clone(),
            defaults.clone(),
            sample_filter::SampleRelevance::new(config.sample_filter_mode, &config.lines)
                .with_min_affected_trains(config.min_affected_trains),
            Duration::from_secs(config.poll_interval_secs),
        ));
    }
    let retention = tokio::spawn(retention_loop(
        pool.clone(),
        RetentionSettings::from_config(&config),
        archiver,
        Duration::from_secs(config.poll_interval_secs),
    ));

    // aggregator_cycles_total{cycle="aggregate",result} and
    // aggregator_last_success_timestamp_seconds, read by the chart's
    // DistantSignalAggregatorCycleFailing (see ds_runtime::metrics::register_cycle).
    ds_runtime::metrics::register_cycle("aggregator", AGGREGATE_CYCLE);
    let mut interval = cycle_interval(Duration::from_secs(config.poll_interval_secs));

    loop {
        progress.idle(interval.tick()).await;

        let cycle_start = std::time::Instant::now();
        let result = run_cycle(
            &pool,
            &static_lines,
            &defaults,
            &mut dedup_ledger,
            config.full_coverage_enabled_default,
            &window_settings,
            &sample_relevance,
        )
        .await;

        if let Err(err) = &result {
            tracing::error!(
                error = format!("{err:#}"),
                "aggregation cycle failed; will retry next interval"
            );
        }
        ds_runtime::metrics::record_cycle("aggregator", AGGREGATE_CYCLE, result.is_ok());

        // Aggregation only, since retention moved to its own task (SVC-06);
        // retention has `aggregator_retention_duration_seconds`.
        metrics::histogram!(ds_runtime::metrics::metric_name(
            "aggregator_cycle_duration_seconds"
        ))
        .record(cycle_start.elapsed().as_secs_f64());
        progress.beat();

        // The retention task never returns on its own; if it has, it
        // panicked. Exit so Kubernetes restarts the pod rather than running
        // on with the licensing prunes silently stopped.
        if retention.is_finished() {
            let outcome = retention.await;
            anyhow::bail!("the retention task stopped unexpectedly: {outcome:?}");
        }
        if let Some(expiry) = expiry.take_if(|t| t.is_finished()) {
            let outcome = expiry.await;
            anyhow::bail!("the archive expiry task stopped unexpectedly: {outcome:?}");
        }
    }
}

/// The `cycle` label of the aggregation pass's cycle metrics.
const AGGREGATE_CYCLE: &str = "aggregate";

/// Every retention knob, copied out of `Config` for the retention task.
#[derive(Debug, Clone, Copy)]
struct RetentionSettings {
    history_retention_days: i64,
    daily_stats_retention_days: i64,
    half_hourly_stats_retention_hours: i64,
    trust_event_backlog_retention_days: i64,
    trains_retention_days: i64,
    untracked_trains_retention_days: i64,
    trains_snapshot_guard_max_days: i64,
    ldbws_pinned_boards_max_days: i64,
    schedule_destination_departures_retention_days: i64,
    schedule_derived_products_retention_days: i64,
    schedule_line_population_retention_days: i64,
    full_coverage_line_stats_retention_days: i64,
    full_coverage_window_stats_retention_days: i64,
}

impl RetentionSettings {
    fn from_config(config: &Config) -> Self {
        Self {
            history_retention_days: config.history_retention_days,
            daily_stats_retention_days: config.daily_stats_retention_days,
            half_hourly_stats_retention_hours: config.half_hourly_stats_retention_hours,
            trust_event_backlog_retention_days: config.trust_event_backlog_retention_days,
            trains_retention_days: config.trains_retention_days,
            untracked_trains_retention_days: config.untracked_trains_retention_days,
            trains_snapshot_guard_max_days: config.trains_snapshot_guard_max_days,
            ldbws_pinned_boards_max_days: config.ldbws_pinned_boards_max_days,
            schedule_destination_departures_retention_days: config
                .schedule_destination_departures_retention_days,
            schedule_derived_products_retention_days: config
                .schedule_derived_products_retention_days,
            schedule_line_population_retention_days: config.schedule_line_population_retention_days,
            full_coverage_line_stats_retention_days: config.full_coverage_line_stats_retention_days,
            full_coverage_window_stats_retention_days: config
                .full_coverage_window
                .full_coverage_window_stats_retention_days,
        }
    }
}

/// The retention prunes, on their own task and interval (SVC-06).
///
/// They used to run inline after each aggregation pass, so a slow prune --
/// above all the cold archive's uploads, which under the `retain` policy
/// pay object storage's whole retry window on every run while it is down --
/// held up line-status aggregation for as long as it took. They share
/// nothing with `run_cycle` but the pool, so each now keeps its own cadence.
/// Same interval as aggregation (`poll_interval_secs`); a run that overruns
/// just delays the next one (`MissedTickBehavior::Delay`).
///
/// Retention still runs UNCONDITIONALLY: it never depended on aggregation
/// succeeding, and two of its tiers enforce RDM licensing obligations
/// (`trust_event_backlog`'s 1-day window, the LDBWS-derived stats tables'
/// ceiling), so a run of failing aggregation cycles must not suspend them.
async fn retention_loop(
    pool: sqlx::PgPool,
    settings: RetentionSettings,
    archiver: Option<archive::Archiver>,
    interval: Duration,
) {
    let mut interval = cycle_interval(interval);
    loop {
        interval.tick().await;
        let started = std::time::Instant::now();
        run_retention_pass(&pool, &settings, archiver.as_ref()).await;
        metrics::histogram!(ds_runtime::metrics::metric_name(
            "aggregator_retention_duration_seconds"
        ))
        .record(started.elapsed().as_secs_f64());
    }
}

/// Logs and counts what the trains journey hold keeps (trains a
/// journey leg is bound to) and what its hard bound is about to prune anyway.
/// Runs before the trains prune so `forced` is what that prune will take.
/// A failure here is logged and leaves the prune to run (and fail the same
/// way if the grant is missing).
async fn report_trains_snapshot_guard(
    pool: &sqlx::PgPool,
    trains_retention_days: i64,
    trains_snapshot_guard_max_days: i64,
) {
    let counts = match queries::trains_snapshot_guard_counts(
        pool,
        trains_retention_days,
        trains_snapshot_guard_max_days,
    )
    .await
    {
        Ok(counts) => counts,
        Err(err) => {
            tracing::error!(
                error = format!("{err:#}"),
                "counting trains held by the journey hold failed"
            );
            return;
        }
    };
    metrics::gauge!(ds_runtime::metrics::metric_name(
        "aggregator_trains_snapshot_guard_held"
    ))
    .set(f64::from(i32::try_from(counts.held).unwrap_or(i32::MAX)));
    if counts.held > 0 {
        tracing::warn!(
            held = counts.held,
            guard_max_days = trains_snapshot_guard_max_days,
            retention_days = trains_retention_days,
            "trains past retention kept because a journey leg is still bound to them"
        );
    }
    if counts.forced > 0 {
        metrics::counter!(ds_runtime::metrics::metric_name(
            "aggregator_trains_snapshot_guard_forced_total"
        ))
        .increment(counts.forced.unsigned_abs());
        tracing::warn!(
            forced = counts.forced,
            guard_max_days = trains_snapshot_guard_max_days,
            "trains past TRAINS_SNAPSHOT_GUARD_MAX_DAYS are being pruned with a journey leg \
             still bound to them (the leg loses its train); is the api's journey retention stuck?"
        );
    }
}

/// Exports `distant_signal_aggregator_pinned_trains_missing_data{kind}`: the
/// trains a journey leg is bound to that lost data the pin keeps
/// (`queries::pinned_train_gaps`). Runs before the prunes, so it sees what
/// the previous run left. A failure is logged and leaves the gauge as it was.
async fn report_pinned_train_gaps(
    pool: &sqlx::PgPool,
    services_retention_days: i64,
    derived_retention_days: i64,
    trains_retention_days: i64,
    trains_snapshot_guard_max_days: i64,
) {
    let gaps = match queries::pinned_train_gaps(
        pool,
        services_retention_days,
        derived_retention_days,
        trains_retention_days,
        trains_snapshot_guard_max_days,
        queries::pin_shipped_date(),
    )
    .await
    {
        Ok(gaps) => gaps,
        Err(err) => {
            tracing::error!(
                error = format!("{err:#}"),
                "counting pinned trains missing data failed"
            );
            return;
        }
    };
    for (kind, count) in [
        ("schedule_services", gaps.schedule_services),
        ("schedule_departures", gaps.schedule_departures),
        ("calling_points", gaps.calling_points),
        ("current_state", gaps.current_state),
    ] {
        metrics::gauge!(
            ds_runtime::metrics::metric_name("aggregator_pinned_trains_missing_data"),
            "kind" => kind
        )
        .set(f64::from(i32::try_from(count).unwrap_or(i32::MAX)));
        if count > 0 {
            tracing::error!(
                kind,
                count,
                "trains a journey leg is bound to are missing data the pin should have kept"
            );
        }
    }
}

/// Exports `distant_signal_aggregator_bound_legs_without_train{state}`: the
/// train legs of kept journeys whose subscription is matched but whose
/// `trains` row is gone (`queries::bound_legs_without_train`), from the pin's
/// ship date on. `unsnapshotted` (no snapshot either: the leg's train data is
/// lost) logs an ERROR when above zero; `snapshotted` (the leg falls back to
/// its snapshot) is informational. Runs before the prunes, like
/// [`report_pinned_train_gaps`]. A failure is logged and leaves the gauges as
/// they were.
async fn report_bound_legs_without_train(pool: &sqlx::PgPool, trains_snapshot_guard_max_days: i64) {
    let legs = match queries::bound_legs_without_train(
        pool,
        trains_snapshot_guard_max_days,
        queries::pin_shipped_date(),
    )
    .await
    {
        Ok(legs) => legs,
        Err(err) => {
            tracing::error!(
                error = format!("{err:#}"),
                "counting bound legs without a train failed"
            );
            return;
        }
    };
    for (state, count) in [
        ("unsnapshotted", legs.unsnapshotted),
        ("snapshotted", legs.snapshotted),
    ] {
        metrics::gauge!(
            ds_runtime::metrics::metric_name("aggregator_bound_legs_without_train"),
            "state" => state
        )
        .set(f64::from(i32::try_from(count).unwrap_or(i32::MAX)));
    }
    if legs.unsnapshotted > 0 {
        tracing::error!(
            count = legs.unsnapshotted,
            "journey legs bound to a train that no longer exists have no snapshot either: \
             their train data is lost"
        );
    }
}

/// One retention run: every prune, each in its own error scope
/// (`retention_step`), so one failing prune never skips another; each
/// failure is logged, counted and left for the next run.
async fn run_retention_pass(
    pool: &sqlx::PgPool,
    settings: &RetentionSettings,
    archiver: Option<&archive::Archiver>,
) {
    run_retention(
        pool,
        settings.history_retention_days,
        settings.daily_stats_retention_days,
        settings.half_hourly_stats_retention_hours,
        settings.trust_event_backlog_retention_days,
        settings.trains_retention_days,
        settings.untracked_trains_retention_days,
        settings.trains_snapshot_guard_max_days,
        settings.ldbws_pinned_boards_max_days,
        settings.schedule_destination_departures_retention_days,
        settings.schedule_derived_products_retention_days,
        settings.schedule_line_population_retention_days,
        settings.full_coverage_line_stats_retention_days,
        archiver,
    )
    .await;
    let pruned = retention_step(
        "full_coverage_window_stats",
        full_coverage_window::prune_full_coverage_window_stats(
            pool,
            settings.full_coverage_window_stats_retention_days,
        ),
    )
    .await;
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_full_coverage_window_stats_pruned_total"
    ))
    .increment(pruned);
}

/// Cap on how many lines' writes share a single `sqlx::Transaction` in
/// `run_cycle`, below. Mirrors `crates/api/src/data/queries.rs`'s
/// `UPSERT_CHUNK_SIZE` (50) -- same rationale, same codebase precedent
/// (`upsert_incidents`'s doc comment there spells out the tradeoff in
/// detail): batch enough per transaction to collapse most of the
/// per-statement WAL-fsync cost this mitigation targets, but cap it so a
/// mid-batch failure only rolls back one chunk's worth of otherwise-good
/// writes, not the whole cycle, and so no single transaction holds row
/// locks across an unbounded number of lines for an unbounded time.
///
/// # Why chunked transactions, not one whole-cycle transaction
///
/// See docs/superpowers/specs/2026-09-02-slow-query-warnings-research.md,
/// Recommendation #3. Before this change, `run_cycle` issued one
/// autocommitted statement per line per write (~2-3 for
/// `write_line_status`, 2 more for the daily/half-hourly stats pair) --
/// up to ~300-400 independent WAL-fsync-gated commits per 60s cycle
/// across up to ~110 lines, which the research doc ranks as the most
/// likely driver of production `sqlx::query: slow statement` warnings
/// (many backends committing into the same WAL at once, not a per-query
/// inefficiency).
///
/// A single transaction wrapping the *entire* cycle was considered and
/// rejected: `run_cycle`'s caller (`main`, above) already treats any `Err`
/// from a cycle as "log it, retry the whole computation next interval"
/// (60s later) -- there is no partial-credit handling today, so the
/// *existing* per-statement-commit code already tolerates "a failure
/// partway through drops the rest of this cycle's writes" as its error
/// model. But collapsing all ~110 lines' worth of `write_line_status` (and
/// separately, all lines' worth of daily/half-hourly stats) into ONE
/// transaction each would mean a single bad statement -- realistically a
/// transient error on one specific line, not the common case -- rolls back
/// every other, unrelated line's already-computed, already-queued write
/// too, discarding good work for lines that had nothing wrong with them.
/// That is a real regression versus today's "each line's write succeeds or
/// fails independently" behavior, not just a hypothetical concern, since a
/// connection-level failure (which would already lose everything in
/// flight regardless of batching) is far from the only way a single
/// statement can fail.
///
/// Chunking splits the difference precisely: within a chunk, an early
/// line's failure does roll back that chunk's other lines (an accepted,
/// bounded regression -- at most `WRITE_CHUNK_SIZE` lines' worth, and the
/// whole cycle retries in 60s anyway, mirroring `upsert_incidents`'s own
/// "the poller resends the full state every round" reasoning), while
/// still collapsing WAL-fsync count from one-per-statement down to
/// roughly `lines / WRITE_CHUNK_SIZE` transactions for each pass. At the
/// pasted log's own `lines=110`, that's 3 transactions instead of up to
/// ~330 individual commits for the `write_line_status` pass alone.
///
/// The daily/half-hourly stats pass (below) is chunked separately from the
/// `write_line_status` pass, in its own set of transactions -- the two
/// passes touch different tables for a different purpose and have no
/// atomicity requirement *between* them (a line's status can legitimately
/// update in one cycle while its stats contribution lands, or doesn't, in
/// another -- they were never coupled even before this change, since they
/// were always separate autocommitted statements). This also matches the
/// research doc's own suggestion of "a separate one for the daily/
/// half-hourly stats pass."
///
/// One caveat worth recording rather than hiding: `dedup::SeenServiceLedger`
/// (see `dedup.rs`) is mutated in-memory, synchronously, *before* the
/// corresponding `record_daily_stats`/`record_half_hourly_stats` calls in
/// the loop below run. If a chunk's transaction later fails and rolls
/// back, every line already processed earlier in that same chunk has its
/// dedup "seen" marks stay consumed in memory even though their DB writes
/// for this cycle just got undone -- a pre-existing risk (it already
/// existed per-line, pre-batching, whenever a single `write_line_status`/
/// record_*_stats call failed) that chunking widens from "1 line" to "up
/// to `WRITE_CHUNK_SIZE` lines" in the rare case a chunk transaction has to
/// roll back. `record_daily_stats`/`record_half_hourly_stats` do simple
/// parameterized `INSERT ... ON CONFLICT` against tables with real PKs on
/// entirely local, already-valid data, so this is expected to be
/// vanishingly rare in practice (the realistic failure mode is a
/// connection-level error, which loses in-flight work regardless of
/// batching); a smaller `WRITE_CHUNK_SIZE` trades this exposure directly
/// against transaction count/WAL-fsync savings if it ever needs revisiting.
const WRITE_CHUNK_SIZE: usize = 50;

/// Builds `main`'s own top-level cycle `tokio::time::Interval`, with
/// `MissedTickBehavior::Delay` rather than the default `Burst`.
///
/// `Burst` fires every missed tick back-to-back with zero gap once a cycle
/// overruns `poll_interval` (a slow DB write, a stuck retention pass, or a
/// run of failing cycles that each still take real wall-clock time) --
/// exactly when the service is already struggling, it would pile up a
/// burst of immediate follow-up cycles against the database instead of
/// settling back into its normal cadence. `Delay` instead waits a fresh
/// `poll_interval` from whenever the overrun tick actually completes, so a
/// slow or failing cycle degrades to a slower cadence, never a
/// thundering-herd burst. Same fix, same rationale, as
/// `common::poller_loop`'s `poll_interval_with_delay_on_overrun` (shared by
/// every `poller-*` crate) and `enricher`'s own loop -- `aggregator`
/// predates `common::poller_loop` and does not share its loop scaffolding
/// (it has its own retention pass interleaved with aggregation, see
/// `run_retention` below), so this crate needed the identical fix applied
/// locally rather than by adopting that shared helper. Split into its own
/// function, mirroring `poller_loop`'s, so the configuration is directly
/// assertable in a unit test via `Interval::missed_tick_behavior()`,
/// since the missed-tick BEHAVIOR itself (skipping ticks under a real
/// overrun) isn't practically observable without a slow, flaky, real-time
/// test.
fn cycle_interval(poll_interval: Duration) -> tokio::time::Interval {
    let mut interval = tokio::time::interval(poll_interval);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

// This crate's own single-call-site orchestration function. Every retention
// knob it used to thread through now belongs to `run_retention` instead --
// see that function's doc comment for why pruning is no longer part of this
// one's `?`-chain.
#[expect(
    clippy::cast_precision_loss,
    clippy::too_many_lines,
    reason = "metric gauges take f64, and these counts and timestamps stay far below 2^52; long but linear; splitting it would scatter its shared state across helpers"
)]
async fn run_cycle(
    pool: &sqlx::PgPool,
    static_lines: &HashMap<String, LineDefinition>,
    defaults: &Defaults,
    dedup_ledger: &mut SeenServiceLedger,
    full_coverage_enabled_default: bool,
    window_settings: &full_coverage_window::WindowSettings,
    sample_relevance: &sample_filter::SampleRelevance,
) -> anyhow::Result<()> {
    // Every custom line loaded here is merged into the global catalogue and
    // then fully re-evaluated below -- its own matcher pass against every
    // active incident beside the catalogue (`aggregation::MatchSets`: it
    // never changes the catalogue's or another custom line's matches),
    // segment rebuild, `line_status`/stats writes -- on every
    // cycle, for as long as it exists. That per-cycle cost is what
    // `crates/api`'s `custom_lines::MAX_CUSTOM_LINES_PER_USER` bounds at the
    // creation end; there is deliberately no cap enforced here, since
    // silently dropping catalogued lines mid-cycle would be worse than the
    // work of evaluating them.
    let custom_lines = queries::load_custom_lines(pool).await?;
    let custom_ids: std::collections::HashSet<String> =
        custom_lines.iter().map(|c| c.id.clone()).collect();
    let lines = aggregation::merge_custom_lines(static_lines, custom_lines);
    let registry = SegmentRegistry::new(&lines);

    let incidents = queries::load_incidents(pool).await?;
    // Rows for stations no line samples any more (the catalogue dropped
    // them) are never refreshed, so they would otherwise sit in the table
    // and be reported as stale every cycle. Fail-open: a failed prune only
    // means they are dropped as stale below, as before.
    match queries::prune_orphaned_station_samples(
        pool,
        &aggregation::sampled_stations(&lines),
        aggregation::MAX_SAMPLE_AGE_MINUTES,
    )
    .await
    {
        Ok(pruned) if !pruned.is_empty() => tracing::info!(
            count = pruned.len(),
            "deleted station_samples rows for stations no line samples any more"
        ),
        Ok(_) => {}
        Err(err) => tracing::warn!(
            error = format!("{err:#}"),
            "failed to prune orphaned station_samples rows; will retry next cycle"
        ),
    }
    let mut samples =
        queries::load_station_samples(pool, &aggregation::sampled_stations(static_lines)).await?;
    // Freshness gate on the LDBWS snapshot BEFORE anything reads it, so both
    // consumers below -- `aggregation::aggregate`'s severity inference and
    // `dedup::dedup_new_sample_stats`'s daily "distinct trains" rollup -- see
    // the same live-only view. See `aggregation::drop_stale_samples`.
    let stale_samples_dropped = aggregation::drop_stale_samples(&mut samples, chrono::Utc::now());
    // Bus and ferry departures are not trains: out of the line statistics,
    // still stored. See `aggregation::drop_non_train_departures`.
    let non_train_excluded = aggregation::drop_non_train_departures(&mut samples);
    non_train_excluded.record_metrics();

    // Station names resolve the places each incident names into line
    // evidence (`common::station_resolver`), and "No trains between X and
    // Y" against each matched line (`no_trains`). Fail-open: without them
    // every incident is matched and classified as before 2026-10-06
    // (keyword, else operator-wide).
    let station_names = queries::load_station_names(pool)
        .await
        .unwrap_or_else(|err| {
            tracing::warn!(error = format!("{err:#}"), "failed to load station names; \"no trains between\" incidents are not resolved this cycle");
            no_trains::StationGazetteer::default()
        });
    let mut reports = aggregation::aggregate(
        &lines,
        &incidents,
        &samples,
        &registry,
        defaults,
        &station_names,
        sample_relevance,
    );
    // Future disruption notes beside each line's status (2026-10-06).
    let upcoming = aggregation::upcoming_by_line(
        &lines,
        &incidents,
        &registry,
        &station_names,
        chrono::Utc::now(),
    );
    // Layer 3 (Decision 3): merges a per-line materialized full-coverage
    // signal onto the reports Layer 1/2 already built. `full-coverage-consumer`
    // (docs/superpowers/plans/2026-09-04-option-b-live-consumer-plan.md,
    // Task 14) is that dedicated TRUST-vs-schedule consumer -- this reads
    // its output directly via SQL (this crate's own `PgPool`, not HTTP;
    // see that plan's Correction 1). Fails open to an empty map on a
    // query error, matching this crate's other reload passes' fail-open
    // posture (e.g. `stanox_crs`) -- every real line then reads as
    // Pending for this cycle rather than aborting the whole run. See
    // docs/superpowers/specs/2026-09-03-full-coverage-metrics-transition-design.md
    // Decision 3 and `aggregation::merge_full_coverage`'s own doc comment.
    // Plain UTC date, deliberately NOT `queries::london_calendar_day` --
    // see `load_full_coverage_line_stats`'s own doc comment for why this
    // read must match its writers' (schedule-reference, full-coverage-consumer)
    // plain-UTC `service_date` key convention.
    let full_coverage_today = chrono::Utc::now().date_naive();
    let full_coverage = queries::load_full_coverage_line_stats(pool, full_coverage_today)
        .await
        .unwrap_or_else(|err| {
            tracing::error!(error = format!("{err:#}"), "failed to load full_coverage_line_stats; treating every enabled line as Pending this cycle");
            HashMap::new()
        });
    // Windowed full coverage (off by default). In `enforce`, the lines it
    // may change drop out of the legacy whole-day merge above (which never
    // matched: design section 1) and take the window verdict instead; every
    // other line -- and every line in `off`/`shadow` -- merges exactly as
    // before.
    //
    // Only catalogue lines take part in full coverage at all: a custom line
    // is never covered by full-coverage-consumer, so it would read as a
    // "missing" window (and, under `enforce` with `*`, Pending) forever.
    let catalogue_lines = full_coverage_window::full_coverage_lines(&lines, &custom_ids);
    let enforced_lines: std::collections::HashSet<String> = catalogue_lines
        .values()
        .filter(|line| window_settings.enforces(line, full_coverage_enabled_default))
        .map(|line| line.id.clone())
        .collect();
    let legacy_lines: HashMap<String, LineDefinition> = catalogue_lines
        .iter()
        .filter(|(id, _)| !enforced_lines.contains(*id))
        .map(|(id, line)| (id.clone(), line.clone()))
        .collect();
    aggregation::merge_full_coverage(
        &mut reports,
        &legacy_lines,
        &full_coverage,
        defaults,
        full_coverage_enabled_default,
    );
    if window_settings.mode != full_coverage_window::WindowMode::Off {
        let now = chrono::Utc::now();
        // Fails open, like the legacy read above: an api/schema without the
        // window table means no windows, so every verdict is "missing".
        let windows = full_coverage_window::load_full_coverage_windows(pool, now)
            .await
            .unwrap_or_else(|err| {
                tracing::error!(
                    error = format!("{err:#}"),
                    "failed to load full-coverage windows; no window verdicts this cycle"
                );
                HashMap::new()
            });
        let records = full_coverage_window::apply_windows(
            &mut reports,
            &catalogue_lines,
            &windows,
            defaults,
            window_settings,
            full_coverage_enabled_default,
            now,
        );
        if let Err(err) = full_coverage_window::write_verdicts(pool, &records).await {
            tracing::error!(
                error = format!("{err:#}"),
                "failed to record full-coverage window verdicts; will retry next cycle"
            );
        }
    }

    // Batched into `WRITE_CHUNK_SIZE`-sized transactions rather than one
    // autocommitted statement per line -- see `WRITE_CHUNK_SIZE`'s doc
    // comment for the full reasoning.
    let report_list: Vec<&LineStatusReport> = reports.values().collect();
    for chunk in report_list.chunks(WRITE_CHUNK_SIZE) {
        let mut tx = pool.begin().await?;
        for report in chunk.iter().copied() {
            let upcoming = upcoming.get(&report.id).map_or(&[][..], Vec::as_slice);
            queries::write_line_status(&mut tx, report, upcoming).await?;
        }
        tx.commit().await?;
    }

    let current_line_ids: Vec<String> = lines.keys().cloned().collect();
    let removed = queries::prune_removed_lines(pool, &current_line_ids).await?;

    // Per-service dedup pass, folded together with the daily-stats write:
    // `dedup::dedup_new_sample_stats` is STATEFUL (it mutates `dedup_ledger`
    // via `mark_seen`), so it must be called AT MOST ONCE per line per
    // cycle -- calling it twice for the same line would make the second
    // call see everything as already-seen and silently under-report. The
    // gate for whether a line gets a `record_daily_stats` write at all
    // (independent of whether dedup finds anything NEW) is computed once
    // per line via `lines_with_sample_coverage`, not once per status --
    // see that function's doc for why iterating `report.statuses` would
    // double-count.
    let cycle_now = chrono::Utc::now();
    let today = queries::london_calendar_day(cycle_now);
    let half_hour_start = queries::utc_half_hour_start(cycle_now);
    let mut new_services_this_cycle: u64 = 0;
    let mut daily_stats_recorded = 0u64;
    let mut half_hourly_stats_recorded = 0u64;
    // Batched into WRITE_CHUNK_SIZE-sized transactions, same rationale (and
    // caveat re: dedup_ledger mutation ordering) as the write_line_status
    // pass above -- see `WRITE_CHUNK_SIZE`'s doc comment. A separate set of
    // transactions from that pass, not a shared one: different tables,
    // different purpose, no atomicity requirement between the two passes.
    let coverage = lines_with_sample_coverage(&reports, &lines);
    for chunk in coverage.chunks(WRITE_CHUNK_SIZE) {
        let mut tx = pool.begin().await?;
        for &(line_id, line) in chunk {
            let deduped = dedup::dedup_new_sample_stats(
                dedup_ledger,
                line_id,
                today,
                line,
                &samples,
                defaults,
                sample_relevance.status_rule(),
            );
            if let Some(ref stats) = deduped {
                new_services_this_cycle += stats.total as u64;
            }
            // Both calls below are fed the SAME `deduped` value -- this is
            // Decision 2's whole point (see that function's own doc comment
            // and the half_hourly_and_daily_stats_reconcile_for_a_single_line_and_period
            // test in queries.rs): a day's 48 half-hourly rows must sum back to
            // that day's daily row, which only holds if both writes see an
            // identical per-cycle contribution, not two independently
            // computed ones. Sharing the same chunk transaction doesn't
            // change this invariant -- it held (and was verified by that
            // test) back when both calls were separately autocommitted too.
            queries::record_daily_stats(&mut *tx, line_id, today, deduped.as_ref()).await?;
            queries::record_half_hourly_stats(&mut *tx, line_id, half_hour_start, deduped.as_ref())
                .await?;
            daily_stats_recorded += 1;
            half_hourly_stats_recorded += 1;
        }
        tx.commit().await?;
    }
    dedup_ledger.prune_for_day(today);

    // The full-coverage sibling of the dedup/daily-stats pass above. Unlike
    // that pass, this one is fed each status's raw `full_coverage_stats`
    // directly, NOT run through a dedup step -- see
    // `queries::record_daily_coverage_stats`'s own module doc comment for
    // why (no defined per-service dedup analog exists yet for a
    // full-coverage producer).
    //
    // NOT a no-op any more, and this comment used to claim otherwise ("always
    // a no-op today ... `merge_full_coverage` above is always called with an
    // empty signal map"). That stopped being true on 2026-09-21: the Option B
    // consumer shipped as `crates/full-coverage-consumer`, it writes real
    // `full_coverage_line_stats` rows that `load_full_coverage_line_stats`
    // reads above, and `lines/tfw-conwy-valley.toml` sets
    // `full_coverage_enabled = true`, so that line really does flow through
    // `merge_full_coverage` -> here every cycle. Left uncorrected, the stale
    // comment invited exactly one bad conclusion: that
    // `merge_full_coverage_stats`'s severity-overwrite branch could not
    // affect production (it can -- see that function's own doc comment for
    // the demotion bug that reached live traffic through this path).
    // A line enforced by windowed full coverage carries a 60-minute window
    // in `full_coverage_stats`, which these day/half-hour rollups would
    // re-add every cycle -- meaningless; `full_coverage_line_window_stats`
    // is that history instead.
    let coverage_lines = coverage_rollup_lines(&reports, &enforced_lines);
    let mut coverage_stats_recorded = 0u64;
    for chunk in coverage_lines.chunks(WRITE_CHUNK_SIZE) {
        let mut tx = pool.begin().await?;
        for &(line_id, status) in chunk {
            queries::record_daily_coverage_stats(
                &mut *tx,
                line_id,
                today,
                status.full_coverage_stats.as_ref(),
            )
            .await?;
            queries::record_half_hourly_coverage_stats(
                &mut *tx,
                line_id,
                half_hour_start,
                status.full_coverage_stats.as_ref(),
            )
            .await?;
            coverage_stats_recorded += 1;
        }
        tx.commit().await?;
    }

    metrics::gauge!(ds_runtime::metrics::metric_name("aggregator_lines_total"))
        .set(reports.len() as f64);
    metrics::gauge!(ds_runtime::metrics::metric_name(
        "aggregator_incidents_loaded"
    ))
    .set(incidents.len() as f64);
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_deduped_new_services_total"
    ))
    .increment(new_services_this_cycle);
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_daily_stats_recorded_total"
    ))
    .increment(daily_stats_recorded);
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_half_hourly_stats_recorded_total"
    ))
    .increment(half_hourly_stats_recorded);
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_coverage_stats_recorded_total"
    ))
    .increment(coverage_stats_recorded);

    tracing::info!(
        lines = reports.len(),
        incidents = incidents.len(),
        stale_sample_stations_dropped = stale_samples_dropped,
        non_train_rows_excluded = non_train_excluded.total(),
        removed_lines = removed,
        deduped_new_services = new_services_this_cycle,
        daily_stats_recorded = daily_stats_recorded,
        half_hourly_stats_recorded = half_hourly_stats_recorded,
        coverage_stats_recorded = coverage_stats_recorded,
        "aggregation cycle complete"
    );

    Ok(())
}

/// Every data-independent retention prune, in its own pass.
///
/// # Why this is NOT part of `run_cycle`'s `?`-chain
///
/// It used to be, interleaved with the status/stats writes, so ANY earlier
/// failure in the cycle -- a malformed row, a transient write error on one
/// line, a single `write_line_status` panic-free `Err` -- returned early and
/// silently skipped every prune queued behind it. One of those prunes is
/// `trust_event_backlog`'s, whose 1-day window exists to enforce an RDM
/// licensing safeguard (see `Config::trust_event_backlog_retention_days`),
/// and another is `line_status_daily_stats`/`line_status_half_hourly_stats`'
/// LDBWS 1-year deletion ceiling. Retention is a compliance obligation with
/// no data dependency on the aggregation it was sharing a `?`-chain with, so
/// it runs on its own task (`retention_loop`, SVC-06) and logs its own
/// failure -- pruning happens on schedule even during a stretch of failing
/// cycles, and a slow prune no longer delays aggregation either.
///
/// `prune_removed_lines` deliberately stays in `run_cycle`: it needs that
/// cycle's freshly-merged line set, so it genuinely cannot run without a
/// successful load.
///
/// Every argument is a retention knob threaded straight through from
/// `Config` -- same posture (and same `#[allow]`) as
/// `full-coverage-consumer/src/main.rs` and `schedule-ingest/src/main.rs`'s
/// analogous top-level loop functions, which `run_cycle` itself used to
/// carry before this split.
#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "each argument is an independent input from the single caller; a struct would only wrap them; long but linear; splitting it would scatter its shared state across helpers"
)]
async fn run_retention(
    pool: &sqlx::PgPool,
    retention_days: i64,
    daily_stats_retention_days: i64,
    half_hourly_stats_retention_hours: i64,
    trust_event_backlog_retention_days: i64,
    trains_retention_days: i64,
    untracked_trains_retention_days: i64,
    trains_snapshot_guard_max_days: i64,
    ldbws_pinned_boards_max_days: i64,
    schedule_destination_departures_retention_days: i64,
    schedule_derived_products_retention_days: i64,
    schedule_line_population_retention_days: i64,
    full_coverage_line_stats_retention_days: i64,
    archiver: Option<&archive::Archiver>,
) {
    let pruned = retention_step("history", queries::prune_history(pool, retention_days)).await;
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_history_rows_pruned_total"
    ))
    .increment(pruned);

    // Loud, unmissable, per-cycle (not "first cycle only") retention
    // safeguard for trust_event_backlog -- see
    // Config::trust_event_backlog_retention_days's own doc comment and
    // docs/superpowers/plans/2026-09-05-trust-event-backlog-plan.md's own
    // "Scope decision: retention tier and the licensing safeguard"
    // section. Checked every cycle, not gated behind a "first cycle only"
    // flag, so it reappears in logs on every restart too, not just the
    // very first one -- cheap, and survives log rotation.
    if trust_event_backlog_retention_days > 1 {
        tracing::warn!(
            configured_days = trust_event_backlog_retention_days,
            "trust_event_backlog retention is configured above the safe 1-day default -- \
             a human must have already confirmed TRUST's real Train Movements licence terms \
             directly with RDM before this value was set; see \
             docs/superpowers/plans/2026-09-05-trust-event-backlog-plan.md's own \
             \"Scope decision: retention tier and the licensing safeguard\" section"
        );
    }
    let trust_event_backlog_pruned = retention_step(
        "trust_event_backlog",
        queries::prune_trust_event_backlog(pool, trust_event_backlog_retention_days),
    )
    .await;
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_trust_event_backlog_rows_pruned_total"
    ))
    .increment(trust_event_backlog_pruned);

    // Two-tier retention: a train with at least one train_subscriptions
    // row keeps trains_retention_days (30 by default), an untracked train
    // (no subscription at all) is pruned on the shorter
    // untracked_trains_retention_days (14 by default) instead -- see
    // Config::untracked_trains_retention_days's own doc comment and
    // queries::prune_trains's doc comment for the two-tier query
    // structure.
    //
    // With `trains` opted into the cold archive, the same two tiers are
    // archived to object storage batch by batch before each delete; see
    // archive::archive_and_prune_trains. An upload failure there is logged
    // and counted rather than returned. Like every step here it has its own
    // error scope: a database error in it skips no other prune, and no
    // other prune's error skips it.
    report_trains_snapshot_guard(pool, trains_retention_days, trains_snapshot_guard_max_days).await;
    report_pinned_train_gaps(
        pool,
        trains_retention_days.max(schedule_derived_products_retention_days),
        schedule_derived_products_retention_days,
        trains_retention_days,
        trains_snapshot_guard_max_days,
    )
    .await;
    report_bound_legs_without_train(pool, trains_snapshot_guard_max_days).await;
    let trains_pruned = match archiver.filter(|a| a.archives("trains")) {
        Some(archiver) => {
            retention_step("trains", async {
                let result = archive::archive_and_prune_trains(
                    pool,
                    archiver,
                    trains_retention_days,
                    untracked_trains_retention_days,
                    trains_snapshot_guard_max_days,
                    archive::ARCHIVE_TRAINS_BATCH,
                )
                .await;
                // aggregator_archive_last_success_timestamp_seconds, read by
                // the chart's DistantSignalArchiveStale: a cycle succeeds
                // when it neither errored nor failed an upload (a run with
                // nothing due yet is a success).
                ds_runtime::metrics::record_cycle(
                    ARCHIVE_METRICS_SERVICE,
                    ARCHIVE_TRAINS_CYCLE,
                    result.as_ref().is_ok_and(|o| !o.upload_failed),
                );
                let outcome = result?;
                tracing::info!(
                    pruned = outcome.pruned,
                    objects_written = outcome.objects_written,
                    archived_rows = ?outcome.archived_rows,
                    upload_failed = outcome.upload_failed,
                    "trains archive-then-prune complete"
                );
                Ok(outcome.pruned)
            })
            .await
        }
        None => {
            retention_step(
                "trains",
                queries::prune_trains(
                    pool,
                    trains_retention_days,
                    untracked_trains_retention_days,
                    trains_snapshot_guard_max_days,
                ),
            )
            .await
        }
    };
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_trains_rows_pruned_total"
    ))
    .increment(trains_pruned);

    // The CIF-derived destination-search table -- the one published product
    // in this repo that genuinely accrues (~377,000 rows per service date,
    // one row per departure) rather than wholesale-replacing a bounded key
    // space. See queries::prune_schedule_destination_departures' own doc
    // comment.
    let schedule_destination_departures_pruned = retention_step(
        "schedule_destination_departures",
        queries::prune_schedule_destination_departures(
            pool,
            schedule_destination_departures_retention_days,
            trains_snapshot_guard_max_days,
        ),
    )
    .await;
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_schedule_destination_departures_rows_pruned_total"
    ))
    .increment(schedule_destination_departures_pruned);

    // The other three CIF-derived published products, which had NO pruning job
    // anywhere in this repo until 2026-09-25. All three grow by a new
    // `service_date` per delivery, forever -- the "bounded key space, trivial
    // steady-state size" reasoning that justified skipping them (quoted in the
    // comment directly above, which called its own table "the one published
    // product in this repo that genuinely accrues") bounded the `crs`/`line_id`
    // dimension and not the date one. See
    // Config::schedule_derived_products_retention_days and each prune
    // function's own doc comment.
    let schedule_calling_points_full_pruned = retention_step(
        "schedule_calling_points_full",
        queries::prune_schedule_calling_points_full(
            pool,
            schedule_derived_products_retention_days,
            trains_snapshot_guard_max_days,
        ),
    )
    .await;
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_schedule_calling_points_full_rows_pruned_total"
    ))
    .increment(schedule_calling_points_full_pruned);

    // Kept as long as a tracked `trains` row (and never shorter than the
    // other schedule products): a tracked bus's page keeps its label for as
    // long as the page exists. ~30k narrow rows a day, so 30 days is small.
    let schedule_services_pruned = retention_step(
        "schedule_services",
        queries::prune_schedule_services(
            pool,
            trains_retention_days.max(schedule_derived_products_retention_days),
            trains_snapshot_guard_max_days,
        ),
    )
    .await;
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_schedule_services_rows_pruned_total"
    ))
    .increment(schedule_services_pruned);

    let schedule_turnarounds_pruned = retention_step(
        "schedule_turnarounds",
        queries::prune_schedule_turnarounds(
            pool,
            schedule_derived_products_retention_days,
            trains_snapshot_guard_max_days,
        ),
    )
    .await;
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_schedule_turnarounds_rows_pruned_total"
    ))
    .increment(schedule_turnarounds_pruned);

    let schedule_associations_pruned = retention_step(
        "schedule_associations",
        queries::prune_schedule_associations(
            pool,
            schedule_derived_products_retention_days,
            trains_snapshot_guard_max_days,
        ),
    )
    .await;
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_schedule_associations_rows_pruned_total"
    ))
    .increment(schedule_associations_pruned);

    // The Darwin Push Port tables (DS-152), a fixed 14 days past their
    // service date (`queries::DARWIN_RETENTION_DAYS`).
    for (task, pruned) in [
        (
            "darwin_calls",
            retention_step(
                "darwin_calls",
                queries::prune_darwin_calls(pool, trains_snapshot_guard_max_days),
            )
            .await,
        ),
        (
            "darwin_services",
            retention_step(
                "darwin_services",
                queries::prune_darwin_services(pool, trains_snapshot_guard_max_days),
            )
            .await,
        ),
        (
            "darwin_associations",
            retention_step(
                "darwin_associations",
                queries::prune_darwin_associations(pool, trains_snapshot_guard_max_days),
            )
            .await,
        ),
    ] {
        metrics::counter!(
            ds_runtime::metrics::metric_name("aggregator_darwin_rows_pruned_total"),
            "table" => task
        )
        .increment(pruned);
    }

    let tracked_stop_boards_pruned = retention_step(
        "tracked_stop_boards",
        queries::prune_tracked_stop_boards(
            pool,
            trains_snapshot_guard_max_days,
            ldbws_pinned_boards_max_days,
        ),
    )
    .await;
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_tracked_stop_boards_rows_pruned_total"
    ))
    .increment(tracked_stop_boards_pruned);

    let tracked_stop_arrival_boards_pruned = retention_step(
        "tracked_stop_arrival_boards",
        queries::prune_tracked_stop_arrival_boards(
            pool,
            trains_snapshot_guard_max_days,
            ldbws_pinned_boards_max_days,
        ),
    )
    .await;
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_tracked_stop_arrival_boards_rows_pruned_total"
    ))
    .increment(tracked_stop_arrival_boards_pruned);

    let schedule_network_departures_pruned = retention_step(
        "schedule_network_departures",
        queries::prune_schedule_network_departures(pool, schedule_derived_products_retention_days),
    )
    .await;
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_schedule_network_departures_rows_pruned_total"
    ))
    .increment(schedule_network_departures_pruned);

    let schedule_line_population_pruned = retention_step(
        "schedule_line_population",
        queries::prune_schedule_line_population(pool, schedule_line_population_retention_days),
    )
    .await;
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_schedule_line_population_rows_pruned_total"
    ))
    .increment(schedule_line_population_pruned);

    let line_train_summaries_pruned = retention_step(
        "line_train_summaries",
        queries::prune_line_train_summaries(pool, schedule_line_population_retention_days),
    )
    .await;
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_line_train_summaries_rows_pruned_total"
    ))
    .increment(line_train_summaries_pruned);

    let daily_stats_pruned = retention_step(
        "daily_stats",
        queries::prune_daily_stats(pool, daily_stats_retention_days),
    )
    .await;
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_daily_stats_pruned_total"
    ))
    .increment(daily_stats_pruned);
    let half_hourly_stats_pruned = retention_step(
        "half_hourly_stats",
        queries::prune_half_hourly_stats(pool, half_hourly_stats_retention_hours),
    )
    .await;
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_half_hourly_stats_pruned_total"
    ))
    .increment(half_hourly_stats_pruned);

    let daily_coverage_stats_pruned = retention_step(
        "daily_coverage_stats",
        queries::prune_daily_coverage_stats(pool, daily_stats_retention_days),
    )
    .await;
    let half_hourly_coverage_stats_pruned = retention_step(
        "half_hourly_coverage_stats",
        queries::prune_half_hourly_coverage_stats(pool, half_hourly_stats_retention_hours),
    )
    .await;
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_coverage_stats_pruned_total"
    ))
    .increment(daily_coverage_stats_pruned + half_hourly_coverage_stats_pruned);

    // Per-(line, rail day) full-coverage results, kept since 2026-09-27 so
    // a day can be audited; see Config::full_coverage_line_stats_retention_days.
    let full_coverage_line_stats_pruned = retention_step(
        "full_coverage_line_stats",
        queries::prune_full_coverage_line_stats(pool, full_coverage_line_stats_retention_days),
    )
    .await;
    metrics::counter!(ds_runtime::metrics::metric_name(
        "aggregator_full_coverage_line_stats_pruned_total"
    ))
    .increment(full_coverage_line_stats_pruned);

    tracing::info!(
        pruned_history_rows = pruned,
        full_coverage_line_stats_pruned = full_coverage_line_stats_pruned,
        trust_event_backlog_pruned = trust_event_backlog_pruned,
        trains_pruned = trains_pruned,
        schedule_destination_departures_pruned = schedule_destination_departures_pruned,
        daily_stats_pruned = daily_stats_pruned,
        half_hourly_stats_pruned = half_hourly_stats_pruned,
        daily_coverage_stats_pruned = daily_coverage_stats_pruned,
        half_hourly_coverage_stats_pruned = half_hourly_coverage_stats_pruned,
        "retention pruning complete (a failed step counts 0; see its own error log)"
    );
}

/// The `service` and `cycle` of the cold archive's cycle metrics
/// (`ds_runtime::metrics::register_cycle`):
/// `aggregator_archive_cycles_total{cycle="trains",result}` and
/// `aggregator_archive_last_success_timestamp_seconds{cycle="trains"}`.
const ARCHIVE_METRICS_SERVICE: &str = "aggregator_archive";
const ARCHIVE_TRAINS_CYCLE: &str = "trains";

/// Every `task` label of `aggregator_retention_errors_total`, registered at
/// 0 at startup so a first failure shows up in a plain `increase()`.
const RETENTION_TASKS: &[&str] = &[
    "history",
    "trust_event_backlog",
    "trains",
    "schedule_destination_departures",
    "schedule_calling_points_full",
    "schedule_services",
    "schedule_turnarounds",
    "schedule_associations",
    "darwin_calls",
    "darwin_services",
    "darwin_associations",
    "tracked_stop_boards",
    "tracked_stop_arrival_boards",
    "schedule_network_departures",
    "schedule_line_population",
    "line_train_summaries",
    "daily_stats",
    "half_hourly_stats",
    "daily_coverage_stats",
    "half_hourly_coverage_stats",
    "full_coverage_line_stats",
    "full_coverage_window_stats",
];

fn register_retention_metrics() {
    for task in RETENTION_TASKS {
        metrics::counter!(
            ds_runtime::metrics::metric_name("aggregator_retention_errors_total"),
            "task" => *task
        )
        .increment(0);
    }
}

/// Runs one retention step in its own error scope: an error is logged and
/// counted in `aggregator_retention_errors_total{task}`, and reads as 0
/// rows pruned, so the next step still runs. A failed step retries on the
/// next retention interval.
async fn retention_step(
    task: &'static str,
    step: impl Future<Output = anyhow::Result<u64>>,
) -> u64 {
    debug_assert!(RETENTION_TASKS.contains(&task), "unregistered task {task}");
    match step.await {
        Ok(n) => n,
        Err(err) => {
            tracing::error!(
                error = format!("{err:#}"),
                task,
                "retention step failed; the other steps still run, and this one retries next interval"
            );
            metrics::counter!(
                ds_runtime::metrics::metric_name("aggregator_retention_errors_total"),
                "task" => task
            )
            .increment(1);
            0
        }
    }
}

/// Selects the `(line_id, &LineDefinition)` pairs that qualify for a
/// `queries::record_daily_stats` write this cycle: a line qualifies when its
/// `LineStatusReport` carries raw `sample_stats` this cycle, i.e. it had ANY
/// raw live coverage, independent of whether dedup later finds anything NEW
/// to contribute (that's `sample_cycles`'s signal -- see
/// `queries::record_daily_stats`'s doc).
///
/// Every status on a report carries an identical `Option<SampleStats>` clone
/// when `Some` (`aggregation.rs`'s Layer 2 and `infer_from_samples` both set
/// it this way), so checking only `report.statuses.first()` is correct and
/// sufficient -- iterating all of `report.statuses` here would call
/// `record_daily_stats` (and, worse, the stateful `dedup_new_sample_stats`)
/// once per status rather than once per line, silently double- (or
/// N-) counting any line with more than one concurrent incident. Pure and
/// synchronous so it's separately testable without a `PgPool`.
fn lines_with_sample_coverage<'a>(
    reports: &HashMap<String, LineStatusReport>,
    lines: &'a HashMap<String, LineDefinition>,
) -> Vec<(&'a str, &'a LineDefinition)> {
    reports
        .values()
        .filter(|report| {
            report
                .statuses
                .first()
                .and_then(|s| s.sample_stats.as_ref())
                .is_some()
        })
        .filter_map(|report| lines.get_key_value(report.id.as_str()))
        .map(|(id, line)| (id.as_str(), line))
        .collect()
}

/// Decision 4 scaffolding: the full-coverage analog of
/// `lines_with_sample_coverage`, selecting which lines qualify for a
/// `record_daily_coverage_stats`/`record_half_hourly_coverage_stats`
/// write this cycle. Same "check only `report.statuses.first()`" pattern
/// and the same reasoning: `merge_full_coverage_stats`
/// (`crates/aggregator/src/aggregation.rs`) sets an identical
/// `full_coverage_stats` clone on every status of a report it touches, so
/// checking the first status is correct and sufficient, and avoids
/// double-counting a line with more than one concurrent status. Returns
/// the line id paired with that first status (not the `LineDefinition`
/// the sample-coverage sibling returns) -- the write path below needs the
/// status's `full_coverage_stats` value itself, not anything from the
/// line's own TOML definition. Always empty in production today, since
/// `merge_full_coverage`'s only call site passes an empty signal map.
fn lines_with_full_coverage(
    reports: &HashMap<String, LineStatusReport>,
) -> Vec<(&str, &LineStatus)> {
    reports
        .values()
        .filter_map(|report| {
            report
                .statuses
                .first()
                .filter(|s| s.full_coverage_stats.is_some())
                .map(|status| (report.id.as_str(), status))
        })
        .collect()
}

/// [`lines_with_full_coverage`], less the lines windowed full coverage
/// enforces (their `full_coverage_stats` is a 60-minute window, which the
/// day/half-hour coverage rollups must not re-add every cycle).
fn coverage_rollup_lines<'a>(
    reports: &'a HashMap<String, LineStatusReport>,
    enforced_lines: &std::collections::HashSet<String>,
) -> Vec<(&'a str, &'a LineStatus)> {
    lines_with_full_coverage(reports)
        .into_iter()
        .filter(|(line_id, _)| !enforced_lines.contains(*line_id))
        .collect()
}

#[cfg(test)]
mod tests {
    use common::{
        DataQuality, LineStatus, SampleAvailability, SampleStats, Severity, ValidityPeriod,
    };
    use std::collections::HashSet;

    use super::*;

    /// A failing retention step reads as 0 rows and is counted under its
    /// own `task`; a passing one returns its count and counts nothing. So
    /// the next step still runs (the caller never sees an `Err`).
    #[test]
    fn a_failed_retention_step_is_counted_and_does_not_propagate() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let (failed, passed) = metrics::with_local_recorder(&recorder, || {
            register_retention_metrics();
            rt.block_on(async {
                let failed = retention_step("history", async {
                    Err(anyhow::anyhow!("relation does not exist"))
                })
                .await;
                let passed = retention_step("trains", async { Ok(7) }).await;
                (failed, passed)
            })
        });
        assert_eq!((failed, passed), (0, 7));
        let text = handle.render();
        assert!(
            text.contains(r#"distant_signal_aggregator_retention_errors_total{task="history"} 1"#),
            "{text}"
        );
        assert!(
            text.contains(r#"distant_signal_aggregator_retention_errors_total{task="trains"} 0"#),
            "{text}"
        );
    }

    #[tokio::test]
    async fn cycle_interval_defaults_to_delay_not_burst_on_a_missed_tick() {
        let interval = cycle_interval(Duration::from_secs(60));
        assert_eq!(
            interval.missed_tick_behavior(),
            tokio::time::MissedTickBehavior::Delay,
            "a slow or failing cycle must not burst-fire every missed tick back-to-back"
        );
    }

    fn line_def(id: &str) -> LineDefinition {
        LineDefinition {
            opens: None,
            id: id.to_string(),
            name: id.to_string(),
            mode: "tube".to_string(),
            category: "tube".to_string(),
            operators: vec![],
            stations: vec![],
            sample_stations: vec![],
            match_keywords: vec![],
            excluded_keywords: vec![],
            severity_overrides: HashMap::default(),
            destination_crs_filter: vec![],
            headcode_prefixes: vec![],
            full_coverage_enabled: false,
            pass_through: Vec::new(),
            crs_aliases: std::collections::BTreeMap::new(),
            trunk_for: Vec::new(),
        }
    }

    fn status_with_stats(stats: Option<SampleStats>) -> LineStatus {
        LineStatus {
            severity: Severity::GoodService,
            reason: "Good Service".to_string(),
            validity: ValidityPeriod {
                from_date: chrono::Utc::now(),
                to_date: None,
                is_now: true,
            },
            disruption: None,
            data_quality: DataQuality::default(),
            sample_stats: stats,
            sample_availability: SampleAvailability::NoCoverage,
            full_coverage_stats: None,
            full_coverage_availability: common::FullCoverageAvailability::NotEnabled,
        }
    }

    fn status_with_full_coverage_stats(stats: Option<SampleStats>) -> LineStatus {
        LineStatus {
            severity: Severity::GoodService,
            reason: "Good Service".to_string(),
            validity: ValidityPeriod {
                from_date: chrono::Utc::now(),
                to_date: None,
                is_now: true,
            },
            disruption: None,
            data_quality: DataQuality::default(),
            sample_stats: None,
            sample_availability: SampleAvailability::NoCoverage,
            full_coverage_availability: match &stats {
                Some(s) => common::FullCoverageAvailability::Available(s.clone()),
                None => common::FullCoverageAvailability::NotEnabled,
            },
            full_coverage_stats: stats,
        }
    }

    fn sample_stats() -> SampleStats {
        SampleStats {
            total: 10,
            delayed: 2,
            cancelled: 1,
            skipped: 0,
            avg_delay_minutes: 3.5,
        }
    }

    #[test]
    fn counts_a_line_with_two_concurrent_incidents_exactly_once() {
        let lines: HashMap<String, LineDefinition> =
            [("central".to_string(), line_def("central"))].into();
        let reports: HashMap<String, LineStatusReport> = [(
            "central".to_string(),
            LineStatusReport {
                id: "central".to_string(),
                name: "Central".to_string(),
                mode_name: "tube".to_string(),
                operators: vec![],
                // Two concurrent incidents on the same line -- both carry
                // the identical `Some(SampleStats)` clone, matching how
                // aggregation.rs actually populates multi-status reports.
                statuses: vec![
                    status_with_stats(Some(sample_stats())),
                    status_with_stats(Some(sample_stats())),
                ],
            },
        )]
        .into();

        let selected = lines_with_sample_coverage(&reports, &lines);

        assert_eq!(
            selected.len(),
            1,
            "expected exactly one entry per line regardless of status count"
        );
        assert_eq!(selected[0].0, "central");
    }

    #[test]
    fn excludes_a_line_with_no_sample_stats_on_any_status() {
        let lines: HashMap<String, LineDefinition> =
            [("victoria".to_string(), line_def("victoria"))].into();
        let reports: HashMap<String, LineStatusReport> = [(
            "victoria".to_string(),
            LineStatusReport {
                id: "victoria".to_string(),
                name: "Victoria".to_string(),
                mode_name: "tube".to_string(),
                operators: vec![],
                statuses: vec![status_with_stats(None), status_with_stats(None)],
            },
        )]
        .into();

        let selected = lines_with_sample_coverage(&reports, &lines);

        assert!(selected.is_empty());
    }

    #[test]
    fn skips_a_report_with_no_matching_line_definition_without_panicking() {
        // Report present but its line_id isn't in `lines` -- shouldn't panic,
        // should just be silently skipped (defensive; reports are normally
        // derived from lines).
        let lines: HashMap<String, LineDefinition> = HashMap::new();
        let reports: HashMap<String, LineStatusReport> = [(
            "jubilee".to_string(),
            LineStatusReport {
                id: "jubilee".to_string(),
                name: "Jubilee".to_string(),
                mode_name: "tube".to_string(),
                operators: vec![],
                statuses: vec![status_with_stats(Some(sample_stats()))],
            },
        )]
        .into();

        let selected = lines_with_sample_coverage(&reports, &lines);

        assert!(selected.is_empty());
    }

    #[test]
    fn handles_empty_reports_without_panicking() {
        let lines: HashMap<String, LineDefinition> =
            [("bakerloo".to_string(), line_def("bakerloo"))].into();
        let reports: HashMap<String, LineStatusReport> = HashMap::new();

        let selected = lines_with_sample_coverage(&reports, &lines);

        assert!(selected.is_empty());
    }

    // --- lines_with_full_coverage (Decision 4 scaffolding) ---

    #[test]
    fn lines_with_full_coverage_counts_a_line_with_two_concurrent_statuses_exactly_once() {
        let reports: HashMap<String, LineStatusReport> = [(
            "central".to_string(),
            LineStatusReport {
                id: "central".to_string(),
                name: "Central".to_string(),
                mode_name: "tube".to_string(),
                operators: vec![],
                statuses: vec![
                    status_with_full_coverage_stats(Some(sample_stats())),
                    status_with_full_coverage_stats(Some(sample_stats())),
                ],
            },
        )]
        .into();

        let selected = lines_with_full_coverage(&reports);

        assert_eq!(
            selected.len(),
            1,
            "expected exactly one entry per line regardless of status count"
        );
        assert_eq!(selected[0].0, "central");
    }

    #[test]
    fn lines_with_full_coverage_excludes_a_line_with_no_full_coverage_stats_on_any_status() {
        let reports: HashMap<String, LineStatusReport> = [(
            "victoria".to_string(),
            LineStatusReport {
                id: "victoria".to_string(),
                name: "Victoria".to_string(),
                mode_name: "tube".to_string(),
                operators: vec![],
                statuses: vec![
                    status_with_full_coverage_stats(None),
                    status_with_full_coverage_stats(None),
                ],
            },
        )]
        .into();

        let selected = lines_with_full_coverage(&reports);

        assert!(selected.is_empty());
    }

    #[test]
    fn lines_with_full_coverage_is_independent_of_sample_stats_presence() {
        // A line can have real sample_stats but no full_coverage_stats (the
        // overwhelming majority case today) -- must not be selected.
        let reports: HashMap<String, LineStatusReport> = [(
            "jubilee".to_string(),
            LineStatusReport {
                id: "jubilee".to_string(),
                name: "Jubilee".to_string(),
                mode_name: "tube".to_string(),
                operators: vec![],
                statuses: vec![status_with_stats(Some(sample_stats()))],
            },
        )]
        .into();

        let selected = lines_with_full_coverage(&reports);

        assert!(selected.is_empty());
    }

    #[test]
    fn coverage_rollups_skip_the_lines_windowed_full_coverage_enforces() {
        let reports: HashMap<String, LineStatusReport> = ["central", "victoria"]
            .iter()
            .map(|id| {
                (
                    (*id).to_string(),
                    LineStatusReport {
                        id: (*id).to_string(),
                        name: (*id).to_string(),
                        mode_name: "tube".to_string(),
                        operators: vec![],
                        statuses: vec![status_with_full_coverage_stats(Some(sample_stats()))],
                    },
                )
            })
            .collect();
        assert_eq!(
            coverage_rollup_lines(&reports, &HashSet::default()).len(),
            2
        );
        let enforced = ["central".to_string()].into_iter().collect();
        let selected = coverage_rollup_lines(&reports, &enforced);
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].0, "victoria");
    }
}
