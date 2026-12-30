//! `enricher`: extracts structured resolution status, category, and
//! per-period schedule window/date-range facts from Knowledgebase incident
//! text via an OpenAI-compatible LLM endpoint. See
//! docs/superpowers/specs/2026-08-20-incident-nlp-extraction-design.md and
//! docs/superpowers/specs/2026-08-21-multi-period-extraction-design.md.

#[cfg(test)]
mod alloc_meter;
mod auth;
mod batch;
mod category;
mod category_backfill;
mod cause;
mod cause_refill;
mod checks;
mod churn;
mod combine;
mod config;
// The model-eval harness. Its runners are `#[ignore]`d tests; the only
// part a release build uses is `enricher eval` (`eval::cli`), the in-cluster
// entry point. Much of the module serves only those tests.
#[cfg_attr(
    not(test),
    allow(
        dead_code,
        reason = "the harness's test runners use what `enricher eval` doesn't"
    )
)]
mod eval;
mod latency;
mod llm;
mod profile;
mod queries;
#[cfg(test)]
mod replay_eval;
mod retry_backoff;
mod stream;
mod sweep;
#[cfg(test)]
mod test_db;
mod text_delta;
mod validate;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use clap::Parser;
use config::Config;
use llm::LlmClient;
use retry_backoff::RetryBackoff;
use sqlx::PgPool;

/// Bare (unprefixed) name of the LLM-call duration histogram, shared by the
/// `install_with_buckets` bucket override in `main` and the `histogram!`
/// call in `record_llm_call_metrics`. Both must name the *same* metric --
/// the override is matched by exact name, so two independently hand-written
/// copies of this string could silently desync, leaving the histogram on
/// the module-wide default buckets with nothing to flag it.
const LLM_DURATION_METRIC: &str = "enricher_llm_call_duration_seconds";

/// The Postgres pool size when `DATABASE_MAX_CONNECTIONS` is unset.
const DB_POOL_SIZE: u32 = 5;

/// What `--print-config-defaults` prints (`ds_runtime::service_args`).
fn config_defaults() -> ds_runtime::service_args::ConfigDefaults {
    ds_runtime::service_args::ConfigDefaults::for_config::<Config>("enricher")
        .postgres_pool(DB_POOL_SIZE)
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    ds_runtime::service_args::exit_if_print_config_defaults(config_defaults);
    // `enricher eval ...`: the one-off model comparison (`eval::cli`,
    // docs/enricher-model-eval.md, "In-cluster run"). Never reached by the
    // service, whose container passes no arguments.
    match std::env::args_os().nth(1) {
        Some(arg) if arg == "eval" => return eval::cli::main().await,
        // `enricher normalise-categories ...`: the one-off backfill of
        // categories stored before the fixed set (`category_backfill`,
        // docs/enricher-category-backfill.md).
        Some(arg) if arg == "normalise-categories" => return category_backfill::main().await,
        // `enricher refill-causes ...`: rereads the stated cause of stored
        // incidents (`cause_refill`, docs/enricher-causes.md).
        Some(arg) if arg == "refill-causes" => return cause_refill::main().await,
        _ => {}
    }
    ds_runtime::logging::exit_code(run().await)
}

#[expect(
    clippy::too_many_lines,
    reason = "long but linear; splitting it would scatter its shared state across helpers"
)]
async fn run() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();

    ds_runtime::logging::init("enricher");
    // Before any batch work: the batch path's freed peaks go back to the
    // kernel (`ds_runtime::heap`).
    ds_runtime::heap::pin_mmap_threshold();

    let config = Config::parse();
    // `LLM_PROVIDER` with its defaults (`anthropic` fills in the base URL
    // and model) and every cross-setting check.
    let resolved = config.resolved_llm()?;
    let batch_settings = config.batch.settings();
    // The profile (`profile.rs`): generation settings for this provider and
    // model, env overrides on top, a known-rejected sampling parameter
    // refused here; then its prompts.
    let active = profile::resolve(
        resolved.provider,
        &resolved.model,
        config.generation.llm_profile.as_deref(),
        config::profile_overrides(
            &config.generation,
            &config.provider,
            config.anthropic.llm_thinking.as_deref(),
        )?,
    )?;
    // `LLM_ADVERSARIAL_MODEL`: the adversarial calls' own model and
    // profile (unset: the primary's), refused here when it is another
    // provider's. Their prompts come from their own profile.
    let adversarial = config
        .generation
        .adversarial(resolved.provider, &resolved.model)?;
    let prompts = config::load_prompts(
        config.generation.llm_prompts_dir.as_deref(),
        active.profile,
        adversarial.as_ref(),
    )?;
    if config.metrics_enabled {
        let buckets = llm_duration_buckets(config.llm_request_timeout_secs);
        ds_runtime::metrics::install_with_buckets(
            config.metrics_port,
            &[
                (
                    &ds_runtime::metrics::metric_name(LLM_DURATION_METRIC),
                    &buckets,
                ),
                (
                    &ds_runtime::metrics::metric_name(latency::METRIC),
                    &latency::BUCKETS,
                ),
            ],
        )?;
        // Token counters at 0 and the model info series, for the
        // cost-estimate query (docs/enricher-openai.md, "Cost").
        llm::register_usage_metrics(&resolved.model, &resolved.base_url, active.profile);
        if let Some(settings) = &batch_settings {
            batch::register_metrics(match resolved.provider {
                llm::ProviderKind::Openai => "openai",
                llm::ProviderKind::Anthropic => "anthropic",
            });
            if settings.defers_stream() {
                register_deferred_metrics();
            }
        }
        // The output checks run on every model, in every mode.
        register_check_metrics();
        ds_store::pool::register_metrics();
    }
    tracing::info!(
        provider = ?resolved.provider,
        model = %resolved.model,
        profile = active.profile,
        generation = ?active.generation,
        prompt_version = %prompts.version,
        prompt_sources = ?prompts.sources,
        sweep_mode = ?config.batch.llm_sweep_mode,
        "LLM provider configured"
    );
    if let Some(adversarial) = &adversarial {
        tracing::info!(
            model = %adversarial.model,
            profile = adversarial.active.profile,
            generation = ?adversarial.active.generation,
            "adversarial calls on their own model (LLM_ADVERSARIAL_MODEL)"
        );
    }

    // The LLM credential, validated before anything else connects: a
    // workload identity mode with a missing ID or an unmounted token file
    // fails the pod at startup (after the metrics recorder, so its counters
    // register).
    let llm_auth = config.llm_auth.auth(config.llm_api_key.as_ref())?;
    if llm_auth.is_federated() {
        tracing::info!(auth = ?config.llm_auth.llm_auth, "LLM workload identity federation on");
    }

    let (ready, progress) = health_http::spawn_worker(&config.health);
    // INF-5: wait for Postgres and Redis (Postgres in crash recovery, Redis
    // still loading its AOF after a node reboot) instead of exiting into
    // CrashLoopBackOff. `/healthz` stays 503 until all three steps below
    // are done; `/livez` stays 200 while they retry.
    // application_name, statement/idle-in-transaction timeouts and a short
    // acquire_timeout; see `ds_runtime::pg`. ds_store's wrapper adds the
    // db_pool_* metrics.
    let pool = ds_store::pool::PoolSettings::from_env("distant-signal-enricher", DB_POOL_SIZE)?
        .connect_until_ready(config.database_url.expose(), Some(&progress))
        .await?;
    // The schema gate (spec §12.2): no loop and no readiness until the
    // schema and grants this build needs are there; exits after 15 minutes.
    ds_store::schema::wait_for_schema(&pool, ds_store::schema::DbRole::Enricher, Some(&progress))
        .await?;

    let redis_url = ds_runtime::redis_auth::redis_url_with_credentials(
        config.redis_url.expose(),
        config.redis_username.as_deref(),
        config.redis_password.as_ref(),
    )?;
    let redis_client = redis::Client::open(redis_url.expose())?;
    // Bounded connections (`ds_runtime::redis_conn`): no redis-rs-internal
    // retries (minutes, unlogged, with the defaults), a connect timeout and a
    // per-command response timeout. A Redis outage later on fails
    // `read_one` within seconds, and the loop below logs, backs off and
    // retries -- beating progress every iteration.
    let mut redis = ds_runtime::redis_conn::connect_until_ready(
        "Redis",
        &redis_client,
        ds_runtime::startup::CONNECT_BACKOFF,
        Some(&progress),
    )
    .await;
    ds_runtime::startup::retry_until_ready(
        "Redis consumer group",
        ds_runtime::startup::CONNECT_BACKOFF,
        Some(&progress),
        || {
            let mut conn = redis.clone();
            async move { stream::ensure_group(&mut conn).await }
        },
    )
    .await;
    // How far the loops have got, for `stream::recreate_group`: starts at
    // the group's position, then tracks every entry handed out and acked.
    let group_cursor =
        stream::SharedCursor::seeded(stream::group_last_delivered_id(&mut redis).await.as_deref());
    metrics::counter!(ds_runtime::metrics::metric_name(
        stream::GROUP_RESTORED_METRIC
    ))
    .increment(0);
    ready.store(true, std::sync::atomic::Ordering::Relaxed);

    // `config.llm_model` is the ONLY thing ever sent to the endpoint as the
    // literal `model` field of a chat-completion request. `model_version`
    // below is a deliberately DIFFERENT string -- what's written to and
    // compared against the `extraction_model_version` column -- so that
    // bumping the prompt/schema version (this multi-period redesign) forces
    // re-extraction via the sweep's existing mismatch check WITHOUT asking
    // the configured endpoint to serve a model name it doesn't have. See
    // docs/superpowers/specs/2026-08-21-multi-period-extraction-design.md, §5.
    let mut llm = LlmClient::new(
        resolved.base_url.clone(),
        None,
        resolved.model.clone(),
        Duration::from_secs(config.llm_request_timeout_secs),
    )
    // `LLM_AUTH`: in the default `api-key` mode this is `LLM_API_KEY`, mapped
    // exactly as before.
    .with_auth(llm_auth)
    // Every provider-policy knob defaults to "off" (see `ProviderPolicy`).
    .with_provider_policy(config.provider.policy());
    if resolved.provider == llm::ProviderKind::Anthropic {
        llm = llm.with_anthropic(config.anthropic.settings());
    }
    // The profile's settings and prompts, last (they override the above).
    let llm = llm
        .with_profile(&active)
        .with_prompts(prompts)
        .with_adversarial(adversarial.as_ref());
    if config.metrics_enabled {
        llm::register_call_model_info(&llm);
    }
    // Caching silently does nothing below a model's minimum prefix; each
    // call against the model it is sent to.
    if resolved.provider == llm::ProviderKind::Anthropic
        && config.anthropic.llm_prompt_cache != llm::anthropic::PromptCache::Off
    {
        for (call, model, tokens, minimum) in llm::cache_minimum_shortfalls(&llm) {
            tracing::warn!(
                call = call.label(),
                model,
                minimum,
                prompt_tokens = tokens,
                "a system prompt is below its model's cache minimum; prompt caching won't apply to this call"
            );
        }
    }
    // `<model>@periods-v2`, plus the adversarial model when it is another
    // one, plus the prompt version when the prompts are overridden (a
    // model or prompt change re-extracts).
    let model_version =
        profile::model_version(&resolved.model, llm.adversarial_model(), llm.prompts());
    let enricher = Arc::new(Enricher {
        pool,
        llm,
        model_version,
        mismatch_tracker: MismatchTracker::default(),
        retry_backoff: RetryBackoff::default(),
        in_flight: InFlight::default(),
        carry_forward_noops: config.carry_forward_semantic_noops,
        batch: batch_settings,
        sweep_concurrency: sweep_concurrency(config.provider.llm_max_in_flight),
        group_cursor,
    });
    if enricher.carry_forward_noops {
        tracing::info!(
            "CARRY_FORWARD_SEMANTIC_NOOPS is on (the default): semantic no-op text changes skip the LLM"
        );
    } else {
        tracing::info!(
            "CARRY_FORWARD_SEMANTIC_NOOPS is off: semantic no-op text changes re-run the LLM"
        );
    }

    // `LLM_MODE=batch`/`batch-only` sweep on their own, shorter interval:
    // the sweep is the only path that extracts.
    let sweep_interval_secs = config.batch.sweep_interval_secs(config.sweep_interval_secs);
    if enricher.defers_stream() {
        tracing::info!(
            llm_mode = config.batch.llm_mode.as_str(),
            sweep_interval_secs,
            "the stream loop and reclaim make no LLM calls; the sweep extracts \
             (LLM_SWEEP_MODE is ignored)"
        );
    }
    tokio::spawn(sweep_loop(Arc::clone(&enricher), sweep_interval_secs));
    // Batch mode: resume polling every batch a previous process submitted,
    // and keep polling the ones the sweep submits.
    if let Some(settings) = enricher.batch.clone() {
        tokio::spawn(batch::poll_loop(Arc::clone(&enricher), settings));
    }

    let reclaim_redis = ds_runtime::redis_conn::connect_until_ready(
        "Redis (reclaim connection)",
        &redis_client,
        ds_runtime::startup::CONNECT_BACKOFF,
        Some(&progress),
    )
    .await;
    tokio::spawn(reclaim_loop(
        Arc::clone(&enricher),
        reclaim_redis,
        config.reclaim_interval_secs,
        config.reclaim_min_idle_secs,
    ));

    loop {
        // One iteration: a blocking read of at most 5s, then (maybe) one
        // incident's extraction -- up to three LLM calls, each bounded by
        // llm_request_timeout_secs. PROGRESS_STALL_SECS must exceed that.
        progress.beat();
        match stream::read_one(&mut redis, &enricher.group_cursor).await {
            Ok(Some((entry_id, incident_id))) => {
                // `read_one` recorded the entry as delivered; it stays
                // outstanding until the ack below succeeds, so an entry left
                // pending for reclaim holds the group's restore target below it.
                if process_stream_entry(&enricher, &entry_id, &incident_id).await
                    && let Err(err) =
                        stream::ack(&mut redis, &enricher.group_cursor, &entry_id).await
                {
                    tracing::error!(
                        error = format!("{err:#}"),
                        entry_id,
                        "failed to ack stream entry"
                    );
                }
            }
            Ok(None) => {}
            Err(err) => {
                // Redis is deployed WITHOUT persistence on purpose -- it is a
                // disposable trigger queue, not a system of record -- so a pod
                // restart takes the stream and the consumer group with it and
                // every subsequent read fails NOGROUP. Recreating the group
                // here (a no-op BUSYGROUP while it exists) makes that
                // self-heal within seconds instead of needing a manual
                // enricher restart. It is recreated just below the oldest
                // entry not yet finished, not at the tail, so entries `api`
                // published in between are not skipped, nor are ones read
                // but not finished (see `stream::recreate_group`). The sleep is what stops the same
                // error from becoming a tight CPU-burning retry loop in the
                // meantime; `read_one` only blocks when it gets far enough to
                // block at all, which a NOGROUP read never does.
                tracing::error!(
                    error = format!("{err:#}"),
                    "error reading from incident-text-changed stream; recreating consumer group and backing off"
                );
                if let Err(err) = stream::recreate_group(&mut redis, &enricher.group_cursor).await {
                    tracing::error!(
                        error = format!("{err:#}"),
                        "failed to recreate the consumer group"
                    );
                }
                tokio::time::sleep(STREAM_ERROR_BACKOFF).await;
            }
        }
    }
}

/// Bucket boundaries for the LLM-call duration histogram: the fixed set,
/// extended past the configured per-request timeout. A call (in-call
/// retries included) can legitimately run to a few multiples of it, and a
/// timeout above the old 300 s top bucket (e.g. 320 s behind a 302 s
/// gateway) would otherwise land every slow call in `+Inf`.
#[expect(
    clippy::cast_precision_loss,
    reason = "a timeout in seconds is far below 2^52"
)]
fn llm_duration_buckets(request_timeout_secs: u64) -> Vec<f64> {
    let timeout = request_timeout_secs as f64;
    let mut buckets = vec![1.0, 5.0, 15.0, 30.0, 60.0, 90.0, 120.0, 180.0, 300.0];
    for extra in [timeout, 2.0 * timeout, 4.0 * timeout] {
        if extra > 0.0 && !buckets.contains(&extra) {
            buckets.push(extra);
        }
    }
    buckets.sort_by(f64::total_cmp);
    buckets
}

/// Everything the three loops (stream consumer, sweep, reclaim) share.
struct Enricher {
    pool: PgPool,
    llm: LlmClient,
    model_version: String,
    mismatch_tracker: MismatchTracker,
    retry_backoff: RetryBackoff,
    in_flight: InFlight,
    /// `CARRY_FORWARD_SEMANTIC_NOOPS` (default on).
    carry_forward_noops: bool,
    /// `LLM_MODE=batch`/`batch-only`, or `LLM_SWEEP_MODE=batch` (default
    /// off): the sweep submits Message Batches (`batch.rs`).
    batch: Option<batch::BatchSettings>,
    /// How many incidents the synchronous sweep extracts at once
    /// ([`sweep_concurrency`]).
    sweep_concurrency: usize,
    /// The stream entries handed out and not yet acked, shared by the stream
    /// loop and the reclaim loop (`stream::SharedCursor`).
    group_cursor: stream::SharedCursor,
}

/// The synchronous sweep's concurrency: `LLM_MAX_IN_FLIGHT` (3 in prod), or
/// one incident at a time when it is unset, as before. The same setting caps
/// the HTTP attempts across all three loops (`LlmClient`'s `in_flight`
/// semaphore), so running more incidents than that would only queue them.
fn sweep_concurrency(max_in_flight: Option<usize>) -> usize {
    max_in_flight.unwrap_or(1).max(1)
}

impl Enricher {
    /// Runs `process_incident` unless another loop is already processing
    /// the same incident, in which case it returns `None` without touching
    /// the DB or the LLM. The caller decides what "busy" means for it --
    /// see `InFlight`.
    async fn process_exclusive(&self, incident_id: &str, path: latency::Path) -> Option<bool> {
        let _claim = self.in_flight.try_claim(incident_id)?;
        Some(process_incident(self, incident_id, path).await)
    }

    /// `LLM_MODE=batch`/`batch-only`: the stream loop and reclaim leave
    /// extraction to the sweep.
    fn defers_stream(&self) -> bool {
        self.batch
            .as_ref()
            .is_some_and(batch::BatchSettings::defers_stream)
    }

    /// The stream loop's and reclaim's entry point: `process_exclusive`,
    /// or with `LLM_MODE=batch`/`batch-only` [`defer_to_batch`].
    async fn handle_exclusive(&self, path: latency::Path, incident_id: &str) -> Option<bool> {
        if self.defers_stream() {
            let _claim = self.in_flight.try_claim(incident_id)?;
            Some(defer_to_batch(self, path, incident_id).await)
        } else {
            self.process_exclusive(incident_id, path).await
        }
    }
}

/// `enricher_deferred_to_batch_total{path}`: stream entries (`stream`) and
/// reclaimed entries (`reclaim`) that needed the LLM and were left for the
/// sweep instead (`LLM_MODE=batch`/`batch-only`). `path` uses the same labels as the
/// extraction latency histogram's (stream|reclaim|sweep|batch).
const DEFERRED_METRIC: &str = "enricher_deferred_to_batch_total";

fn register_deferred_metrics() {
    for path in ["stream", "reclaim"] {
        metrics::counter!(ds_runtime::metrics::metric_name(DEFERRED_METRIC), "path" => path)
            .increment(0);
    }
}

/// `enricher_rail_replacement_downgrades_total`: periods whose
/// `rail_replacement_bus` the output checks cleared ([`record_check_report`]).
const RAIL_REPLACEMENT_DOWNGRADES_METRIC: &str = "enricher_rail_replacement_downgrades_total";
/// `enricher_adversarial_echo_mismatches_total{call, kind, result}`
/// ([`record_echo_mismatch`]).
const ECHO_MISMATCHES_METRIC: &str = "enricher_adversarial_echo_mismatches_total";
/// `enricher_end_time_checks_total{action}` ([`record_check_report`]).
const END_TIME_CHECKS_METRIC: &str = "enricher_end_time_checks_total";
/// `enricher_period_year_checks_total{action}` ([`record_check_report`]).
const YEAR_CHECKS_METRIC: &str = "enricher_period_year_checks_total";
/// `enricher_cause_readings_total{outcome}` ([`settle_cause`]).
const CAUSE_READINGS_METRIC: &str = "enricher_cause_readings_total";
/// [`settle_cause`]'s `outcome` labels: the text's cause is the model's, the
/// text overrules the model, or no version of the text states a cause.
const CAUSE_OUTCOMES: [&str; 3] = ["agreed", "overruled", "unstated"];
/// The calls the echo check re-asks.
const ECHO_CALLS: [llm::LlmCall; 2] = [
    llm::LlmCall::ResolutionAdversarial,
    llm::LlmCall::SeverityAdversarial,
];
/// [`record_echo_mismatch`]'s `result` labels.
const ECHO_RESULTS: [&str; 2] = ["recovered", "failed"];

/// The output checks' counters at 0, every label combination, so "no
/// events" reads as 0 rather than an absent series (`rate()`, `absent()`).
fn register_check_metrics() {
    metrics::counter!(ds_runtime::metrics::metric_name(
        RAIL_REPLACEMENT_DOWNGRADES_METRIC
    ))
    .increment(0);
    for outcome in CAUSE_OUTCOMES {
        metrics::counter!(
            ds_runtime::metrics::metric_name(CAUSE_READINGS_METRIC),
            "outcome" => outcome
        )
        .increment(0);
    }
    for call in ECHO_CALLS {
        for kind in combine::EchoMismatch::LABELS {
            for result in ECHO_RESULTS {
                metrics::counter!(
                    ds_runtime::metrics::metric_name(ECHO_MISMATCHES_METRIC),
                    "call" => call.label(),
                    "kind" => kind,
                    "result" => result
                )
                .increment(0);
            }
        }
    }
    for action in checks::EndTimeAction::ALL {
        metrics::counter!(
            ds_runtime::metrics::metric_name(END_TIME_CHECKS_METRIC),
            "action" => action.label()
        )
        .increment(0);
    }
    for action in checks::YearAction::ALL {
        metrics::counter!(
            ds_runtime::metrics::metric_name(YEAR_CHECKS_METRIC),
            "action" => action.label()
        )
        .increment(0);
    }
}

/// `LLM_MODE=batch`/`batch-only`: everything `process_incident` does
/// short of the LLM. The
/// preflight still skips unchanged text and carries a semantic no-op
/// forward (no LLM needed); an incident that needs the LLM is acknowledged and
/// left stale, for the batch sweep to find (its stored hash doesn't match).
/// A preflight that couldn't finish (a DB error, a backed-off text) leaves
/// the entry pending, as on the synchronous path.
async fn defer_to_batch(enricher: &Enricher, path: latency::Path, incident_id: &str) -> bool {
    deferred_outcome(
        path.label(),
        incident_id,
        &preflight(enricher, incident_id, path).await,
    )
}

/// The decision half of [`defer_to_batch`]: never calls the LLM.
fn deferred_outcome(path: &'static str, incident_id: &str, preflight: &Preflight) -> bool {
    match preflight {
        Preflight::Done(ack) => *ack,
        Preflight::Extract(_) => {
            tracing::info!(
                incident_id,
                path,
                "leaving this text change for the next sweep (LLM_MODE=batch/batch-only)"
            );
            metrics::counter!(ds_runtime::metrics::metric_name(DEFERRED_METRIC), "path" => path)
                .increment(1);
            true
        }
    }
}

/// The incidents some loop is currently running `process_incident` for.
///
/// The three loops share one process (the chart runs `replicas: 1`, one
/// consumer name), but each runs serially on its own, so without this they
/// overlap on the same incident whenever an extraction is slow:
///
/// - The **sweep** re-selects every incident whose stored hash doesn't match
///   yet, including the one the stream loop is extracting right now. It
///   skips in-flight ids: the holder is already doing that work, and a
///   failure there leaves a pending stream entry for reclaim.
/// - **Reclaim** `XAUTOCLAIM`s any entry idle past `RECLAIM_MIN_IDLE_SECS`,
///   and an entry the stream loop is still processing is exactly that once
///   an attempt (retries and 429 waits included) outlasts the idle window.
///   It skips in-flight ids and leaves the entry pending: the holder acks it
///   (same consumer group) on success, or a later reclaim pass retries it.
///   So min-idle is a retry delay, not a correctness bound.
/// - The **stream loop** leaves its entry pending when the sweep or reclaim
///   holds the incident, rather than waiting and stalling every other
///   incident behind one slow call. A later reclaim pass then either finds
///   the text already extracted (acked with no LLM call) or extracts it.
#[derive(Default)]
struct InFlight {
    ids: Mutex<HashSet<String>>,
}

impl InFlight {
    #[expect(
        clippy::expect_used,
        reason = "a poisoned lock means another thread already panicked"
    )]
    fn try_claim(&self, incident_id: &str) -> Option<InFlightClaim<'_>> {
        let mut ids = self.ids.lock().expect("in-flight set mutex poisoned");
        ids.insert(incident_id.to_string()).then(|| InFlightClaim {
            set: self,
            incident_id: incident_id.to_string(),
        })
    }

    /// [`Self::try_claim`], retried every [`CLAIM_POLL`] for up to `wait`
    /// while another loop holds the incident.
    async fn claim_within(&self, incident_id: &str, wait: Duration) -> Option<InFlightClaim<'_>> {
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            if let Some(claim) = self.try_claim(incident_id) {
                return Some(claim);
            }
            if tokio::time::Instant::now() >= deadline {
                return None;
            }
            tokio::time::sleep(CLAIM_POLL).await;
        }
    }
}

/// How often [`InFlight::claim_within`] retries a held claim.
const CLAIM_POLL: Duration = Duration::from_millis(50);

/// Releases its incident on drop -- including when the owning future is
/// dropped mid-extraction.
struct InFlightClaim<'a> {
    set: &'a InFlight,
    incident_id: String,
}

impl Drop for InFlightClaim<'_> {
    fn drop(&mut self) {
        // Never panic in drop: a poisoned mutex still holds valid data.
        let mut ids = match self.set.ids.lock() {
            Ok(ids) => ids,
            Err(poisoned) => poisoned.into_inner(),
        };
        ids.remove(&self.incident_id);
    }
}

fn record_in_flight_skip(caller: &'static str, incident_id: &str) {
    tracing::info!(
        incident_id,
        caller,
        "incident is already being processed by another loop; skipping"
    );
    metrics::counter!(
        ds_runtime::metrics::metric_name("enricher_in_flight_skips_total"),
        "caller" => caller
    )
    .increment(1);
}

/// One entry from the stream consumer loop. Returns whether to ack it.
async fn process_stream_entry(enricher: &Enricher, entry_id: &str, incident_id: &str) -> bool {
    match enricher
        .handle_exclusive(latency::Path::Stream, incident_id)
        .await
    {
        Some(true) => true,
        Some(false) => {
            tracing::warn!(
                entry_id,
                incident_id,
                "extraction did not complete; leaving entry pending for reclaim"
            );
            false
        }
        None => {
            record_in_flight_skip("stream", incident_id);
            false
        }
    }
}

/// How long the stream consumer loop waits after a failed read before trying
/// again. Short enough that a Redis restart is picked back up promptly, long
/// enough that a persistent error (Redis down, network partition) costs a
/// couple of log lines a second rather than a pegged core. Correctness never
/// depends on this: the hourly sweep re-finds anything the stream missed.
const STREAM_ERROR_BACKOFF: Duration = Duration::from_secs(2);

/// Builds a `tokio::time::Interval` firing every `interval_secs`, with
/// `MissedTickBehavior::Delay` rather than the default `Burst`. Shared by
/// `sweep_loop` and `reclaim_loop` (both otherwise built their own inline
/// `tokio::time::interval` with the default behavior).
///
/// `Burst` fires every missed tick back-to-back with zero gap once a cycle
/// overruns its own interval (a slow LLM endpoint, a DB hiccup) -- for
/// `sweep_loop` that means a pile of immediate back-to-back sweeps the
/// moment things recover, each re-running `fetch_sweep_rows` and
/// re-queuing whatever it finds; for `reclaim_loop`, a pile of immediate
/// back-to-back `XAUTOCLAIM` scans. `Delay` instead waits a fresh
/// `interval_secs` from whenever the overrun tick actually completes, so a
/// slow cycle never causes a burst of immediate follow-up work. Same fix
/// already applied to `crates/common::poller_loop` and (separately)
/// `crates/aggregator`'s own loop -- see their doc comments for the fuller
/// "why" this repo keeps hitting the same default-`Burst` footgun. Split
/// into its own function (mirroring `common::poller_loop`'s own
/// `poll_interval_with_delay_on_overrun`) so the configuration is directly
/// assertable in a unit test, since the missed-tick BEHAVIOR itself (skipping
/// ticks under a real overrun) isn't practically testable without a slow,
/// timing-flaky test.
fn ticking_interval(interval_secs: u64) -> tokio::time::Interval {
    let mut interval = tokio::time::interval(Duration::from_secs(interval_secs));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

/// Tracks consecutive `CombineError` (length/ordinal-alignment mismatch)
/// failures per `incident_id`, across retries from any of the three call
/// sites (stream loop, sweep, reclaim loop). Exists specifically to satisfy
/// design §7 item 3's operational-visibility requirement: because
/// `chat_completion` sends `temperature: 0.0`, a mismatch against one
/// incident's *current* text is deterministic -- every retry reproduces the
/// identical mismatch, and nothing in the retry paths advances past it (a
/// failed attempt never updates `source_text_hash`). Left unaddressed, that
/// incident silently fails at 3 LLM calls per attempt indefinitely until its
/// text next changes, indistinguishable in the logs from ordinary one-off
/// transient noise. This tracker is what lets an operator tell those two
/// cases apart.
#[derive(Default)]
struct MismatchTracker {
    counts: Mutex<HashMap<String, MismatchEntry>>,
}

/// One incident's consecutive combine failures against one text.
struct MismatchEntry {
    text_hash: String,
    count: u32,
    last_failure: std::time::Instant,
}

/// How long after an incident's last combine failure [`MismatchTracker`]
/// forgets it. A live incident that keeps failing is retried at least once
/// per `retry_backoff`'s 24 h cap (plus a sweep interval), which refreshes
/// its entry, so an entry older than this belongs to an incident that ended
/// or stopped being retried: without the prune it would hold
/// `enricher_mismatch_incidents` above 0 forever.
const MISMATCH_FORGET_AFTER: Duration = Duration::from_secs(
    retry_backoff::MAX_BACKOFF.as_secs() + retry_backoff::PRUNE_GRACE.as_secs(),
);

impl MismatchTracker {
    /// Records a combine failure for `incident_id`'s text `text_hash` and
    /// returns the new consecutive-failure count (1 on the first
    /// occurrence, or the first since the text changed: a mismatch on the
    /// old text says nothing about the new one).
    fn record_failure(&self, incident_id: &str, text_hash: &str) -> u32 {
        self.record_failure_at(incident_id, text_hash, std::time::Instant::now())
    }

    #[expect(
        clippy::expect_used,
        reason = "a poisoned lock means another thread already panicked"
    )]
    fn record_failure_at(
        &self,
        incident_id: &str,
        text_hash: &str,
        now: std::time::Instant,
    ) -> u32 {
        let mut counts = self.counts.lock().expect("mismatch tracker mutex poisoned");
        let entry = counts
            .entry(incident_id.to_string())
            .or_insert_with(|| MismatchEntry {
                text_hash: text_hash.to_string(),
                count: 0,
                last_failure: now,
            });
        if entry.text_hash != text_hash {
            entry.text_hash = text_hash.to_string();
            entry.count = 0;
        }
        entry.count += 1;
        entry.last_failure = now;
        entry.count
    }

    /// Clears any tracked failure count for `incident_id` -- called on any
    /// successful combination, since a text change (which resets
    /// `source_text_hash`) or a prompt fix could make a previously-mismatching
    /// incident succeed again.
    #[expect(
        clippy::expect_used,
        reason = "a poisoned lock means another thread already panicked"
    )]
    fn record_success(&self, incident_id: &str) {
        let mut counts = self.counts.lock().expect("mismatch tracker mutex poisoned");
        counts.remove(incident_id);
    }

    /// Forgets incidents whose last failure is older than
    /// [`MISMATCH_FORGET_AFTER`] (see there); run on every reclaim tick.
    #[expect(
        clippy::expect_used,
        reason = "a poisoned lock means another thread already panicked"
    )]
    fn prune_at(&self, now: std::time::Instant) {
        self.counts
            .lock()
            .expect("mismatch tracker mutex poisoned")
            .retain(|_, entry| {
                now.saturating_duration_since(entry.last_failure) < MISMATCH_FORGET_AFTER
            });
    }

    /// Current count of incidents with at least one recorded consecutive
    /// combine-mismatch failure -- exposed as
    /// `distant_signal_enricher_mismatch_incidents` (Task 9).
    #[expect(
        clippy::expect_used,
        reason = "a poisoned lock means another thread already panicked"
    )]
    fn len(&self) -> usize {
        self.counts
            .lock()
            .expect("mismatch tracker mutex poisoned")
            .len()
    }
}

/// Hourly (by default) backstop that re-checks every live incident's
/// text hash / extraction model version against what's stored (in SQL:
/// only stale rows are fetched, `sweep::fetch_sweep_rows`), catching
/// anything the Redis Stream consumer loop above missed (publish failure,
/// consumer downtime, etc). Runs independently of that loop, processing
/// each incident it finds through the same `process_incident` the stream
/// loop uses -- skipping any another loop is processing right now (see
/// `InFlight`).
async fn sweep_loop(enricher: Arc<Enricher>, interval_secs: u64) {
    let mut interval = ticking_interval(interval_secs);
    loop {
        interval.tick().await;
        match sweep::fetch_sweep_rows(&enricher.pool, &enricher.model_version).await {
            Ok(rows) => {
                let mut ids = sweep::incidents_needing_extraction(&rows, &enricher.model_version);
                tracing::info!(
                    count = ids.len(),
                    "sweep found incidents needing extraction"
                );
                if let Some(settings) = &enricher.batch {
                    // Submits a Message Batch when there are enough; leaves
                    // the rest (or all, below the threshold) for the
                    // synchronous path, minus any already in a batch.
                    // `batch-only` leaves nothing for it; `batch` leaves
                    // a set below the minimum, extracted right away.
                    ids = batch::sweep_with_batches(&enricher, settings, ids).await;
                }
                let skipped = sweep_ids(&enricher, &ids).await;
                if skipped > 0 {
                    tracing::info!(skipped, "sweep skipped incidents already in flight");
                }
            }
            Err(err) => tracing::error!(error = format!("{err:#}"), "sweep query failed"),
        }
    }
}

/// Processes one sweep's worth of incident ids, up to
/// `enricher.sweep_concurrency` at once; returns how many were skipped
/// because another loop was already processing them.
///
/// Each incident goes through `process_exclusive` exactly as before: the
/// same `InFlight` claim (so a concurrent stream/reclaim attempt and the
/// sweep never overlap on one incident), the same per-text backoff, metrics
/// and per-incident error handling (a failure is logged and left for the
/// next sweep, never stopping the others). The LLM client's `in_flight`
/// semaphore still caps the HTTP attempts across all loops, and each call
/// keeps its own 429/gateway retry budget.
async fn sweep_ids(enricher: &Enricher, ids: &[String]) -> usize {
    // Collected first: a closure inside the stream's type trips the
    // compiler's `Send` inference for the spawned sweep loop.
    let attempts: Vec<_> = ids.iter().map(|id| sweep_one(enricher, id)).collect();
    count_concurrently(attempts, enricher.sweep_concurrency).await
}

/// One sweep attempt; `true` when it was skipped as in flight elsewhere.
async fn sweep_one(enricher: &Enricher, incident_id: &str) -> bool {
    if enricher
        .process_exclusive(incident_id, latency::Path::Sweep)
        .await
        .is_none()
    {
        record_in_flight_skip("sweep", incident_id);
        true
    } else {
        false
    }
}

/// Runs `futures` in order, at most `limit` at once, and counts the `true`s.
async fn count_concurrently<Fut>(futures: Vec<Fut>, limit: usize) -> usize
where
    Fut: Future<Output = bool>,
{
    use futures_util::StreamExt as _;
    let results: Vec<bool> = futures_util::stream::iter(futures)
        .buffer_unordered(limit.max(1))
        .collect()
        .await;
    results.into_iter().filter(|hit| *hit).count()
}

/// Records one LLM call's duration and outcome. `call` names the call site
/// (`"primary"`, `"resolution_adversarial"`, `"severity_adversarial"`) as
/// both a log field and the metric's `call` label -- a small, fixed set,
/// not user data, so no cardinality risk. `outcome` is `llm_outcome`'s
/// fixed label set. The duration covers the whole call, in-call retries and
/// 429 waits included.
fn record_llm_call_metrics(call: &'static str, elapsed: Duration, outcome: &'static str) {
    metrics::histogram!(
        ds_runtime::metrics::metric_name(LLM_DURATION_METRIC),
        "call" => call
    )
    .record(elapsed.as_secs_f64());
    metrics::counter!(
        ds_runtime::metrics::metric_name("enricher_llm_call_total"),
        "call" => call,
        "outcome" => outcome
    )
    .increment(1);
}

/// `success` plus the typed `llm::LlmCallError` labels (`rate_limited`,
/// `quota_exhausted`, `gateway_error`, `timeout`, `http_error`,
/// `empty_content`, `refused`, `auth_error`, `unauthorized`,
/// `connect_error`), falling back to `error` (malformed JSON, ...).
fn llm_outcome<T>(result: &anyhow::Result<T>) -> &'static str {
    match result {
        Ok(_) => "success",
        Err(err) => err
            .downcast_ref::<llm::LlmCallError>()
            .map_or("error", llm::LlmCallError::outcome_label),
    }
}

/// A provider-side transient (see `LlmClient::is_provider_transient`) says
/// nothing about this incident's text, so it must not push the text into
/// `RetryBackoff`'s 30 min -> 24 h per-text backoff; the stream entry stays
/// pending and reclaim retries it at its normal cadence.
fn record_extraction_failure(
    enricher: &Enricher,
    incident_id: &str,
    text_hash: &str,
    err: &anyhow::Error,
) {
    if !enricher.llm.is_provider_transient(err) {
        enricher
            .retry_backoff
            .record_failure(incident_id, text_hash);
    }
}

/// What [`preflight`] decided for one incident.
enum Preflight {
    /// Nothing for the LLM to do (or a reason not to call it now): the
    /// value is whether to ack the stream entry, as `process_incident`'s.
    Done(bool),
    /// Run the three passes over this text.
    Extract(Prepared),
}

/// One incident's current text and what the final write needs, after
/// [`preflight`]. Built from the database (the synchronous path) or from a
/// Message Batch's stored items (`batch.rs`, with no churn baseline).
struct Prepared {
    incident_id: String,
    text_hash: String,
    summary: String,
    description: String,
    reference_date: chrono::DateTime<chrono::Utc>,
    /// See `churn`; `None` on the batch path.
    churn_baseline: Option<churn::Baseline>,
    /// When this text was first observed (`reference_date`), for the
    /// end-to-end latency metric (`latency`); `None` for a re-run over the
    /// already-extracted text (a model/prompt version change), which that
    /// metric skips.
    text_seen_at: Option<chrono::DateTime<chrono::Utc>>,
    edit_class: Option<text_delta::EditClass>,
}

/// Everything `process_incident` does before its first LLM call: fetch the
/// text, skip it if already extracted, carry a semantic no-op forward,
/// honour the per-text backoff. Shared with the batch path, which runs it
/// for every incident it is about to submit.
#[expect(
    clippy::too_many_lines,
    reason = "long but linear; splitting it would scatter its shared state across helpers"
)]
async fn preflight(enricher: &Enricher, incident_id: &str, path: latency::Path) -> Preflight {
    let Enricher {
        pool,
        model_version,
        retry_backoff,
        carry_forward_noops,
        ..
    } = enricher;
    let (model_version, carry_forward_noops) = (model_version.as_str(), *carry_forward_noops);
    let state = match queries::fetch_incident_state(pool, incident_id).await {
        Ok(Some(state)) => state,
        Ok(None) => {
            tracing::warn!(incident_id, "incident vanished before extraction ran");
            return Preflight::Done(true);
        }
        Err(err) => {
            tracing::error!(
                error = format!("{err:#}"),
                incident_id,
                "failed to fetch incident text"
            );
            return Preflight::Done(false);
        }
    };
    // A cleared incident is never extracted (2026-10-12; see
    // `IncidentState::is_cleared`): acknowledged, never deferred to a batch,
    // never backed off. The reopen publish brings it back if RDM uncleared it.
    if state.is_cleared {
        tracing::info!(incident_id, "incident is cleared; skipping extraction");
        return Preflight::Done(store_closing_cause(pool, incident_id, &state).await);
    }
    let text_hash = common::text_hash::text_hash(&state.summary, &state.description);
    // Churn measurement baseline (instrumentation only -- see `churn`'s
    // module doc): `Some` only for a text-change re-run under the current
    // model version. Captured now, before `write_extraction` overwrites it.
    let churn_baseline =
        churn::baseline_for_text_change_rerun(incident_id, &state, &text_hash, model_version);
    let (summary, description, reference_date) =
        (state.summary, state.description, state.reference_date);
    let text_seen_at = text_seen_at(
        state.source_text_hash.as_deref(),
        &text_hash,
        reference_date,
    );

    // Guards every caller (stream loop, sweep, reclaim) against running the
    // LLM again over text it already successfully extracted -- e.g. a
    // successful write whose subsequent XACK failed gets redelivered by
    // the reclaim loop even though nothing needs re-doing. Each caller
    // already tries not to enqueue unchanged content (upsert_incidents'
    // text_changed check, sweep's own hash comparison), but this is the
    // one place all three paths funnel through, so it's the actual
    // guarantee rather than three separate best-effort ones.
    if state.source_text_hash.as_deref() == Some(text_hash.as_str())
        && state.extraction_model_version.as_deref() == Some(model_version)
    {
        tracing::info!(
            incident_id,
            "text unchanged since last successful extraction; skipping"
        );
        return Preflight::Done(true);
    }

    // Classify how the text moved since the stored extraction was computed -- only for a same-model
    // text-change re-run (`churn_baseline` is `Some` exactly then). Used to
    // label the churn metric and, behind `carry_forward_noops`, to skip the
    // LLM for a semantic no-op. Any failure here just means "no class":
    // measurement and the skip must never be able to block a full extraction.
    let edit_class = match (&churn_baseline, state.source_text_hash.as_deref()) {
        (Some(_), Some(old_hash)) => {
            match queries::fetch_extracted_source_text(pool, incident_id, old_hash).await {
                Ok(Some((old_summary, old_description))) => Some(text_delta::classify(
                    &old_summary,
                    &old_description,
                    &summary,
                    &description,
                )),
                Ok(None) => None,
                Err(err) => {
                    tracing::warn!(
                        error = format!("{err:#}"),
                        incident_id,
                        "could not fetch the previously extracted text; classifying as unknown"
                    );
                    None
                }
            }
        }
        _ => None,
    };
    if carry_forward_noops
        && edit_class == Some(text_delta::EditClass::SemanticNoop)
        && let Some(old_hash) = state.source_text_hash.as_deref()
    {
        match queries::carry_forward_extraction(
            pool,
            incident_id,
            &text_hash,
            old_hash,
            &summary,
            &description,
            model_version,
        )
        .await
        {
            Ok(true) => {
                metrics::counter!(ds_runtime::metrics::metric_name(
                    "enricher_extraction_carried_forward_total"
                ))
                .increment(1);
                latency::record(path, latency::Outcome::CarriedForward, text_seen_at);
                tracing::info!(
                    incident_id,
                    "semantic no-op text change; carried the previous extraction forward without an LLM call"
                );
                return Preflight::Done(true);
            }
            Ok(false) => tracing::info!(
                incident_id,
                "carry-forward guard rejected (text or extraction moved); falling back to a full extraction"
            ),
            Err(err) => tracing::warn!(
                error = format!("{err:#}"),
                incident_id,
                "carry-forward write failed; falling back to a full extraction"
            ),
        }
    }

    if retry_backoff.should_skip(incident_id, &text_hash) {
        // This exact text already failed extraction at least once before
        // and hasn't waited out its backoff window yet -- see
        // `retry_backoff::RetryBackoff` for why. Skip without spending an
        // LLM call; the entry stays unacked (`false`) so the caller's own
        // normal retry path picks it up again once the backoff elapses.
        tracing::info!(
            incident_id,
            "backing off a recently-failing extraction; skipping this attempt"
        );
        return Preflight::Done(false);
    }

    Preflight::Extract(Prepared {
        incident_id: incident_id.to_string(),
        text_hash,
        summary,
        description,
        reference_date,
        churn_baseline,
        edit_class,
        text_seen_at,
    })
}

/// The last cause an incident's text stated: the current text's, or an
/// earlier version's when the current one names none (`cause::last_stated`).
async fn read_cause(
    pool: &PgPool,
    incident_id: &str,
    summary: &str,
    description: &str,
) -> anyhow::Result<Option<cause::Stated>> {
    let current = cause::stated(summary, description);
    if current.is_some_and(|stated| !stated.is_vague()) {
        return Ok(current);
    }
    let versions = queries::fetch_text_versions(pool, &[incident_id]).await?;
    Ok(cause::last_stated(
        current,
        versions
            .iter()
            .filter_map(|v| cause::stated(&v.summary, &v.description)),
    ))
}

/// A cleared incident's closing text can name its cause more exactly than the
/// live text did ("a problem under investigation" becomes "a points
/// failure"), so its stated cause is stored without an extraction. A closing
/// text that names none keeps the last one stated; if no version states one,
/// a stored cause is an old guess and becomes `other`. Returns whether to ack.
async fn store_closing_cause(
    pool: &PgPool,
    incident_id: &str,
    state: &queries::IncidentState,
) -> bool {
    let written = async {
        let stated = read_cause(pool, incident_id, &state.summary, &state.description).await?;
        let new = stated.map_or(category::FALLBACK, |s| s.category);
        if state
            .extracted_category
            .as_deref()
            .unwrap_or(category::FALLBACK)
            == new
        {
            return Ok(0);
        }
        queries::write_causes(
            pool,
            &[queries::CauseChange {
                incident_id: incident_id.to_owned(),
                old: state.extracted_category.clone(),
                new: Some(new.to_owned()),
                text: (state.summary.clone(), state.description.clone()),
            }],
        )
        .await
    }
    .await;
    match written {
        Ok(rows) => {
            if rows > 0 {
                tracing::info!(incident_id, "stored the closing text's cause");
            }
            true
        }
        Err(err) => {
            tracing::error!(
                error = format!("{err:#}"),
                incident_id,
                "failed to store the closing text's cause"
            );
            false
        }
    }
}

/// The category to store for an extraction: the cause the text states, never
/// the model's own reading: the model sometimes names a cause no version of
/// the text states, even "trespass" for "the emergency services are dealing
/// with an incident". Where the text states none, the cause is unknown. The
/// model's reading is logged and counted, to show a phrase the reader
/// doesn't know yet.
async fn settle_cause(
    pool: &PgPool,
    incident_id: &str,
    summary: &str,
    description: &str,
    model: &str,
) -> anyhow::Result<&'static str> {
    let stated = retry_locally(WRITE_EXTRACTION_ATTEMPTS, WRITE_EXTRACTION_BACKOFF, || {
        read_cause(pool, incident_id, summary, description)
    })
    .await?;
    let category = stated.map_or(category::FALLBACK, |s| s.category);
    let outcome = if category == model {
        "agreed"
    } else if stated.is_some() {
        "overruled"
    } else {
        "unstated"
    };
    if category != model {
        tracing::info!(
            incident_id,
            model,
            stored = category,
            outcome,
            "cause read from the text"
        );
    }
    metrics::counter!(
        ds_runtime::metrics::metric_name(CAUSE_READINGS_METRIC),
        "outcome" => outcome
    )
    .increment(1);
    Ok(category)
}

/// The latency metric's start (see `latency`): the current text's
/// `reference_date` when it differs from the extracted one (or nothing was
/// extracted yet); `None` for a re-run over the same text.
fn text_seen_at(
    stored_hash: Option<&str>,
    current_hash: &str,
    reference_date: chrono::DateTime<chrono::Utc>,
) -> Option<chrono::DateTime<chrono::Utc>> {
    (stored_hash != Some(current_hash)).then_some(reference_date)
}

/// Runs all three extraction passes for one incident and writes the result.
/// Never propagates an error -- a bad response, a timeout, or a schema
/// mismatch leaves the incident's existing columns untouched (or NULL, if
/// this is the first attempt) and simply logs. This is deliberate per the
/// spec: a broken enrichment step must never be able to take displayed
/// status down with it.
///
/// Returns `true` when the caller should `ack` the stream entry -- a
/// successful write, or a terminal case with nothing left to retry (the
/// incident no longer exists) -- and `false` for a transient failure (LLM
/// call error/timeout, DB error, or a length/ordinal-alignment mismatch
/// between the primary and adversarial period arrays). On `false` the caller
/// leaves the entry unacked in the consumer group's pending-entries list, so
/// `stream::claim_stale`'s reclaim loop retries it once it's been idle long
/// enough, rather than relying on the hourly sweep alone for a failure mode
/// the sweep wasn't designed to catch quickly (it only re-triggers on a
/// text or model-version change, not a bare processing failure).
///
/// `retry_backoff` may also make this a no-op that immediately returns
/// `false` -- see `retry_backoff::RetryBackoff`'s own doc for why a second
/// consecutive failure against the same text is backed off rather than
/// retried at full LLM cost on every call.
///
/// Callers go through `Enricher::process_exclusive`, never straight here,
/// so two loops never run this for the same incident at once.
async fn process_incident(enricher: &Enricher, incident_id: &str, path: latency::Path) -> bool {
    let prepared = match preflight(enricher, incident_id, path).await {
        Preflight::Done(ack) => return ack,
        Preflight::Extract(prepared) => prepared,
    };
    let llm = &enricher.llm;
    let Prepared {
        text_hash,
        summary,
        description,
        reference_date,
        ..
    } = &prepared;
    let (summary, description, reference_date) =
        (summary.as_str(), description.as_str(), *reference_date);

    let primary_start = std::time::Instant::now();
    let primary_result = llm
        .extract_primary(summary, description, reference_date)
        .await;
    record_llm_call_metrics(
        llm::LlmCall::Primary.label(),
        primary_start.elapsed(),
        llm_outcome(&primary_result),
    );
    let primary = match primary_result {
        Ok(p) => p,
        Err(err) => {
            tracing::error!(
                error = format!("{err:#}"),
                incident_id,
                "primary extraction failed"
            );
            record_extraction_failure(enricher, incident_id, text_hash, &err);
            return false;
        }
    };

    note_truncation(incident_id, &primary);

    let resolution_adversarial_start = std::time::Instant::now();
    let resolution_adversarial_result = llm
        .extract_adversarial(summary, description, &primary.periods)
        .await;
    record_llm_call_metrics(
        llm::LlmCall::ResolutionAdversarial.label(),
        resolution_adversarial_start.elapsed(),
        llm_outcome(&resolution_adversarial_result),
    );
    let resolution_adversarial = match resolution_adversarial_result {
        Ok(v) => v,
        Err(err) => {
            tracing::error!(
                error = format!("{err:#}"),
                incident_id,
                "adversarial extraction failed"
            );
            record_extraction_failure(enricher, incident_id, text_hash, &err);
            return false;
        }
    };

    let severity_adversarial_start = std::time::Instant::now();
    let severity_adversarial_result = llm
        .extract_severity_adversarial(summary, description, &primary.periods)
        .await;
    record_llm_call_metrics(
        llm::LlmCall::SeverityAdversarial.label(),
        severity_adversarial_start.elapsed(),
        llm_outcome(&severity_adversarial_result),
    );
    let severity_adversarial = match severity_adversarial_result {
        Ok(v) => v,
        Err(err) => {
            tracing::error!(
                error = format!("{err:#}"),
                incident_id,
                "severity adversarial extraction failed"
            );
            record_extraction_failure(enricher, incident_id, text_hash, &err);
            return false;
        }
    };

    finish_extraction(
        enricher,
        &prepared,
        &primary,
        &resolution_adversarial,
        &severity_adversarial,
        path,
    )
    .await
}

/// Logs and counts a primary extraction that was cut to the period cap.
///
/// Decision 3 of docs/superpowers/specs/2026-09-01-enricher-period-cap-remediation-design.md:
/// a truncated primary extraction is NOT an error -- it already
/// succeeded, and the pipeline continues completely unaware anything
/// unusual happened (`extract_adversarial`,
/// `extract_severity_adversarial`, `combine::combine_periods` and
/// `write_extraction` all just see an already-in-bounds `periods` list).
/// This is purely operator-facing visibility: a counter for an alert
/// rule to fire on, and a human-readable log line alongside it -- the
/// same split `MismatchTracker` already uses (gauge for the alertable
/// signal there, `tracing::error!` for the human-readable why), except a
/// counter (not a gauge, no "currently outstanding" set to track) and
/// `tracing::warn!` (not `tracing::error!`, since this run still succeeds
/// and writes normally, unlike a persistent combine mismatch).
fn note_truncation(incident_id: &str, primary: &llm::PrimaryExtraction) {
    if primary.dropped_period_count > 0 {
        tracing::warn!(
            incident_id,
            original_count = primary.periods.len() + primary.dropped_period_count,
            kept_count = primary.periods.len(),
            "primary extraction exceeded the period cap; truncated to the N most severe/soonest periods"
        );
        metrics::counter!(ds_runtime::metrics::metric_name(
            "enricher_period_truncations_total"
        ))
        .increment(1);
    }
}

/// Combines the three passes' results and writes them: the end of
/// `process_incident`, shared with the batch path (`batch.rs`). Returns
/// whether to ack, as `process_incident` does. `path` labels the latency
/// metric.
async fn finish_extraction(
    enricher: &Enricher,
    prepared: &Prepared,
    primary: &llm::PrimaryExtraction,
    resolution_adversarial: &[llm::AdversarialPeriodVerdict],
    severity_adversarial: &[llm::SeverityAdversarialPeriodVerdict],
    path: latency::Path,
) -> bool {
    let Enricher {
        pool,
        model_version,
        ..
    } = enricher;
    let model_version = model_version.as_str();
    let Prepared {
        incident_id,
        text_hash,
        summary,
        description,
        churn_baseline,
        edit_class,
        text_seen_at,
        ..
    } = prepared;
    let incident_id = incident_id.as_str();
    let Some(periods) = combine_and_check(
        enricher,
        prepared,
        primary,
        resolution_adversarial,
        severity_adversarial,
    )
    .await
    else {
        return false;
    };

    let category =
        match settle_cause(pool, incident_id, summary, description, &primary.category).await {
            Ok(category) => category,
            Err(err) => {
                tracing::error!(
                    error = format!("{err:#}"),
                    incident_id,
                    "failed to read the incident's earlier texts"
                );
                return false;
            }
        };

    // Compared before the write (cheap, pure, panic-free) but only
    // reported once the write has actually landed, so a stale-result
    // discard below is never counted as a re-run.
    let churn_report = churn_baseline.as_ref().map(|baseline| {
        churn::compare(
            baseline.category.as_deref(),
            &baseline.periods,
            category,
            &periods,
        )
    });

    // Retried locally (DB2-30): by now three LLM calls (up to 3 x 300 s)
    // have succeeded, and giving up here would leave the entry pending for
    // the reclaim loop to re-run all three, un-backed-off since
    // `record_success` already ran above.
    let write = retry_locally(WRITE_EXTRACTION_ATTEMPTS, WRITE_EXTRACTION_BACKOFF, || {
        queries::write_extraction(
            pool,
            incident_id,
            category,
            &periods,
            model_version,
            text_hash,
            summary,
            description,
        )
    })
    .await;
    match write {
        Ok(true) => {}
        Ok(false) => {
            // The incident's text moved between `fetch_incident_state`
            // above and this write -- see `queries::write_extraction`'s
            // doc. This attempt's result is computed from text that's no
            // longer current, so it must be discarded rather than written
            // over whatever a fresher concurrent extraction (or the text
            // change itself) already produced/queued. The text change that
            // caused this race is itself what published a fresh
            // `incident-text-changed` stream entry for this same
            // `incident_id` (see `crates/api/src/data/queries.rs`'s
            // publish path), and failing that, the hourly sweep will still
            // re-select this incident on its next tick since
            // `source_text_hash` was never advanced to match the current
            // text -- so there is nothing left for *this* stream entry to
            // do. Returning `true` acks it rather than leaving it pending
            // for the reclaim loop to retry a result that would just be
            // discarded again.
            tracing::warn!(
                incident_id,
                "incident text changed since extraction started; discarding stale result \
                 instead of overwriting a possibly fresher one (a fresh extraction for the \
                 new text has already been triggered)"
            );
            return true;
        }
        Err(err) => {
            tracing::error!(
                error = format!("{err:#}"),
                incident_id,
                attempts = WRITE_EXTRACTION_ATTEMPTS,
                "failed to write extraction result"
            );
            return false;
        }
    }

    latency::record(path, latency::Outcome::Stored, *text_seen_at);
    tracing::info!(
        incident_id,
        period_count = periods.len(),
        "extraction written"
    );
    if let Some(report) = &churn_report {
        churn::record(
            incident_id,
            report,
            (*edit_class).map_or("unknown", text_delta::EditClass::label),
        );
    }
    true
}

/// The combine and validation step after the three calls: the adversarial
/// echo check and its retry, `combine_periods` (recorded in the mismatch
/// tracker and the backoff), then the output checks (`checks.rs`). `None`
/// when the periods can't be combined.
async fn combine_and_check(
    enricher: &Enricher,
    prepared: &Prepared,
    primary: &llm::PrimaryExtraction,
    resolution_adversarial: &[llm::AdversarialPeriodVerdict],
    severity_adversarial: &[llm::SeverityAdversarialPeriodVerdict],
) -> Option<Vec<llm::ExtractionPeriod>> {
    let (resolution_adversarial, severity_adversarial) = realign_adversarial(
        enricher,
        prepared,
        primary,
        resolution_adversarial,
        severity_adversarial,
    )
    .await;
    let mut periods = combine_or_record(
        enricher,
        &prepared.incident_id,
        &prepared.text_hash,
        primary,
        &resolution_adversarial,
        &severity_adversarial,
    )?;
    let report = checks::apply(
        &checks::CheckText {
            summary: &prepared.summary,
            description: &prepared.description,
            reference_date: prepared.reference_date,
        },
        &mut periods,
    );
    record_check_report(&prepared.incident_id, &report);
    Some(periods)
}

/// The adversarial echo check (`combine::echo_mismatch`): a verdict list
/// that doesn't echo the primary periods (wrong count, a placeholder
/// `scope_description`, a renumbering) is invalid output, and that one pass
/// is asked again, once, synchronously (on the batch path too). A retry that
/// still doesn't line up is kept, so `combine_or_record` fails the attempt
/// as before: nothing is written, the keyword severity stays in force and
/// the per-text backoff applies. Counted in
/// `enricher_adversarial_echo_mismatches_total{call, kind, result}`.
async fn realign_adversarial(
    enricher: &Enricher,
    prepared: &Prepared,
    primary: &llm::PrimaryExtraction,
    resolution: &[llm::AdversarialPeriodVerdict],
    severity: &[llm::SeverityAdversarialPeriodVerdict],
) -> (
    Vec<llm::AdversarialPeriodVerdict>,
    Vec<llm::SeverityAdversarialPeriodVerdict>,
) {
    let llm = &enricher.llm;
    let (incident_id, summary, description) = (
        prepared.incident_id.as_str(),
        prepared.summary.as_str(),
        prepared.description.as_str(),
    );
    let mut resolution = resolution.to_vec();
    if let Some(mismatch) = combine::echo_mismatch(&primary.periods, &resolution) {
        let start = std::time::Instant::now();
        let retry = llm
            .extract_adversarial(summary, description, &primary.periods)
            .await;
        record_llm_call_metrics(
            llm::LlmCall::ResolutionAdversarial.label(),
            start.elapsed(),
            llm_outcome(&retry),
        );
        let recovered = retry
            .ok()
            .filter(|v| combine::echo_mismatch(&primary.periods, v).is_none());
        record_echo_mismatch(
            incident_id,
            llm::LlmCall::ResolutionAdversarial,
            mismatch,
            recovered.is_some(),
        );
        if let Some(verdicts) = recovered {
            resolution = verdicts;
        }
    }
    let mut severity = severity.to_vec();
    if let Some(mismatch) = combine::echo_mismatch(&primary.periods, &severity) {
        let start = std::time::Instant::now();
        let retry = llm
            .extract_severity_adversarial(summary, description, &primary.periods)
            .await;
        record_llm_call_metrics(
            llm::LlmCall::SeverityAdversarial.label(),
            start.elapsed(),
            llm_outcome(&retry),
        );
        let recovered = retry
            .ok()
            .filter(|v| combine::echo_mismatch(&primary.periods, v).is_none());
        record_echo_mismatch(
            incident_id,
            llm::LlmCall::SeverityAdversarial,
            mismatch,
            recovered.is_some(),
        );
        if let Some(verdicts) = recovered {
            severity = verdicts;
        }
    }
    (resolution, severity)
}

fn record_echo_mismatch(
    incident_id: &str,
    call: llm::LlmCall,
    mismatch: combine::EchoMismatch,
    recovered: bool,
) {
    let result = if recovered {
        ECHO_RESULTS[0]
    } else {
        ECHO_RESULTS[1]
    };
    tracing::warn!(
        incident_id,
        call = call.label(),
        mismatch = %mismatch,
        result,
        "adversarial verdicts did not echo the primary periods; asked that pass again"
    );
    metrics::counter!(
        ds_runtime::metrics::metric_name(ECHO_MISMATCHES_METRIC),
        "call" => call.label(),
        "kind" => mismatch.label(),
        "result" => result
    )
    .increment(1);
}

/// Logs and counts what the output checks (`checks.rs`) changed:
/// `enricher_rail_replacement_downgrades_total` (periods),
/// `enricher_end_time_checks_total{action}` (periods) and
/// `enricher_period_year_checks_total{action}` (periods).
fn record_check_report(incident_id: &str, report: &checks::CheckReport) {
    if report.is_clean() {
        return;
    }
    if report.rail_replacement_downgraded > 0 {
        tracing::info!(
            incident_id,
            periods = report.rail_replacement_downgraded,
            "rail_replacement_bus cleared: the text mentions no replacement service"
        );
        metrics::counter!(ds_runtime::metrics::metric_name(
            RAIL_REPLACEMENT_DOWNGRADES_METRIC
        ))
        .increment(u64::try_from(report.rail_replacement_downgraded).unwrap_or(u64::MAX));
    }
    for flag in &report.end_times {
        let stated: Vec<String> = flag
            .stated
            .iter()
            .map(chrono::DateTime::to_rfc3339)
            .collect();
        tracing::warn!(
            incident_id,
            period_index = flag.period_index,
            to_date = %flag.to_date.to_rfc3339(),
            stated = ?stated,
            action = flag.action.label(),
            "period end time is an hour or more from every end time the text states"
        );
        metrics::counter!(
            ds_runtime::metrics::metric_name(END_TIME_CHECKS_METRIC),
            "action" => flag.action.label()
        )
        .increment(1);
    }
    for flag in &report.years {
        tracing::warn!(
            incident_id,
            period_index = flag.period_index,
            from_date = ?flag.from_date.map(|at| at.to_rfc3339()),
            to_date = ?flag.to_date.map(|at| at.to_rfc3339()),
            shifted_years = flag.shifted_years,
            action = flag.action.label(),
            "period dates are in a different year from the dates the text states"
        );
        metrics::counter!(
            ds_runtime::metrics::metric_name(YEAR_CHECKS_METRIC),
            "action" => flag.action.label()
        )
        .increment(1);
    }
}

/// Combines the primary periods with the two verdict lists, recording the
/// outcome in the mismatch tracker and the per-text backoff. `None` (logged)
/// on a length or ordinal-alignment mismatch.
fn combine_or_record(
    enricher: &Enricher,
    incident_id: &str,
    text_hash: &str,
    primary: &llm::PrimaryExtraction,
    resolution_adversarial: &[llm::AdversarialPeriodVerdict],
    severity_adversarial: &[llm::SeverityAdversarialPeriodVerdict],
) -> Option<Vec<llm::ExtractionPeriod>> {
    let Enricher {
        mismatch_tracker,
        retry_backoff,
        ..
    } = enricher;
    match combine::combine_periods(
        &primary.periods,
        resolution_adversarial,
        severity_adversarial,
    ) {
        Ok(periods) => {
            mismatch_tracker.record_success(incident_id);
            // The extraction pipeline itself (all three LLM calls plus
            // combination) demonstrably worked against this exact text --
            // clear any backoff now rather than waiting for the write below
            // to also succeed, since a subsequent write failure (DB error,
            // or the stale-text race handled below) is not a reason to keep
            // treating this text as one that fails extraction.
            retry_backoff.record_success(incident_id);
            Some(periods)
        }
        Err(err) => {
            let consecutive = mismatch_tracker.record_failure(incident_id, text_hash);
            retry_backoff.record_failure(incident_id, text_hash);
            if consecutive > 1 {
                // Distinguishable from the generic error path below on
                // purpose -- design §7 item 3 wants this recognizable as
                // "this one incident has been silently failing for a while"
                // rather than folded into ordinary transient-failure noise.
                tracing::error!(
                    incident_id,
                    consecutive_failures = consecutive,
                    error = %err,
                    "persistent length mismatch, likely needs prompt tuning"
                );
            } else {
                tracing::error!(error = %err, incident_id, "period combination failed (length or ordinal-alignment mismatch)");
            }
            None
        }
    }
}

/// Attempts at the final `write_extraction` UPDATE (DB2-30).
const WRITE_EXTRACTION_ATTEMPTS: u32 = 3;
/// First retry delay; doubled for each later retry (0.5 s, then 1 s).
const WRITE_EXTRACTION_BACKOFF: Duration = Duration::from_millis(500);

/// Runs `op` up to `attempts` times, sleeping `backoff`, then twice that,
/// and so on between failures. Returns the first success or the last error.
/// For a single idempotent DB write whose inputs were expensive to compute.
async fn retry_locally<T, F, Fut>(attempts: u32, backoff: Duration, mut op: F) -> anyhow::Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = anyhow::Result<T>>,
{
    let mut delay = backoff;
    let mut attempt = 1;
    loop {
        match op().await {
            Ok(value) => return Ok(value),
            Err(err) if attempt >= attempts.max(1) => return Err(err),
            Err(err) => {
                tracing::warn!(
                    error = format!("{err:#}"),
                    attempt,
                    "write failed; retrying"
                );
                tokio::time::sleep(delay).await;
                delay = delay.saturating_mul(2);
                attempt += 1;
            }
        }
    }
}

/// Periodically reclaims stream entries stuck in the pending-entries list
/// (see `stream::claim_stale`) and retries each through `process_incident`,
/// acking on success and leaving a repeat failure pending for the next
/// reclaim pass. Runs independently of the stream consumer loop and the
/// hourly sweep -- this is the debounced retry path for a transient
/// per-incident failure, distinct from both. Entries whose incident another
/// loop is still processing are skipped (see `InFlight`).
#[expect(
    clippy::cast_precision_loss,
    reason = "metric gauges take f64, and these counts and timestamps stay far below 2^52"
)]
async fn reclaim_loop(
    enricher: Arc<Enricher>,
    mut redis: ds_runtime::redis_conn::RedisConn,
    interval_secs: u64,
    min_idle_secs: u64,
) {
    let mut interval = ticking_interval(interval_secs);
    let min_idle = Duration::from_secs(min_idle_secs);
    loop {
        interval.tick().await;

        match stream::group_lag(&mut redis).await {
            Ok(Some(lag)) => {
                metrics::gauge!(ds_runtime::metrics::metric_name("enricher_stream_lag"))
                    .set(lag as f64);
            }
            Ok(None) => {}
            Err(err) => tracing::warn!(
                error = format!("{err:#}"),
                "failed to sample stream consumer-group lag"
            ),
        }
        // Incidents that ended (or stopped being retried) drop out of both,
        // so the gauge goes back to 0 and neither map grows forever.
        let now = std::time::Instant::now();
        enricher.mismatch_tracker.prune_at(now);
        enricher.retry_backoff.prune_at(now);
        metrics::gauge!(ds_runtime::metrics::metric_name(
            "enricher_mismatch_incidents"
        ))
        .set(enricher.mismatch_tracker.len() as f64);

        match stream::claim_stale(&mut redis, &enricher.group_cursor, min_idle).await {
            Ok(entries) => {
                if !entries.is_empty() {
                    tracing::info!(
                        count = entries.len(),
                        "reclaimed stale pending entries for retry"
                    );
                }
                for entry_id in process_reclaimed(&enricher, entries).await {
                    if let Err(err) =
                        stream::ack(&mut redis, &enricher.group_cursor, &entry_id).await
                    {
                        tracing::error!(
                            error = format!("{err:#}"),
                            entry_id,
                            "failed to ack reclaimed stream entry"
                        );
                    }
                }
            }
            Err(err) => tracing::error!(
                error = format!("{err:#}"),
                "failed to check for stale pending entries"
            ),
        }
        // An entry unfinished for longer than any retry waits no longer
        // holds the group's restore target down (`SharedCursor::release_abandoned`).
        let abandoned = enricher
            .group_cursor
            .release_abandoned(stream::abandon_cutoff_ms());
        if abandoned > 0 {
            tracing::warn!(
                abandoned,
                "stream entries unfinished past the longest retry backoff no longer hold the \
                 consumer group's restore position; the sweep owns them"
            );
        }
    }
}

/// Retries reclaimed `(entry_id, incident_id)` entries; returns the entry
/// ids to ack. An entry whose incident is in flight elsewhere is neither
/// processed nor acked: re-running it concurrently is exactly the double
/// extraction `InFlight` exists to prevent.
async fn process_reclaimed(enricher: &Enricher, entries: Vec<(String, String)>) -> Vec<String> {
    let mut to_ack = Vec::new();
    for (entry_id, incident_id) in entries {
        match enricher
            .handle_exclusive(latency::Path::Reclaim, &incident_id)
            .await
        {
            Some(true) => to_ack.push(entry_id),
            Some(false) => tracing::warn!(
                entry_id,
                incident_id,
                "reclaimed extraction failed again; will be reclaimed once more after the idle window"
            ),
            None => record_in_flight_skip("reclaim", &incident_id),
        }
    }
    to_ack
}

#[cfg(test)]
#[expect(
    clippy::too_many_lines,
    reason = "test code: scenario tests read top to bottom"
)]
mod tests {
    use sqlx::postgres::PgPoolOptions;
    use wiremock::matchers::{body_string_contains, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    use super::*;

    /// DB2-30: a transient write failure after the three LLM calls is
    /// retried locally, and gives up only after the last attempt.
    #[tokio::test]
    async fn retry_locally_retries_a_failed_write_then_gives_up() {
        let calls = std::sync::atomic::AtomicU32::new(0);
        let result = retry_locally(3, Duration::from_millis(1), || async {
            let n = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
            if n < 3 {
                anyhow::bail!("transient failure {n}")
            }
            Ok(n)
        })
        .await;
        assert_eq!(result.unwrap(), 3, "succeeds on the third attempt");

        let calls = std::sync::atomic::AtomicU32::new(0);
        let result: anyhow::Result<()> = retry_locally(3, Duration::from_millis(1), || async {
            calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            anyhow::bail!("still down")
        })
        .await;
        assert!(result.is_err());
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            3,
            "exactly `attempts` tries, no more"
        );
    }

    /// Finding regression: `sweep_loop`/`reclaim_loop`'s own interval must
    /// be configured with `MissedTickBehavior::Delay`, not the
    /// default `Burst` -- see `ticking_interval`'s own doc for why.
    #[tokio::test]
    async fn ticking_interval_defaults_to_delay_not_burst_on_a_missed_tick() {
        let interval = ticking_interval(60);
        assert_eq!(
            interval.missed_tick_behavior(),
            tokio::time::MissedTickBehavior::Delay,
            "an overrun sweep/reclaim cycle must not burst-fire every missed tick back-to-back"
        );
    }

    async fn test_pool() -> PgPool {
        test_db::pool().await
    }

    fn test_enricher(
        pool: PgPool,
        server: &MockServer,
        model_version: &str,
        carry_forward_noops: bool,
    ) -> Enricher {
        Enricher {
            pool,
            llm: LlmClient::new(
                server.uri(),
                None,
                "test-model".to_string(),
                Duration::from_secs(30),
            ),
            model_version: model_version.to_string(),
            mismatch_tracker: MismatchTracker::default(),
            retry_backoff: RetryBackoff::default(),
            in_flight: InFlight::default(),
            carry_forward_noops,
            batch: None,
            sweep_concurrency: 1,
            group_cursor: stream::SharedCursor::default(),
        }
    }

    /// The full crux of this plan: a primary extraction that exceeds
    /// `MAX_PERIODS` must now (a) still write successfully, and (b) leave
    /// `source_text_hash`/`extraction_model_version` matching the current
    /// text/version -- proving `sweep::incidents_needing_extraction` will
    /// NOT re-select this incident on its next tick (it re-selects only on
    /// a hash or version mismatch, `sweep.rs:27-35`). Before Decision 3,
    /// this incident would fail at `extract_primary` and neither column
    /// would ever be written, reproducing the retry-forever bug this test
    /// exists to close. Mocks all three LLM calls against one wiremock
    /// server, distinguished by each request's `response_format.json_schema.name`
    /// (`"incident_extraction"` / `"adversarial_resolution_check"` /
    /// `"adversarial_severity_check"`, matching `PRIMARY_SCHEMA_NAME`/
    /// `ADVERSARIAL_SCHEMA_NAME/SEVERITY_ADVERSARIAL_SCHEMA_NAME` in llm.rs)
    /// so the primary call can return more than `MAX_PERIODS` periods while
    /// the two adversarial calls return exactly `MAX_PERIODS` verdicts each
    /// -- matching what `extract_primary`'s own truncation guarantees
    /// `process_incident` will actually send them.
    #[tokio::test]
    #[ignore = "requires a live database; run with `cargo test -p enricher process_incident -- --ignored --test-threads=1`"]
    async fn process_incident_writes_successfully_and_advances_hash_and_version_when_primary_extraction_is_truncated()
     {
        let pool = test_pool().await;
        let incident_id = "TEST-ENRICHER-TRUNCATION-1";
        let summary = "Test incident exceeding the period cap";
        let description = "Thirteen distinct facts reported across this incident's lifetime.";

        sqlx::query(
            "INSERT INTO incidents (incident_id, summary, description, operators, affected_stations, priority) \
             VALUES ($1, $2, $3, '{}', '{}', 3) \
             ON CONFLICT (incident_id) DO UPDATE SET summary = EXCLUDED.summary, description = EXCLUDED.description, \
                 source_text_hash = NULL, extraction_model_version = NULL, extracted_periods = NULL",
        )
        .bind(incident_id)
        .bind(summary)
        .bind(description)
        .execute(&pool)
        .await
        .expect("seed fixture incident row");

        let server = MockServer::start().await;
        let over_cap_periods: Vec<serde_json::Value> = (0..(MAX_PERIODS_FOR_TEST + 3))
            .map(|i| {
                serde_json::json!({
                    "scope_description": format!("p{i}"),
                    "date_range": null,
                    "schedule_window": null,
                    "resolution_status": "ongoing",
                    "apparent_severity": "moderate_disruption",
                    "impact_type": null
                })
            })
            .collect();
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .and(body_string_contains("incident_extraction"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "choices": [{ "message": { "content": serde_json::json!({ "category": "signal_failure", "periods": over_cap_periods }).to_string() } }]
            })))
            .mount(&server)
            .await;
        let kept_verdicts: Vec<serde_json::Value> = (0..MAX_PERIODS_FOR_TEST)
            .map(|i| serde_json::json!({ "period_index": i, "scope_description": format!("p{i}"), "resolution_status": "ongoing" }))
            .collect();
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .and(body_string_contains("adversarial_resolution_check"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "choices": [{ "message": { "content": serde_json::json!({ "periods": kept_verdicts }).to_string() } }]
            })))
            .mount(&server)
            .await;
        let kept_severity_verdicts: Vec<serde_json::Value> = (0..MAX_PERIODS_FOR_TEST)
            .map(|i| serde_json::json!({ "period_index": i, "scope_description": format!("p{i}"), "apparent_severity": "moderate_disruption" }))
            .collect();
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .and(body_string_contains("adversarial_severity_check"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "choices": [{ "message": { "content": serde_json::json!({ "periods": kept_severity_verdicts }).to_string() } }]
            })))
            .mount(&server)
            .await;

        let model_version = "test-model@periods-v1";
        let enricher = test_enricher(pool.clone(), &server, model_version, false);

        let ok = process_incident(&enricher, incident_id, latency::Path::Stream).await;
        assert!(
            ok,
            "a truncated-but-successful extraction must return true (ack the entry), not false"
        );

        let row: (Option<String>, Option<String>, Option<serde_json::Value>) = sqlx::query_as(
            "SELECT source_text_hash, extraction_model_version, extracted_periods FROM incidents WHERE incident_id = $1",
        )
        .bind(incident_id)
        .fetch_one(&pool)
        .await
        .expect("fetch written row");
        let expected_hash = common::text_hash::text_hash(summary, description);
        assert_eq!(
            row.0.as_deref(),
            Some(expected_hash.as_str()),
            "source_text_hash must advance even though the extraction was truncated"
        );
        assert_eq!(
            row.1.as_deref(),
            Some(model_version),
            "extraction_model_version must advance even though the extraction was truncated"
        );
        let periods = row.2.expect("extracted_periods must be written");
        assert_eq!(
            periods.as_array().expect("periods is an array").len(),
            MAX_PERIODS_FOR_TEST,
            "the written periods must be the truncated (in-cap) set, not the original over-cap one"
        );

        // The actual retry-forever-loop-is-closed assertion: re-running
        // sweep::incidents_needing_extraction's own comparison against
        // what was just written must NOT re-select this incident.
        let current_hash = common::text_hash::text_hash(summary, description);
        assert!(
            row.0.as_deref() == Some(current_hash.as_str())
                && row.1.as_deref() == Some(model_version),
            "this incident must no longer match sweep::incidents_needing_extraction's re-select condition (sweep.rs:27-35)"
        );

        sqlx::query("DELETE FROM incidents WHERE incident_id = $1")
            .bind(incident_id)
            .execute(&pool)
            .await
            .expect("cleanup");
    }

    /// The output checks on the service path: a severity verdict list that
    /// doesn't echo the periods is asked again once (and the aligned retry
    /// is used), an unsupported `rail_replacement_bus` is cleared and an
    /// end time written as UTC is corrected to the stated UK time.
    #[tokio::test]
    #[ignore = "requires a live database; run with `cargo test -p enricher process_incident -- --ignored --test-threads=1`"]
    async fn process_incident_retries_an_unechoed_verdict_list_and_applies_the_output_checks() {
        let pool = test_pool().await;
        let incident_id = "TEST-ENRICHER-CHECKS-1";
        let summary = "Disruption between Leeds and York expected until 21:00";
        let description = "<p>Disruption is expected until 21:00.</p>\
             <p>Your ticket will be accepted on Arriva bus route 7 between Leeds and York.</p>";
        seed_incident(&pool, incident_id, summary, description).await;
        // The reference time (when this text appeared): a BST afternoon.
        for table in ["incidents", "incident_history"] {
            let column = if table == "incidents" {
                "first_seen_at"
            } else {
                "recorded_at"
            };
            sqlx::query(&format!(
                "UPDATE {table} SET {column} = '2026-09-20T15:00:00Z' WHERE incident_id = $1"
            ))
            .bind(incident_id)
            .execute(&pool)
            .await
            .expect("set the reference time");
        }

        let server = MockServer::start().await;
        let primary = serde_json::json!({
            "category": "signal_failure",
            "periods": [{
                "scope_description": null,
                "date_range": { "from_date": null, "to_date": "2026-09-20T21:00:00Z" },
                "schedule_window": null,
                "resolution_status": "ongoing",
                "apparent_severity": "moderate_disruption",
                "impact_type": "rail_replacement_bus"
            }]
        });
        let reply = |content: serde_json::Value| {
            ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "choices": [{ "message": { "content": content.to_string() } }]
            }))
        };
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .and(body_string_contains("incident_extraction"))
            .respond_with(reply(primary))
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .and(body_string_contains("adversarial_resolution_check"))
            .respond_with(reply(serde_json::json!({ "periods": [
                { "period_index": 0, "scope_description": null, "resolution_status": "ongoing" }
            ]})))
            .mount(&server)
            .await;
        // First severity answer: a placeholder echo; the retry is aligned.
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .and(body_string_contains("adversarial_severity_check"))
            .respond_with(reply(serde_json::json!({ "periods": [
                { "period_index": 0, "scope_description": "x", "apparent_severity": "normal" }
            ]})))
            .up_to_n_times(1)
            .with_priority(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .and(body_string_contains("adversarial_severity_check"))
            .respond_with(reply(serde_json::json!({ "periods": [
                { "period_index": 0, "scope_description": null, "apparent_severity": "moderate_disruption" }
            ]})))
            .mount(&server)
            .await;

        let enricher = test_enricher(pool.clone(), &server, "test-model@periods-v2", false);
        let ok = process_incident(&enricher, incident_id, latency::Path::Stream).await;
        assert!(ok, "the aligned retry must let the extraction complete");
        assert_eq!(server.received_requests().await.unwrap().len(), 4);

        let (periods,): (Option<serde_json::Value>,) =
            sqlx::query_as("SELECT extracted_periods FROM incidents WHERE incident_id = $1")
                .bind(incident_id)
                .fetch_one(&pool)
                .await
                .expect("fetch written row");
        let periods = periods.expect("extracted_periods must be written");
        assert_eq!(periods[0]["impact_type"], serde_json::Value::Null);
        assert_eq!(periods[0]["date_range"]["to_date"], "2026-09-20T20:00:00Z");
        assert_eq!(periods[0]["severity_confidence"], "high");
        cleanup_incident(&pool, incident_id).await;
    }

    // `MAX_PERIODS` itself is private to `llm.rs`; this local alias avoids
    // either making it pub(crate) just for a test fixture or hardcoding
    // the literal `8` twice in a way that would silently desync if
    // Task 5's Axis 2 process ever changes the real constant. Update this
    // alongside `llm::MAX_PERIODS` if that ever happens.
    const MAX_PERIODS_FOR_TEST: usize = 8;

    /// Finding regression: a deterministically-failing incident (here, an
    /// endpoint that always returns malformed content for the primary
    /// pass -- indistinguishable, from `process_incident`'s point of view,
    /// from a model that can never parse this particular text) must stop
    /// costing an LLM call on every single attempt. The first two attempts
    /// against unchanged text (the original call, plus one retry) still
    /// reach the endpoint -- `RetryBackoff` never delays the first failure,
    /// so a genuinely transient blip keeps retrying at the caller's normal
    /// cadence -- but the THIRD attempt, still against the same
    /// unchanged text, must be skipped locally without another request,
    /// proving the backoff actually suppresses the wasted call rather than
    /// merely logging about it.
    #[tokio::test]
    #[ignore = "requires a live database; run with `cargo test -p enricher process_incident -- --ignored --test-threads=1`"]
    async fn process_incident_backs_off_a_second_consecutive_deterministic_failure_without_another_llm_call()
     {
        let pool = test_pool().await;
        let incident_id = "TEST-ENRICHER-BACKOFF-1";
        let summary = "Test incident whose extraction can never succeed";
        let description = "Deliberately triggers a malformed primary-pass response every time.";

        sqlx::query(
            "INSERT INTO incidents (incident_id, summary, description, operators, affected_stations, priority) \
             VALUES ($1, $2, $3, '{}', '{}', 3) \
             ON CONFLICT (incident_id) DO UPDATE SET summary = EXCLUDED.summary, description = EXCLUDED.description, \
                 source_text_hash = NULL, extraction_model_version = NULL, extracted_periods = NULL",
        )
        .bind(incident_id)
        .bind(summary)
        .bind(description)
        .execute(&pool)
        .await
        .expect("seed fixture incident row");

        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/chat/completions"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "choices": [{ "message": { "content": "not valid json" } }]
            })))
            .mount(&server)
            .await;

        let model_version = "test-model@periods-v1";
        let enricher = test_enricher(pool.clone(), &server, model_version, false);

        for attempt in 1..=2 {
            let ok = process_incident(&enricher, incident_id, latency::Path::Stream).await;
            assert!(!ok, "a malformed response must never be treated as success");
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                attempt,
                "attempt {attempt} against unchanged text must still reach the endpoint -- only \
                 a SECOND consecutive failure starts backing off later attempts, not this one"
            );
        }

        // Third attempt, same unchanged text: `RetryBackoff` must now skip
        // it locally -- the request count must stay at 2, not become 3.
        let ok = process_incident(&enricher, incident_id, latency::Path::Stream).await;
        assert!(!ok, "a backed-off attempt still has nothing to ack");
        assert_eq!(
            server.received_requests().await.unwrap().len(),
            2,
            "a third attempt against the same still-failing text must be backed off locally, \
             not spend another LLM call reproducing the identical deterministic failure"
        );

        sqlx::query("DELETE FROM incidents WHERE incident_id = $1")
            .bind(incident_id)
            .execute(&pool)
            .await
            .expect("cleanup");
    }

    // -- In-flight dedupe across the stream, sweep and reclaim loops --

    /// A pool that never connects (nothing listens on port 1). Anything
    /// that reaches the DB fails fast, so a test using it proves the
    /// in-flight skip happens before any DB (or LLM) work.
    fn unreachable_pool() -> PgPool {
        PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(500))
            .connect_lazy("postgres://nobody@127.0.0.1:1/none")
            .expect("a lazy pool never connects at construction")
    }

    #[test]
    fn mismatch_tracker_counts_per_text_and_forgets_ended_incidents() {
        let tracker = MismatchTracker::default();
        let t0 = std::time::Instant::now();
        assert_eq!(tracker.record_failure_at("A", "h1", t0), 1);
        assert_eq!(tracker.record_failure_at("A", "h1", t0), 2);
        // A new text starts the count again.
        assert_eq!(tracker.record_failure_at("A", "h2", t0), 1);
        let t1 = t0 + Duration::from_secs(3600);
        assert_eq!(tracker.record_failure_at("B", "h1", t1), 1);
        assert_eq!(tracker.len(), 2);

        // Still within the window: kept.
        tracker.prune_at(t0 + MISMATCH_FORGET_AFTER.saturating_sub(Duration::from_secs(1)));
        assert_eq!(tracker.len(), 2);
        // A's last failure has aged out; B's (an hour later) hasn't.
        tracker.prune_at(t0 + MISMATCH_FORGET_AFTER);
        assert_eq!(tracker.len(), 1);
        assert_eq!(tracker.record_failure_at("B", "h1", t1), 2);
        tracker.prune_at(t1 + MISMATCH_FORGET_AFTER);
        assert_eq!(tracker.len(), 0, "the gauge goes back to 0");
    }

    #[test]
    fn in_flight_claim_is_exclusive_and_released_on_drop() {
        let in_flight = InFlight::default();
        let claim = in_flight.try_claim("A").expect("first claim");
        assert!(in_flight.try_claim("A").is_none(), "A is already claimed");
        let other = in_flight.try_claim("B").expect("other ids are independent");
        drop(claim);
        assert!(in_flight.try_claim("A").is_some(), "released on drop");
        drop(other);
        assert!(in_flight.ids.lock().unwrap().is_empty());
    }

    /// `claim_within` gets a claim released while it waits, and gives up
    /// once `wait` has passed.
    #[tokio::test]
    async fn claim_within_waits_for_a_short_holder() {
        let in_flight = Arc::new(InFlight::default());
        let held = Arc::new(tokio::sync::Notify::new());
        let holder = {
            let in_flight = Arc::clone(&in_flight);
            let held = Arc::clone(&held);
            tokio::spawn(async move {
                let _claim = in_flight.try_claim("A").unwrap();
                held.notify_one();
                tokio::time::sleep(Duration::from_millis(200)).await;
            })
        };
        held.notified().await;
        assert!(in_flight.try_claim("A").is_none());
        assert!(
            in_flight
                .claim_within("A", Duration::from_secs(10))
                .await
                .is_some(),
            "claimed once the holder let go"
        );
        holder.await.unwrap();

        let _claim = in_flight.try_claim("B").unwrap();
        let start = tokio::time::Instant::now();
        assert!(
            in_flight
                .claim_within("B", Duration::from_millis(150))
                .await
                .is_none()
        );
        assert!(start.elapsed() >= Duration::from_millis(150));
    }

    #[tokio::test]
    async fn in_flight_claim_is_released_when_the_owning_future_is_dropped() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(30)))
            .mount(&server)
            .await;
        let enricher = test_enricher(unreachable_pool(), &server, "m@v", false);
        let claimed = async {
            let _claim = enricher.in_flight.try_claim("A").unwrap();
            std::future::pending::<()>().await;
        };
        // Cancelled mid-"extraction" (e.g. the task is aborted).
        let _ = tokio::time::timeout(Duration::from_millis(10), claimed).await;
        assert!(enricher.in_flight.try_claim("A").is_some());
    }

    /// Overlap fix: the sweep must not re-run an incident another loop is
    /// already processing. With "A" claimed, the sweep skips it (no DB, no
    /// LLM) and still attempts "B".
    #[tokio::test]
    async fn sweep_skips_incidents_in_flight_in_another_loop() {
        let server = MockServer::start().await;
        let enricher = test_enricher(unreachable_pool(), &server, "m@v", false);
        let claim = enricher.in_flight.try_claim("A").unwrap();

        let skipped = sweep_ids(&enricher, &["A".to_string(), "B".to_string()]).await;
        assert_eq!(skipped, 1, "only the in-flight incident is skipped");
        assert!(server.received_requests().await.unwrap().is_empty());
        assert!(
            enricher.in_flight.try_claim("B").is_some(),
            "the sweep's own claim on B was released after its attempt"
        );

        drop(claim);
        assert_eq!(sweep_ids(&enricher, &["A".to_string()]).await, 0);
    }

    /// Overlap fix: reclaim hands back an entry the stream loop is still
    /// processing once the attempt outlasts `RECLAIM_MIN_IDLE_SECS`. It must
    /// neither re-run it nor ack it (the holder acks on success; otherwise a
    /// later reclaim pass retries it).
    #[tokio::test]
    async fn reclaim_neither_processes_nor_acks_an_in_flight_incident() {
        let server = MockServer::start().await;
        let enricher = test_enricher(unreachable_pool(), &server, "m@v", false);
        let _claim = enricher.in_flight.try_claim("A").unwrap();

        let to_ack = process_reclaimed(
            &enricher,
            vec![
                ("1-0".to_string(), "A".to_string()),
                ("2-0".to_string(), "B".to_string()),
            ],
        )
        .await;
        // "B" was attempted (and failed on the unreachable DB), "A" skipped:
        // neither is acked.
        assert!(to_ack.is_empty(), "{to_ack:?}");
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn stream_entry_is_left_pending_when_its_incident_is_in_flight() {
        let server = MockServer::start().await;
        let enricher = test_enricher(unreachable_pool(), &server, "m@v", false);
        let _claim = enricher.in_flight.try_claim("A").unwrap();
        assert!(!process_stream_entry(&enricher, "1-0", "A").await);
        assert!(server.received_requests().await.unwrap().is_empty());
    }

    /// The latency metric times a new text from when it was first seen,
    /// and skips a model/prompt-version re-run over the extracted text.
    #[test]
    fn text_seen_at_only_for_a_text_not_yet_extracted() {
        let seen: chrono::DateTime<chrono::Utc> = "2026-10-09T08:00:00Z".parse().unwrap();
        assert_eq!(
            text_seen_at(None, "new", seen),
            Some(seen),
            "first extraction"
        );
        assert_eq!(
            text_seen_at(Some("old"), "new", seen),
            Some(seen),
            "text change"
        );
        assert_eq!(text_seen_at(Some("new"), "new", seen), None, "same text");
    }

    #[test]
    fn llm_duration_buckets_extend_past_the_configured_timeout() {
        let default = llm_duration_buckets(300);
        assert_eq!(default.last(), Some(&1200.0));
        assert!(default.contains(&600.0));
        let gateway = llm_duration_buckets(320);
        assert!(gateway.contains(&320.0) && gateway.contains(&640.0) && gateway.contains(&1280.0));
        assert!(gateway.windows(2).all(|w| w[0] < w[1]), "{gateway:?}");
    }

    // -- DB-gated: reclaim/in-flight and carry-forward end to end --

    async fn seed_incident(pool: &PgPool, incident_id: &str, summary: &str, description: &str) {
        sqlx::query("DELETE FROM incident_history WHERE incident_id = $1")
            .bind(incident_id)
            .execute(pool)
            .await
            .expect("clear history");
        sqlx::query(
            "INSERT INTO incidents (incident_id, summary, description, operators, affected_stations, priority) \
             VALUES ($1, $2, $3, '{}', '{}', 3) \
             ON CONFLICT (incident_id) DO UPDATE SET summary = EXCLUDED.summary, description = EXCLUDED.description, \
                 source_text_hash = NULL, extraction_model_version = NULL, extracted_periods = NULL, \
                 extracted_category = NULL, is_cleared = false",
        )
        .bind(incident_id)
        .bind(summary)
        .bind(description)
        .execute(pool)
        .await
        .expect("seed fixture incident row");
        sqlx::query(
            "INSERT INTO incident_history (incident_id, summary, description, operators, affected_stations, is_planned, priority) \
             VALUES ($1, $2, $3, '{}', '{}', false, 3)",
        )
        .bind(incident_id)
        .bind(summary)
        .bind(description)
        .execute(pool)
        .await
        .expect("seed history row");
    }

    async fn cleanup_incident(pool: &PgPool, incident_id: &str) {
        for table in ["incident_history", "incidents"] {
            sqlx::query(&format!("DELETE FROM {table} WHERE incident_id = $1"))
                .bind(incident_id)
                .execute(pool)
                .await
                .expect("cleanup");
        }
    }

    /// Mounts a one-period answer for all three passes.
    async fn mount_flat_extraction(server: &MockServer) {
        mount_flat_extraction_delayed(server, Duration::ZERO).await;
    }

    /// [`mount_flat_extraction`], each answer `delay` late.
    async fn mount_flat_extraction_delayed(server: &MockServer, delay: Duration) {
        let answers = [
            (
                "incident_extraction",
                serde_json::json!({ "category": "signal_failure", "periods": [{
                    "scope_description": null, "date_range": null, "schedule_window": null,
                    "resolution_status": "ongoing", "apparent_severity": "moderate_disruption",
                    "impact_type": null }] }),
            ),
            (
                "adversarial_resolution_check",
                serde_json::json!({ "periods": [{ "period_index": 0, "scope_description": null,
                    "resolution_status": "ongoing" }] }),
            ),
            (
                "adversarial_severity_check",
                serde_json::json!({ "periods": [{ "period_index": 0, "scope_description": null,
                    "apparent_severity": "moderate_disruption" }] }),
            ),
        ];
        for (schema, content) in answers {
            Mock::given(method("POST"))
                .and(path("/chat/completions"))
                .and(body_string_contains(schema))
                .respond_with(
                    ResponseTemplate::new(200)
                        .set_body_json(serde_json::json!({
                            "choices": [{ "message": { "content": content.to_string() } }]
                        }))
                        .set_delay(delay),
                )
                .mount(server)
                .await;
        }
    }

    /// The output checks' counters are on `/metrics` at 0 from startup,
    /// every label combination, before any check has fired.
    #[test]
    fn output_check_counters_are_registered_at_zero() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _guard = metrics::set_default_local_recorder(&recorder);
        register_check_metrics();
        let rendered = handle.render();
        let mut want =
            vec!["distant_signal_enricher_rail_replacement_downgrades_total 0".to_string()];
        for call in ["resolution_adversarial", "severity_adversarial"] {
            for kind in ["count", "echo"] {
                for result in ["recovered", "failed"] {
                    want.push(format!(
                        "distant_signal_enricher_adversarial_echo_mismatches_total{{call=\"{call}\",kind=\"{kind}\",result=\"{result}\"}} 0"
                    ));
                }
            }
        }
        for action in ["corrected", "dropped", "flagged"] {
            want.push(format!(
                "distant_signal_enricher_end_time_checks_total{{action=\"{action}\"}} 0"
            ));
        }
        for action in ["corrected", "flagged"] {
            want.push(format!(
                "distant_signal_enricher_period_year_checks_total{{action=\"{action}\"}} 0"
            ));
        }
        for line in &want {
            assert!(rendered.lines().any(|l| l == line), "{line}\n{rendered}");
        }
        // The label sets are the code's own.
        let kinds = [
            combine::EchoMismatch::Count {
                periods: 1,
                verdicts: 2,
            }
            .label(),
            combine::EchoMismatch::Echo { period_index: 0 }.label(),
        ];
        assert_eq!(kinds, combine::EchoMismatch::LABELS);
        assert_eq!(
            checks::EndTimeAction::ALL.map(checks::EndTimeAction::label),
            ["corrected", "dropped", "flagged"]
        );
        assert_eq!(
            checks::YearAction::ALL.map(checks::YearAction::label),
            ["corrected", "flagged"]
        );
    }

    #[test]
    fn sweep_concurrency_is_llm_max_in_flight_or_one() {
        assert_eq!(sweep_concurrency(None), 1);
        assert_eq!(sweep_concurrency(Some(0)), 1);
        assert_eq!(sweep_concurrency(Some(3)), 3);
    }

    /// The sweep's driver runs every attempt, never more than `limit` at
    /// once, and does reach `limit` when there is enough work.
    #[tokio::test]
    async fn count_concurrently_caps_and_fills_the_limit() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        for (count, limit) in [(10, 3), (2, 3), (5, 1)] {
            let ids: Vec<String> = (0..count).map(|i| format!("I{i}")).collect();
            let (current, peak, seen) = (
                AtomicUsize::new(0),
                AtomicUsize::new(0),
                Mutex::new(Vec::new()),
            );
            let (current, peak, seen) = (&current, &peak, &seen);
            let attempts: Vec<_> = ids
                .iter()
                .map(|id| async move {
                    let now = current.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    current.fetch_sub(1, Ordering::SeqCst);
                    seen.lock().unwrap().push(id.clone());
                    id.trim_start_matches('I').parse::<usize>().unwrap() % 2 == 1
                })
                .collect();
            let odd = count_concurrently(attempts, limit).await;
            assert_eq!(
                peak.load(Ordering::SeqCst),
                limit.min(count),
                "{count} ids, limit {limit}"
            );
            let mut seen = seen.lock().unwrap().clone();
            seen.sort();
            let mut want = ids.clone();
            want.sort();
            assert_eq!(seen, want, "every id runs exactly once");
            assert_eq!(odd, count / 2, "the trues are counted");
        }
    }

    /// With concurrency, a busy incident is still skipped (no DB, no LLM)
    /// and the others are still attempted and released.
    #[tokio::test]
    async fn concurrent_sweep_still_skips_in_flight_incidents() {
        let server = MockServer::start().await;
        let mut enricher = test_enricher(unreachable_pool(), &server, "m@v", false);
        enricher.sweep_concurrency = 3;
        let _claim = enricher.in_flight.try_claim("B").unwrap();
        let ids: Vec<String> = ["A", "B", "C", "D"].map(str::to_string).to_vec();
        assert_eq!(sweep_ids(&enricher, &ids).await, 1);
        assert!(server.received_requests().await.unwrap().is_empty());
        for id in ["A", "C", "D"] {
            assert!(
                enricher.in_flight.try_claim(id).is_some(),
                "{id} was released"
            );
        }
    }

    /// With a real DB: a burst of stale incidents is extracted
    /// `LLM_MAX_IN_FLIGHT` at a time (never more), every one written; an
    /// incident already in flight elsewhere is skipped. Counts claims rather
    /// than wall-clock time, so a loaded CI runner can't flake it.
    #[tokio::test]
    #[ignore = "requires a live database; run with `cargo test -p enricher concurrent_sweep -- --ignored --test-threads=1`"]
    async fn concurrent_sweep_extracts_a_burst_in_parallel() {
        let pool = test_pool().await;
        let ids: Vec<String> = (0..6)
            .map(|i| format!("TEST-ENRICHER-CONCURRENT-SWEEP-{i}"))
            .collect();
        let busy = "TEST-ENRICHER-CONCURRENT-SWEEP-BUSY";
        for (i, id) in ids.iter().enumerate() {
            seed_incident(&pool, id, &format!("Signal failure {i}"), "Lines closed.").await;
        }
        seed_incident(&pool, busy, "Points failure", "Lines closed.").await;
        let server = MockServer::start().await;
        let delay = Duration::from_millis(400);
        mount_flat_extraction_delayed(&server, delay).await;
        let model_version = "test-model@periods-v2";
        let mut enricher = test_enricher(pool.clone(), &server, model_version, false);
        enricher.llm = enricher.llm.with_provider_policy(llm::ProviderPolicy {
            max_in_flight: Some(3),
            ..llm::ProviderPolicy::default()
        });
        enricher.sweep_concurrency = sweep_concurrency(Some(3));
        let claim = enricher.in_flight.try_claim(busy).unwrap();

        let mut all = ids.clone();
        all.push(busy.to_string());
        // Samples how many incidents hold an `InFlight` claim (the busy
        // one included) while the sweep runs.
        let done = std::sync::atomic::AtomicBool::new(false);
        let watch = async {
            let mut peak = 0;
            while !done.load(std::sync::atomic::Ordering::SeqCst) {
                peak = peak.max(enricher.in_flight.ids.lock().unwrap().len());
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            peak
        };
        let sweep = async {
            let skipped = sweep_ids(&enricher, &all).await;
            done.store(true, std::sync::atomic::Ordering::SeqCst);
            skipped
        };
        let (skipped, peak) = tokio::join!(sweep, watch);
        drop(claim);

        assert_eq!(skipped, 1, "only the in-flight incident is skipped");
        assert_eq!(
            server.received_requests().await.unwrap().len(),
            3 * ids.len()
        );
        for id in &ids {
            let (hash, version): (Option<String>, Option<String>) = sqlx::query_as(
                "SELECT source_text_hash, extraction_model_version FROM incidents \
                 WHERE incident_id = $1",
            )
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert!(hash.is_some(), "{id} was written");
            assert_eq!(version.as_deref(), Some(model_version));
        }
        // Each extraction takes at least 3 x 400 ms, so the 10 ms sampler
        // sees three at once (plus the busy claim), and never more.
        assert_eq!(peak, 3 + 1, "three sweep extractions at once, plus busy");

        for id in ids.iter().map(String::as_str).chain([busy]) {
            cleanup_incident(&pool, id).await;
        }
    }

    /// With a real DB: an already-extracted incident's reclaimed entry is
    /// acked with no LLM call, while an in-flight incident's entry is left
    /// pending and never extracted a second time.
    #[tokio::test]
    #[ignore = "requires a live database; run with `cargo test -p enricher reclaim -- --ignored --test-threads=1`"]
    async fn reclaim_acks_finished_entries_and_skips_in_flight_ones() {
        let pool = test_pool().await;
        let (done, busy) = ("TEST-ENRICHER-RECLAIM-DONE", "TEST-ENRICHER-RECLAIM-BUSY");
        let server = MockServer::start().await;
        mount_flat_extraction(&server).await;
        let model_version = "test-model@periods-v2";
        let enricher = test_enricher(pool.clone(), &server, model_version, false);
        seed_incident(&pool, done, "Signal failure", "Lines closed.").await;
        seed_incident(&pool, busy, "Points failure", "Lines closed.").await;
        assert!(
            process_incident(&enricher, done, latency::Path::Stream).await,
            "first extraction"
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 3);

        let claim = enricher.in_flight.try_claim(busy).unwrap();
        let to_ack = process_reclaimed(
            &enricher,
            vec![
                ("1-0".to_string(), done.to_string()),
                ("2-0".to_string(), busy.to_string()),
            ],
        )
        .await;
        assert_eq!(to_ack, ["1-0"], "done is acked, busy is left pending");
        assert_eq!(
            server.received_requests().await.unwrap().len(),
            3,
            "neither entry cost another LLM call"
        );

        drop(claim);
        let to_ack =
            process_reclaimed(&enricher, vec![("2-0".to_string(), busy.to_string())]).await;
        assert_eq!(
            to_ack,
            ["2-0"],
            "once released, a later pass processes and acks it"
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 6);

        cleanup_incident(&pool, done).await;
        cleanup_incident(&pool, busy).await;
    }

    /// The stored cause is the text's, not the model's (the mock always says
    /// `signal_failure`): overruled by a stated cause, `other` where no
    /// version states one, kept from the last version that did, and
    /// corrected by the closing text without an LLM call.
    #[tokio::test]
    #[ignore = "requires a live database; run with `cargo test -p enricher stored_cause -- --ignored --test-threads=1`"]
    async fn the_stored_cause_is_the_one_the_text_states() {
        let pool = test_pool().await;
        let server = MockServer::start().await;
        mount_flat_extraction(&server).await;
        let enricher = test_enricher(pool.clone(), &server, "test-model@periods-v2", false);
        let id = "TEST-ENRICHER-STORED-CAUSE-1";
        let stored = async || -> Option<String> {
            sqlx::query_scalar("SELECT extracted_category FROM incidents WHERE incident_id = $1")
                .bind(id)
                .fetch_one(&pool)
                .await
                .unwrap()
        };
        let update = async |description: &str, cleared: bool| {
            sqlx::query(
                "UPDATE incidents SET description = $2, is_cleared = $3 WHERE incident_id = $1",
            )
            .bind(id)
            .bind(description)
            .bind(cleared)
            .execute(&pool)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO incident_history (incident_id, summary, description, operators, \
                     affected_stations, is_planned, priority, is_cleared) \
                 SELECT incident_id, summary, description, operators, affected_stations, \
                     is_planned, priority, is_cleared FROM incidents WHERE incident_id = $1",
            )
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
            assert!(process_incident(&enricher, id, latency::Path::Stream).await);
        };

        seed_incident(&pool, id, "Disruption at Ambridge", "Lines are blocked.").await;
        assert!(process_incident(&enricher, id, latency::Path::Stream).await);
        assert_eq!(stored().await.as_deref(), Some("other"));

        update("A person has been hit by a train.", false).await;
        assert_eq!(stored().await.as_deref(), Some("person_hit_by_train"));

        update("The emergency services have finished their work.", false).await;
        assert_eq!(stored().await.as_deref(), Some("person_hit_by_train"));

        let calls = server.received_requests().await.unwrap().len();
        update("This has now ended.", true).await;
        assert_eq!(stored().await.as_deref(), Some("person_hit_by_train"));
        update("Disruption caused by a broken down train has ended.", true).await;
        assert_eq!(stored().await.as_deref(), Some("train_fault"));
        cleanup_incident(&pool, id).await;

        // A guess no version supports goes when the closing text is read.
        seed_incident(&pool, id, "Disruption at Ambridge", "This has now ended.").await;
        sqlx::query(
            "UPDATE incidents SET is_cleared = true, extracted_category = 'trespass' \
             WHERE incident_id = $1",
        )
        .bind(id)
        .execute(&pool)
        .await
        .unwrap();
        assert!(process_incident(&enricher, id, latency::Path::Stream).await);
        assert_eq!(stored().await.as_deref(), Some("other"));
        assert_eq!(server.received_requests().await.unwrap().len(), calls);
        cleanup_incident(&pool, id).await;
    }

    /// Carry-forward end to end: a semantic no-op text change makes 0 LLM
    /// requests and advances `source_text_hash` with the flag on, and runs
    /// the full 3-call extraction with it off.
    #[tokio::test]
    #[ignore = "requires a live database; run with `cargo test -p enricher carry_forward -- --ignored --test-threads=1`"]
    async fn carry_forward_skips_the_llm_for_a_semantic_noop_only_when_enabled() {
        let pool = test_pool().await;
        let incident_id = "TEST-ENRICHER-CARRY-FORWARD-1";
        let summary = "Signal failure at Crewe";
        let (old_description, new_description) =
            ("<p>Lines are closed.</p>", "<h4>Lines   are closed</h4>");
        let model_version = "test-model@periods-v2";

        for carry_forward in [true, false] {
            let server = MockServer::start().await;
            mount_flat_extraction(&server).await;
            let enricher = test_enricher(pool.clone(), &server, model_version, carry_forward);
            seed_incident(&pool, incident_id, summary, old_description).await;
            assert!(
                process_incident(&enricher, incident_id, latency::Path::Stream).await,
                "initial extraction"
            );
            assert_eq!(server.received_requests().await.unwrap().len(), 3);
            let before: (Option<String>, Option<chrono::DateTime<chrono::Utc>>) = sqlx::query_as(
                "SELECT extracted_category, extracted_at FROM incidents WHERE incident_id = $1",
            )
            .bind(incident_id)
            .fetch_one(&pool)
            .await
            .unwrap();

            // The feed re-renders the same text with different markup.
            sqlx::query("UPDATE incidents SET description = $2 WHERE incident_id = $1")
                .bind(incident_id)
                .bind(new_description)
                .execute(&pool)
                .await
                .unwrap();
            assert!(process_incident(&enricher, incident_id, latency::Path::Stream).await);

            let expected_calls = if carry_forward { 3 } else { 6 };
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                expected_calls,
                "carry_forward={carry_forward}"
            );
            let after: (
                Option<String>,
                Option<String>,
                Option<chrono::DateTime<chrono::Utc>>,
            ) = sqlx::query_as(
                "SELECT source_text_hash, extracted_category, extracted_at FROM incidents \
                     WHERE incident_id = $1",
            )
            .bind(incident_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(
                after.0.as_deref(),
                Some(common::text_hash::text_hash(summary, new_description).as_str()),
                "the hash advances either way"
            );
            assert_eq!(after.1, before.0);
            if carry_forward {
                assert_eq!(
                    after.2, before.1,
                    "extracted_at still says when the LLM last ran"
                );
            }
        }
        cleanup_incident(&pool, incident_id).await;
    }

    // -- Batch-only mode --

    /// With a real DB (2026-10-12): a cleared incident is acknowledged with
    /// no LLM call on every path, deferring modes included, and is left
    /// unextracted; once reopened, the same entry is extracted.
    #[tokio::test]
    #[ignore = "requires a live database; run with `cargo test -p enricher cleared -- --ignored --test-threads=1`"]
    async fn a_cleared_incident_is_acked_without_extraction_until_it_reopens() {
        let pool = test_pool().await;
        let incident_id = "TEST-ENRICHER-CLEARED";
        seed_incident(
            &pool,
            incident_id,
            "CLEARED: Disruption between Woking and Guildford",
            "Disruption between Woking and Guildford has now ended.",
        )
        .await;
        sqlx::query("UPDATE incidents SET is_cleared = true WHERE incident_id = $1")
            .bind(incident_id)
            .execute(&pool)
            .await
            .expect("clear the fixture");
        let server = MockServer::start().await;
        mount_flat_extraction(&server).await;
        let model_version = "test-model@periods-v2";

        let normal = test_enricher(pool.clone(), &server, model_version, false);
        assert!(matches!(
            preflight(&normal, incident_id, latency::Path::Stream).await,
            Preflight::Done(true)
        ));
        assert!(process_incident(&normal, incident_id, latency::Path::Stream).await);
        assert!(process_incident(&normal, incident_id, latency::Path::Reclaim).await);
        for mode in [config::LlmMode::Batch, config::LlmMode::BatchOnly] {
            let deferring = batch_mode_enricher(pool.clone(), &server, model_version, mode);
            assert!(deferring.defers_stream());
            assert!(
                process_stream_entry(&deferring, "1-0", incident_id).await,
                "{mode:?}: acked, not deferred"
            );
        }
        assert!(
            server.received_requests().await.unwrap().is_empty(),
            "no LLM call for a cleared incident"
        );
        let stored: Option<String> =
            sqlx::query_scalar("SELECT source_text_hash FROM incidents WHERE incident_id = $1")
                .bind(incident_id)
                .fetch_one(&pool)
                .await
                .expect("hash");
        assert_eq!(stored, None, "nothing written for the cleared text");

        sqlx::query("UPDATE incidents SET is_cleared = false WHERE incident_id = $1")
            .bind(incident_id)
            .execute(&pool)
            .await
            .expect("reopen the fixture");
        assert!(process_incident(&normal, incident_id, latency::Path::Stream).await);
        assert!(
            !server.received_requests().await.unwrap().is_empty(),
            "the reopened incident is extracted"
        );
        let stored: Option<String> =
            sqlx::query_scalar("SELECT source_text_hash FROM incidents WHERE incident_id = $1")
                .bind(incident_id)
                .fetch_one(&pool)
                .await
                .expect("hash");
        assert!(stored.is_some(), "the extraction was written");
        cleanup_incident(&pool, incident_id).await;
    }

    fn batch_mode_enricher(
        pool: PgPool,
        server: &MockServer,
        model_version: &str,
        mode: config::LlmMode,
    ) -> Enricher {
        let mut enricher = test_enricher(pool, server, model_version, false);
        enricher.llm = LlmClient::new(
            server.uri(),
            Some("sk-ant-test".to_string()),
            "claude-haiku-5-5".to_string(),
            Duration::from_secs(30),
        )
        .with_anthropic(llm::anthropic::AnthropicSettings::default());
        enricher.batch = Some(batch::BatchSettings {
            min_items: if mode == config::LlmMode::BatchOnly {
                1
            } else {
                20
            },
            max_items: 2000,
            poll_interval: Duration::from_secs(60),
            mode,
        });
        enricher
    }

    /// The deferral decision never runs an extraction: a text that needs
    /// the LLM is acknowledged (left stale for the sweep), and a preflight that
    /// already decided keeps its answer.
    #[test]
    fn batch_only_defers_what_needs_the_llm_and_keeps_preflight_answers() {
        let prepared = Prepared {
            incident_id: "A".to_string(),
            text_hash: "h".to_string(),
            summary: "s".to_string(),
            description: "d".to_string(),
            reference_date: chrono::Utc::now(),
            churn_baseline: None,
            edit_class: None,
            text_seen_at: None,
        };
        assert!(deferred_outcome(
            "stream",
            "A",
            &Preflight::Extract(prepared)
        ));
        assert!(deferred_outcome("reclaim", "A", &Preflight::Done(true)));
        assert!(!deferred_outcome("stream", "A", &Preflight::Done(false)));
    }

    /// The in-flight skip still applies in the deferring modes, before any
    /// DB or LLM work; `normal`'s `LLM_SWEEP_MODE=batch` does not defer.
    #[tokio::test]
    async fn deferring_stream_entry_respects_the_in_flight_skip() {
        let server = MockServer::start().await;
        for mode in [config::LlmMode::Batch, config::LlmMode::BatchOnly] {
            let enricher = batch_mode_enricher(unreachable_pool(), &server, "m@v", mode);
            assert!(enricher.defers_stream());
            let _claim = enricher.in_flight.try_claim("A").unwrap();
            assert!(!process_stream_entry(&enricher, "1-0", "A").await);
        }
        assert!(server.received_requests().await.unwrap().is_empty());
        let normal =
            batch_mode_enricher(unreachable_pool(), &server, "m@v", config::LlmMode::Normal);
        assert!(!normal.defers_stream());
    }

    /// With a real DB: in batch-only mode the stream loop and reclaim ACK a
    /// stale incident with no LLM call and leave it stale; the sweep then
    /// submits it, alone, as a primary Message Batch; a second sweep skips
    /// it (same text in flight) and a text change is submitted again.
    #[tokio::test]
    #[ignore = "requires a live database; run with `cargo test -p enricher batch_only -- --ignored --test-threads=1`"]
    async fn batch_only_defers_stream_work_and_the_sweep_batches_a_single_incident() {
        let pool = test_pool().await;
        let incident_id = "TEST-ENRICHER-BATCH-ONLY";
        let cleanup_batches =
            "DELETE FROM enricher_llm_batches WHERE batch_id LIKE 'msgbatch_test_batch_only_%'";
        sqlx::query(cleanup_batches).execute(&pool).await.unwrap();
        seed_incident(&pool, incident_id, "Signal failure", "Lines closed.").await;
        let server = MockServer::start().await;
        for n in 1..=2 {
            Mock::given(method("POST"))
                .and(path("/messages/batches"))
                .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "id": format!("msgbatch_test_batch_only_{n}"),
                    "processing_status": "in_progress"
                })))
                .up_to_n_times(1)
                .mount(&server)
                .await;
        }
        let model_version = "claude-haiku-5-5@periods-v2";
        let enricher = batch_mode_enricher(
            pool.clone(),
            &server,
            model_version,
            config::LlmMode::BatchOnly,
        );

        assert!(process_stream_entry(&enricher, "1-0", incident_id).await);
        assert_eq!(
            process_reclaimed(
                &enricher,
                vec![("2-0".to_string(), incident_id.to_string())]
            )
            .await,
            ["2-0"]
        );
        assert!(
            server.received_requests().await.unwrap().is_empty(),
            "batch-only: no LLM call from the stream loop or reclaim"
        );
        let stored: (Option<String>,) =
            sqlx::query_as("SELECT source_text_hash FROM incidents WHERE incident_id = $1")
                .bind(incident_id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(stored.0, None, "still stale, for the sweep");

        let settings = enricher.batch.clone().unwrap();
        let left =
            batch::sweep_with_batches(&enricher, &settings, vec![incident_id.to_string()]).await;
        assert!(left.is_empty(), "nothing for the synchronous path");
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].url.path(), "/messages/batches");
        let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
        let sent = body["requests"].as_array().unwrap();
        assert_eq!(sent.len(), 1, "a single stale incident is a batch");
        assert_eq!(sent[0]["custom_id"], "p-0");
        let rows: Vec<(String,)> = sqlx::query_as(
            "SELECT batch_id FROM enricher_llm_batches WHERE batch_id LIKE 'msgbatch_test_batch_only_%'",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(rows, [("msgbatch_test_batch_only_1".to_string(),)]);

        // Same text, already in flight: not submitted again.
        batch::sweep_with_batches(&enricher, &settings, vec![incident_id.to_string()]).await;
        assert_eq!(server.received_requests().await.unwrap().len(), 1);

        // The text changed while its batch is pending: submitted again now
        // (the old batch's result will fail the stale-text guard).
        sqlx::query("UPDATE incidents SET description = 'Lines reopened.' WHERE incident_id = $1")
            .bind(incident_id)
            .execute(&pool)
            .await
            .unwrap();
        batch::sweep_with_batches(&enricher, &settings, vec![incident_id.to_string()]).await;
        assert_eq!(server.received_requests().await.unwrap().len(), 2);

        sqlx::query(cleanup_batches).execute(&pool).await.unwrap();
        cleanup_incident(&pool, incident_id).await;
    }

    /// With a real DB, `LLM_MODE=batch`: the stream loop defers (no LLM
    /// call); a sweep that finds fewer than `LLM_BATCH_MIN_ITEMS` hands them
    /// to the synchronous path, which extracts them in the same sweep; 20 or
    /// more are submitted as one batch.
    #[tokio::test]
    #[ignore = "requires a live database; run with `cargo test -p enricher llm_mode_batch -- --ignored --test-threads=1`"]
    async fn llm_mode_batch_defers_then_syncs_a_small_set_and_batches_twenty() {
        let pool = test_pool().await;
        let prefix = "TEST-ENRICHER-LLM-MODE-BATCH-";
        let cleanup_batches =
            "DELETE FROM enricher_llm_batches WHERE batch_id = 'msgbatch_test_llm_mode_batch'";
        sqlx::query(cleanup_batches).execute(&pool).await.unwrap();
        let ids: Vec<String> = (0..20).map(|i| format!("{prefix}{i:02}")).collect();
        for (i, id) in ids.iter().enumerate() {
            seed_incident(&pool, id, &format!("Signal failure {i}"), "Lines closed.").await;
        }
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/messages/batches"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "id": "msgbatch_test_llm_mode_batch",
                "processing_status": "in_progress"
            })))
            .mount(&server)
            .await;
        let enricher = batch_mode_enricher(
            pool.clone(),
            &server,
            "claude-haiku-5-5@periods-v2",
            config::LlmMode::Batch,
        );
        let settings = enricher.batch.clone().unwrap();

        // The stream loop defers: ACK, no request.
        assert!(process_stream_entry(&enricher, "1-0", &ids[0]).await);
        assert!(server.received_requests().await.unwrap().is_empty());

        // A small set (3 < 20) goes back to the synchronous path, unbatched.
        let small = ids[..3].to_vec();
        let left = batch::sweep_with_batches(&enricher, &settings, small.clone()).await;
        assert_eq!(left, small);
        assert!(
            server.received_requests().await.unwrap().is_empty(),
            "nothing batched below the minimum"
        );

        // Twenty: one primary batch with twenty requests, none left over.
        let left = batch::sweep_with_batches(&enricher, &settings, ids.clone()).await;
        assert_eq!(left, [] as [String; 0]);
        let requests = server.received_requests().await.unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].url.path(), "/messages/batches");
        let body: serde_json::Value = serde_json::from_slice(&requests[0].body).unwrap();
        assert_eq!(body["requests"].as_array().unwrap().len(), 20);

        sqlx::query(cleanup_batches).execute(&pool).await.unwrap();
        for id in &ids {
            cleanup_incident(&pool, id).await;
        }
    }
}
