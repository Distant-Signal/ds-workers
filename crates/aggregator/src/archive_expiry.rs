//! Client-side expiry for the cold archive (`crate::archive`).
//!
//! OFF BY DEFAULT, and DRY-RUN BY DEFAULT when enabled. With
//! `ARCHIVE_EXPIRY_ENABLED` unset/false nothing in this module runs. With it
//! true and `ARCHIVE_EXPIRY_DRY_RUN` left at its default (true), the task
//! lists and matches the archive and reports what it *would* delete, but
//! never deletes.
//!
//! Some S3-compatible servers (Thoth in production among them) have no
//! lifecycle API, so a bucket expiration rule cannot age archived objects
//! out. This task does it from the aggregator instead, because the
//! aggregator is what writes the archive and knows its key layout. Design:
//! `docs/superpowers/specs/2026-09-30-backup-and-observability-gaps-design.md`
//! section 3(b); operator notes: `docs/cold-archive.md`, "Object expiry".
//!
//! # What may be deleted
//!
//! The archive credentials may be able to delete much more than the archive
//! (in production one Thoth key also covers the backups), so an object is
//! deleted only if ALL of these hold:
//!
//! - its key matches exactly
//!   `<prefix>/<table>/service_date=YYYY-MM-DD/part-<19 digits>.jsonl.zst`,
//!   with `<table>` one of [`EXPIRY_TABLES`] and the date a real calendar
//!   date ([`parse_key`]). Anything else under the listed prefixes is counted
//!   and logged, never deleted;
//! - the `service_date` taken FROM THE KEY (never the object's
//!   `LastModified`, which a copy or a restore can reset) is older than the
//!   current rail day (02:00 Europe/London) minus `ARCHIVE_EXPIRY_RETENTION_DAYS`;
//! - `ARCHIVE_EXPIRY_RETENTION_DAYS` is at least [`MIN_RETENTION_DAYS`], a
//!   floor fixed in code that no setting can lower;
//! - the key is not under any `ARCHIVE_PROTECTED_PREFIXES` entry.
//!
//! At startup the task also refuses an archive prefix that is empty, has
//! fewer than two path segments, or overlaps a protected prefix
//! ([`ExpirySettings::from_args`]). Each run deletes at most
//! `ARCHIVE_EXPIRY_MAX_DELETES_PER_RUN` objects, oldest service date first,
//! one single-object `DELETE` each (bulk `DeleteObjects` is disabled on the
//! archive client).
//!
//! A run with a failure is tried again after a growing wait ([`Pacer`]);
//! those retries share one run's delete cap.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use chrono::{NaiveDate, Utc};
use futures_util::StreamExt;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use tokio::time::Instant;

/// The hard retention floor, in days. Not configurable: a typo'd or hostile
/// `ARCHIVE_EXPIRY_RETENTION_DAYS` below this refuses to start rather than
/// deleting recent history.
pub(crate) const MIN_RETENTION_DAYS: i64 = 90;

/// The table directories the archive writes (`archive.tables: [trains]`
/// writes all four) and therefore the only ones expiry lists. Must name
/// every `crate::archive` trains-group export, or that table's objects
/// would never expire (checked by a unit test in `crate::archive`).
pub(crate) const EXPIRY_TABLES: &[&str] = &[
    "trains",
    "train_movement_events",
    "train_current_state",
    "train_reasons",
];

/// Stop a run after this many consecutive failed DELETEs: the store is
/// probably down, and the next run retries.
const MAX_CONSECUTIVE_DELETE_FAILURES: u32 = 10;

/// The wait after a first failed run. It doubles with each further failure in
/// a row, up to [`RETRY_MAX`], and is never longer than the interval.
const RETRY_BASE: Duration = Duration::from_mins(5);
const RETRY_MAX: Duration = Duration::from_hours(1);

/// Failed DELETEs, and separately refused keys, logged individually per run;
/// the rest are only counted.
const DELETE_ERROR_LOG_LIMIT: u64 = 20;

/// Unmatched keys logged individually per table per run; the rest are only
/// counted.
const UNMATCHED_LOG_LIMIT: u64 = 20;

/// CLI/env settings for archive expiry, flattened into
/// [`crate::archive::ArchiveArgs`]. Read only when
/// `ARCHIVE_EXPIRY_ENABLED` is true.
#[derive(Debug, Clone, clap::Args)]
#[expect(
    clippy::struct_field_names,
    reason = "clap derives each env var from the field name, so the prefix is part of the interface"
)]
pub(crate) struct ExpiryArgs {
    /// Master switch for client-side expiry. Needs `ARCHIVE_ENABLED`.
    #[arg(long, env, default_value_t = false, action = clap::ArgAction::Set)]
    pub archive_expiry_enabled: bool,

    /// Log and count what would be deleted, but delete nothing. On by
    /// default: switching it off is a deliberate second step.
    #[arg(long, env, default_value_t = true, action = clap::ArgAction::Set)]
    pub archive_expiry_dry_run: bool,

    /// Keep objects whose key `service_date` is at most this many rail days
    /// old. Must be at least [`MIN_RETENTION_DAYS`].
    #[arg(long, env, default_value_t = 730)]
    pub archive_expiry_retention_days: i64,

    /// Seconds from the end of a clean run to the next. The first run starts
    /// at startup, and a run with a failure is retried sooner.
    #[arg(long, env, default_value_t = 86_400)]
    pub archive_expiry_interval_secs: u64,

    /// Circuit breaker: the most objects one run deletes (or, in dry-run,
    /// would delete). A failed run and its retries share it: no more than
    /// this many DELETEs are sent within one interval.
    #[arg(long, env, default_value_t = 20_000)]
    pub archive_expiry_max_deletes_per_run: u64,

    /// Comma-separated key prefixes the archive prefix must never equal,
    /// contain or sit inside, e.g. `prod-cluster/backups/,prod-cluster/pgbackrest/`.
    #[arg(long, env, value_delimiter = ',')]
    pub archive_protected_prefixes: Vec<String>,
}

/// Validated expiry settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ExpirySettings {
    pub dry_run: bool,
    pub retention_days: i64,
    pub interval: Duration,
    pub max_deletes_per_run: u64,
    /// Normalised to path segments.
    pub protected_prefixes: Vec<Vec<String>>,
}

/// `"/a//b/"` -> `["a", "b"]`, the same normalisation `Archiver::new`
/// applies to the archive prefix.
pub(crate) fn segments(prefix: &str) -> Vec<String> {
    prefix
        .split('/')
        .filter(|p| !p.is_empty())
        .map(str::to_string)
        .collect()
}

/// Whether one segment list is a prefix of the other (equal, contains, or
/// is contained), compared segment by segment so `a/bc` does not overlap
/// `a/b`.
fn overlaps(a: &[String], b: &[String]) -> bool {
    let n = a.len().min(b.len());
    a[..n] == b[..n]
}

impl ExpirySettings {
    /// `Ok(None)` when expiry is disabled. Fails loudly on anything unsafe:
    /// retention under the floor, a zero cap, a too-short interval, an
    /// archive prefix with fewer than two segments, or one that overlaps a
    /// protected prefix. `archive_prefix` is `ARCHIVE_S3_PREFIX`.
    pub(crate) fn from_args(
        args: &ExpiryArgs,
        archive_enabled: bool,
        archive_prefix: &str,
    ) -> Result<Option<Self>> {
        if !args.archive_expiry_enabled {
            return Ok(None);
        }
        anyhow::ensure!(
            archive_enabled,
            "ARCHIVE_EXPIRY_ENABLED is true but ARCHIVE_ENABLED is not: expiry uses the archive's \
             S3 settings, so enable the archive too (or turn expiry off)"
        );
        anyhow::ensure!(
            args.archive_expiry_retention_days >= MIN_RETENTION_DAYS,
            "ARCHIVE_EXPIRY_RETENTION_DAYS is {}, below the hard floor of {MIN_RETENTION_DAYS} \
             days; the floor is fixed in code and cannot be lowered",
            args.archive_expiry_retention_days
        );
        anyhow::ensure!(
            args.archive_expiry_max_deletes_per_run >= 1,
            "ARCHIVE_EXPIRY_MAX_DELETES_PER_RUN must be at least 1 (turn expiry off instead)"
        );
        anyhow::ensure!(
            args.archive_expiry_interval_secs >= 60,
            "ARCHIVE_EXPIRY_INTERVAL_SECS must be at least 60, got {}",
            args.archive_expiry_interval_secs
        );
        let prefix = segments(archive_prefix);
        anyhow::ensure!(
            prefix.len() >= 2,
            "archive expiry needs ARCHIVE_S3_PREFIX to have at least two path segments (e.g. \
             <cluster>/distant-signal-archive), got {archive_prefix:?}: a short prefix would let \
             expiry list keys it does not own"
        );
        let mut protected_prefixes = Vec::new();
        for raw in &args.archive_protected_prefixes {
            if raw.trim().is_empty() {
                continue;
            }
            let p = segments(raw.trim());
            anyhow::ensure!(
                !p.is_empty(),
                "ARCHIVE_PROTECTED_PREFIXES entry {raw:?} names no path segment"
            );
            anyhow::ensure!(
                !overlaps(&prefix, &p),
                "ARCHIVE_S3_PREFIX {archive_prefix:?} overlaps protected prefix {raw:?} \
                 (ARCHIVE_PROTECTED_PREFIXES); refusing to run archive expiry there"
            );
            protected_prefixes.push(p);
        }
        Ok(Some(Self {
            dry_run: args.archive_expiry_dry_run,
            retention_days: args.archive_expiry_retention_days,
            interval: Duration::from_secs(args.archive_expiry_interval_secs),
            max_deletes_per_run: args.archive_expiry_max_deletes_per_run,
            protected_prefixes,
        }))
    }
}

/// A key the archive wrote: its table and the `service_date` in the key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ArchiveKey {
    pub table: &'static str,
    pub service_date: NaiveDate,
}

/// Parses `key` as
/// `<prefix>/<table>/service_date=YYYY-MM-DD/part-<19 digits>.jsonl.zst`,
/// exactly: `None` for anything else, including a key under a different
/// prefix, an unknown table, extra or missing path segments, a malformed
/// or impossible date, or a part id that is not exactly 19 ASCII digits.
pub(crate) fn parse_key(prefix: &[String], key: &str) -> Option<ArchiveKey> {
    let mut rest = key;
    for segment in prefix {
        rest = rest.strip_prefix(segment.as_str())?.strip_prefix('/')?;
    }
    let mut parts = rest.split('/');
    let (table, date, part) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    let table = *EXPIRY_TABLES.iter().find(|t| **t == table)?;

    let date = date.strip_prefix("service_date=")?;
    let b = date.as_bytes();
    let digit = |i: usize| b[i].is_ascii_digit();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' || !(0..4).chain(5..7).chain(8..10).all(digit)
    {
        return None;
    }
    let service_date = NaiveDate::parse_from_str(date, "%Y-%m-%d").ok()?;

    let id = part.strip_prefix("part-")?.strip_suffix(".jsonl.zst")?;
    if id.len() != 19 || !id.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    Some(ArchiveKey {
        table,
        service_date,
    })
}

/// Whether `service_date` is past retention on rail day `today`: strictly
/// older than `today - retention_days`, so with 730 days the date exactly
/// 730 days back is kept.
pub(crate) fn is_expired(service_date: NaiveDate, today: NaiveDate, retention_days: i64) -> bool {
    service_date < today - chrono::Duration::days(retention_days)
}

/// What one [`Expirer::run_once`] found and did. Per-table vectors follow
/// [`EXPIRY_TABLES`] order.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct ExpiryOutcome {
    /// Matching keys past retention (all of them, before the cap).
    pub candidates: Vec<(&'static str, u64)>,
    /// Dry-run only: what this run would have deleted (after the cap).
    pub would_delete: Vec<(&'static str, u64)>,
    pub deleted: Vec<(&'static str, u64)>,
    pub unmatched: Vec<(&'static str, u64)>,
    /// Oldest matching `service_date` seen per table, expired or not.
    pub oldest: Vec<(&'static str, NaiveDate)>,
    pub list_errors: u64,
    /// Failed DELETEs.
    pub delete_errors: u64,
    /// Keys the pre-delete check refused; no DELETE was sent.
    pub refused: u64,
    /// DELETEs sent, whatever the answer: one that failed may still have
    /// removed its object, so all of them count towards the cap.
    pub delete_attempts: u64,
    pub cap_reached: bool,
}

impl ExpiryOutcome {
    fn has_errors(&self) -> bool {
        self.list_errors > 0 || self.delete_errors > 0 || self.refused > 0
    }
}

fn bump(v: &mut Vec<(&'static str, u64)>, table: &'static str, n: u64) {
    match v.iter_mut().find(|(t, _)| *t == table) {
        Some((_, total)) => *total += n,
        None => v.push((table, n)),
    }
}

fn get(v: &[(&'static str, u64)], table: &str) -> u64 {
    v.iter().find(|(t, _)| *t == table).map_or(0, |(_, n)| *n)
}

/// Registers every expiry series at 0, so the chart's alerts see the first
/// increment with a plain `increase()` and dashboards show 0, not "no data".
/// `aggregator_archive_oldest_service_date_seconds` is deliberately left
/// unset until a run sees an archived object: 0 would read as 1970.
#[expect(
    clippy::cast_precision_loss,
    reason = "metric gauges take f64, and these counts and timestamps stay far below 2^52"
)]
pub(crate) fn init_metrics(settings: &ExpirySettings) {
    use ds_runtime::metrics::metric_name;
    for table in EXPIRY_TABLES {
        let table = *table;
        metrics::gauge!(metric_name("aggregator_archive_expiry_candidates"), "table" => table)
            .set(0.0);
        metrics::gauge!(metric_name("aggregator_archive_expiry_would_delete"), "table" => table)
            .set(0.0);
        metrics::counter!(metric_name("aggregator_archive_expiry_objects_deleted_total"), "table" => table)
            .increment(0);
        metrics::counter!(metric_name("aggregator_archive_expiry_skipped_unmatched_total"), "table" => table)
            .increment(0);
    }
    for stage in ["list", "delete", "refused"] {
        metrics::counter!(metric_name("aggregator_archive_expiry_errors_total"), "stage" => stage)
            .increment(0);
    }
    metrics::counter!(metric_name("aggregator_archive_expiry_cap_reached_total")).increment(0);
    set_consecutive_failed_runs(0);
    metrics::gauge!(metric_name("aggregator_archive_expiry_dry_run")).set(if settings.dry_run {
        1.0
    } else {
        0.0
    });
    metrics::gauge!(metric_name("aggregator_archive_expiry_retention_days"))
        .set(settings.retention_days as f64);
}

/// Runs with a failure since the last clean one (or since startup): 0 once a
/// retry has worked, so an alert on it ends with the fault.
fn set_consecutive_failed_runs(runs: u32) {
    metrics::gauge!(ds_runtime::metrics::metric_name(
        "aggregator_archive_expiry_consecutive_failed_runs"
    ))
    .set(f64::from(runs));
}

#[expect(
    clippy::cast_precision_loss,
    reason = "a Unix timestamp stays far below 2^52"
)]
fn record_success() {
    metrics::gauge!(ds_runtime::metrics::metric_name(
        "aggregator_archive_expiry_last_success_timestamp_seconds"
    ))
    .set(Utc::now().timestamp() as f64);
}

/// Runs expiry over one archive: the archive's own store and prefix.
pub(crate) struct Expirer {
    store: Arc<dyn ObjectStore>,
    prefix: Vec<String>,
    settings: ExpirySettings,
}

impl std::fmt::Debug for Expirer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Expirer")
            .field("store", &self.store.to_string())
            .field("prefix", &self.prefix.join("/"))
            .field("settings", &self.settings)
            .finish()
    }
}

impl Expirer {
    pub(crate) fn new(
        store: Arc<dyn ObjectStore>,
        prefix: Vec<String>,
        settings: ExpirySettings,
    ) -> Self {
        Self {
            store,
            prefix,
            settings,
        }
    }

    pub(crate) fn settings(&self) -> &ExpirySettings {
        &self.settings
    }

    fn protected(&self, key: &str) -> bool {
        let key = segments(key);
        self.settings
            .protected_prefixes
            .iter()
            .any(|p| key.starts_with(p))
    }

    /// One expiry pass against rail day `today`, deleting at most
    /// `max_deletes` objects (what [`Pacer::budget`] leaves of the cap).
    /// Never returns an error: list and delete failures are counted (and
    /// logged) in the outcome and in
    /// `aggregator_archive_expiry_errors_total`; [`expiry_loop`] retries.
    #[expect(
        clippy::cast_precision_loss,
        clippy::too_many_lines,
        reason = "metric gauges take f64, and these counts and timestamps stay far below 2^52; long but linear; splitting it would scatter its shared state across helpers"
    )]
    pub(crate) async fn run_once(&self, today: NaiveDate, max_deletes: u64) -> ExpiryOutcome {
        use ds_runtime::metrics::metric_name;
        let retention = self.settings.retention_days;
        let mut out = ExpiryOutcome::default();
        // (service_date, key, table) for every expired, matching key.
        let mut expired: Vec<(NaiveDate, Path, &'static str)> = Vec::new();

        for &table in EXPIRY_TABLES {
            let dir: Path = self
                .prefix
                .iter()
                .map(String::as_str)
                .chain([table])
                .collect();
            let mut stream = self.store.list(Some(&dir));
            let mut table_expired = Vec::new();
            let mut oldest: Option<NaiveDate> = None;
            let mut unmatched = 0u64;
            let mut failed = false;
            while let Some(item) = stream.next().await {
                let meta = match item {
                    Ok(meta) => meta,
                    Err(err) => {
                        tracing::error!(error = format!("{err:#}"), table, prefix = %dir, "archive expiry: listing failed; skipping this table this run");
                        failed = true;
                        break;
                    }
                };
                let key = meta.location.as_ref();
                if let Some(parsed) = parse_key(&self.prefix, key).filter(|k| k.table == table) {
                    oldest =
                        Some(oldest.map_or(parsed.service_date, |o| o.min(parsed.service_date)));
                    if is_expired(parsed.service_date, today, retention) {
                        table_expired.push((parsed.service_date, meta.location, table));
                    }
                } else {
                    unmatched += 1;
                    if unmatched <= UNMATCHED_LOG_LIMIT {
                        tracing::warn!(
                            key,
                            table,
                            "archive expiry: key does not match the archive layout; never deleted"
                        );
                    }
                }
            }
            if unmatched > 0 {
                bump(&mut out.unmatched, table, unmatched);
                metrics::counter!(metric_name("aggregator_archive_expiry_skipped_unmatched_total"), "table" => table)
                    .increment(unmatched);
            }
            if failed {
                out.list_errors += 1;
                metrics::counter!(metric_name("aggregator_archive_expiry_errors_total"), "stage" => "list")
                    .increment(1);
                continue;
            }
            if let Some(oldest) = oldest {
                out.oldest.push((table, oldest));
                let secs = oldest
                    .and_time(chrono::NaiveTime::MIN)
                    .and_utc()
                    .timestamp();
                metrics::gauge!(metric_name("aggregator_archive_oldest_service_date_seconds"), "table" => table)
                    .set(secs as f64);
            }
            bump(&mut out.candidates, table, table_expired.len() as u64);
            expired.extend(table_expired);
        }

        for &table in EXPIRY_TABLES {
            metrics::gauge!(metric_name("aggregator_archive_expiry_candidates"), "table" => table)
                .set(get(&out.candidates, table) as f64);
        }

        // Oldest service date first, then key order.
        expired.sort_by(|a, b| (a.0, a.1.as_ref()).cmp(&(b.0, b.1.as_ref())));
        let cap = usize::try_from(max_deletes).unwrap_or(usize::MAX);
        if expired.len() > cap {
            out.cap_reached = true;
            metrics::counter!(metric_name("aggregator_archive_expiry_cap_reached_total"))
                .increment(1);
            tracing::warn!(
                candidates = expired.len(),
                max_deletes_per_run = self.settings.max_deletes_per_run,
                budget = max_deletes,
                "archive expiry: more expired objects than this run may delete (budget: what is \
                 left of ARCHIVE_EXPIRY_MAX_DELETES_PER_RUN); handling the oldest {cap}"
            );
            expired.truncate(cap);
        }

        if self.settings.dry_run {
            for (date, key, table) in &expired {
                tracing::debug!(%date, key = key.as_ref(), table, "archive expiry (dry run): would delete");
                bump(&mut out.would_delete, table, 1);
            }
        } else {
            let mut consecutive_failures = 0;
            for (date, key, table) in &expired {
                // Re-check right before the DELETE; cheap, and the only
                // thing between a bug above and a deleted backup.
                let recheck = parse_key(&self.prefix, key.as_ref());
                if recheck.is_none_or(|k| !is_expired(k.service_date, today, retention))
                    || self.protected(key.as_ref())
                {
                    out.refused += 1;
                    if out.refused <= DELETE_ERROR_LOG_LIMIT {
                        tracing::error!(
                            key = key.as_ref(),
                            "archive expiry: refusing to delete a key that failed the pre-delete check"
                        );
                    } else if out.refused == DELETE_ERROR_LOG_LIMIT + 1 {
                        tracing::error!("archive expiry: further refused keys not logged this run");
                    }
                    metrics::counter!(metric_name("aggregator_archive_expiry_errors_total"), "stage" => "refused")
                        .increment(1);
                    continue;
                }
                out.delete_attempts += 1;
                match self.store.delete(key).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => {
                        consecutive_failures = 0;
                        bump(&mut out.deleted, table, 1);
                        metrics::counter!(metric_name("aggregator_archive_expiry_objects_deleted_total"), "table" => *table)
                            .increment(1);
                        tracing::debug!(%date, key = key.as_ref(), "archive expiry: deleted");
                    }
                    Err(err) => {
                        consecutive_failures += 1;
                        out.delete_errors += 1;
                        metrics::counter!(metric_name("aggregator_archive_expiry_errors_total"), "stage" => "delete")
                            .increment(1);
                        if out.delete_errors <= DELETE_ERROR_LOG_LIMIT {
                            tracing::error!(
                                error = format!("{err:#}"),
                                key = key.as_ref(),
                                "archive expiry: DELETE failed; retrying next run"
                            );
                        } else if out.delete_errors == DELETE_ERROR_LOG_LIMIT + 1 {
                            tracing::error!(
                                "archive expiry: further failed DELETEs not logged this run"
                            );
                        }
                        if consecutive_failures >= MAX_CONSECUTIVE_DELETE_FAILURES {
                            tracing::error!(
                                "archive expiry: too many consecutive DELETE failures; stopping this run"
                            );
                            break;
                        }
                    }
                }
            }
        }
        for &table in EXPIRY_TABLES {
            metrics::gauge!(metric_name("aggregator_archive_expiry_would_delete"), "table" => table)
                .set(get(&out.would_delete, table) as f64);
        }
        tracing::info!(
            dry_run = self.settings.dry_run,
            retention_days = retention,
            %today,
            candidates = ?out.candidates,
            would_delete = ?out.would_delete,
            deleted = ?out.deleted,
            unmatched = ?out.unmatched,
            oldest = ?out.oldest,
            list_errors = out.list_errors,
            delete_errors = out.delete_errors,
            refused = out.refused,
            delete_attempts = out.delete_attempts,
            budget = max_deletes,
            cap_reached = out.cap_reached,
            "archive expiry run complete"
        );
        out
    }
}

/// Decides when the next run starts and how many objects it may delete.
///
/// A clean run is followed by the normal interval; a failed one by a wait
/// that doubles from [`RETRY_BASE`] to [`RETRY_MAX`]. The delete cap covers
/// any span of one interval, so retries only get what earlier runs left. The
/// state is per process: a restart starts again with a full cap.
#[derive(Debug)]
struct Pacer {
    interval: Duration,
    max_deletes: u64,
    failed_runs: u32,
    /// When each run that sent DELETEs ended, and how many it sent.
    spent: VecDeque<(Instant, u64)>,
}

impl Pacer {
    fn new(settings: &ExpirySettings) -> Self {
        Self {
            interval: settings.interval,
            max_deletes: settings.max_deletes_per_run,
            failed_runs: 0,
            spent: VecDeque::new(),
        }
    }

    /// The deletes left at `now`: the cap less those sent within the last
    /// interval.
    fn budget(&mut self, now: Instant) -> u64 {
        while self
            .spent
            .front()
            .is_some_and(|(at, _)| now.duration_since(*at) >= self.interval)
        {
            self.spent.pop_front();
        }
        let sent = self.spent.iter().map(|(_, n)| n).sum();
        self.max_deletes.saturating_sub(sent)
    }

    /// Records a run that was given `budget` and ended at `now`, and returns
    /// the wait before the next one. `failed_runs` is 0 afterwards only if
    /// the run was clean.
    fn after_run(&mut self, out: &ExpiryOutcome, budget: u64, now: Instant) -> Duration {
        if out.delete_attempts > 0 {
            self.spent.push_back((now, out.delete_attempts));
        }
        if !out.has_errors() {
            // A retry that only had room for part of the work may never have
            // reached what failed before, so it settles nothing. An interval
            // from now the whole cap is free again, and that run decides.
            let cut_short = out.cap_reached && budget < self.max_deletes;
            if !cut_short {
                self.failed_runs = 0;
            }
            return self.interval;
        }
        self.failed_runs = self.failed_runs.saturating_add(1);
        let backoff = RETRY_BASE
            .saturating_mul(2u32.saturating_pow(self.failed_runs - 1))
            .min(RETRY_MAX)
            .min(self.interval);
        if self.budget(now) > 0 {
            return backoff;
        }
        // Nothing may be deleted until the oldest spend is an interval old.
        let refill = self.spent.front().map_or(Duration::ZERO, |(at, _)| {
            self.interval.saturating_sub(now.duration_since(*at))
        });
        backoff.max(refill)
    }
}

/// The expiry task: one run at startup, then another `interval` after each
/// clean run, or sooner after a failed one ([`Pacer`]). Runs on its own task
/// so neither a slow LIST nor a store outage touches aggregation or the
/// retention prunes. It holds nothing between runs, so dropping it mid-wait
/// (how the process shuts down) is safe.
pub(crate) async fn expiry_loop(expirer: Expirer) {
    let mut pacer = Pacer::new(expirer.settings());
    loop {
        let today = common::rail_day::current_rail_day(Utc::now());
        let budget = pacer.budget(Instant::now());
        let out = expirer.run_once(today, budget).await;
        let wait = pacer.after_run(&out, budget, Instant::now());
        set_consecutive_failed_runs(pacer.failed_runs);
        if pacer.failed_runs == 0 {
            record_success();
        } else {
            tracing::warn!(
                failed_runs = pacer.failed_runs,
                retry_in_secs = wait.as_secs(),
                "archive expiry: failures not yet cleared by a clean run; retrying"
            );
        }
        tokio::time::sleep(wait).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::PutPayload;
    use object_store::memory::InMemory;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, Ordering};

    const PREFIX: &str = "mine-bringer/distant-signal-archive";

    fn prefix() -> Vec<String> {
        segments(PREFIX)
    }

    fn d(s: &str) -> NaiveDate {
        NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
    }

    fn key(table: &str, date: &str, id: i64) -> String {
        format!("{PREFIX}/{table}/service_date={date}/part-{id:019}.jsonl.zst")
    }

    fn args() -> ExpiryArgs {
        ExpiryArgs {
            archive_expiry_enabled: true,
            archive_expiry_dry_run: true,
            archive_expiry_retention_days: 730,
            archive_expiry_interval_secs: 86_400,
            archive_expiry_max_deletes_per_run: 20_000,
            archive_protected_prefixes: vec![
                "mine-bringer/backups/".into(),
                "mine-bringer/pgbackrest/".into(),
            ],
        }
    }

    fn settings(dry_run: bool, cap: u64) -> ExpirySettings {
        let a = ExpiryArgs {
            archive_expiry_dry_run: dry_run,
            archive_expiry_max_deletes_per_run: cap,
            ..args()
        };
        ExpirySettings::from_args(&a, true, PREFIX)
            .unwrap()
            .unwrap()
    }

    #[test]
    fn parses_exactly_the_archive_layout() {
        let p = prefix();
        for table in EXPIRY_TABLES {
            assert_eq!(
                parse_key(&p, &key(table, "2024-02-29", 42)),
                Some(ArchiveKey {
                    table,
                    service_date: d("2024-02-29")
                })
            );
        }
        let bad = [
            // wrong prefix / protected area / prefix only partly matching
            "mine-bringer/backups/trains/service_date=2020-01-01/part-0000000000000000001.jsonl.zst",
            "mine-bringer/distant-signal-archive2/trains/service_date=2020-01-01/part-0000000000000000001.jsonl.zst",
            "distant-signal-archive/trains/service_date=2020-01-01/part-0000000000000000001.jsonl.zst",
            // unknown or excluded table
            "mine-bringer/distant-signal-archive/trust_event_backlog/service_date=2020-01-01/part-0000000000000000001.jsonl.zst",
            "mine-bringer/distant-signal-archive/Trains/service_date=2020-01-01/part-0000000000000000001.jsonl.zst",
            // extra or missing segments
            "mine-bringer/distant-signal-archive/trains/x/service_date=2020-01-01/part-0000000000000000001.jsonl.zst",
            "mine-bringer/distant-signal-archive/trains/service_date=2020-01-01/part-0000000000000000001.jsonl.zst/x",
            "mine-bringer/distant-signal-archive/trains/part-0000000000000000001.jsonl.zst",
            // date shape and validity
            "mine-bringer/distant-signal-archive/trains/service_date=2020-1-01/part-0000000000000000001.jsonl.zst",
            "mine-bringer/distant-signal-archive/trains/service_date=2021-02-29/part-0000000000000000001.jsonl.zst",
            "mine-bringer/distant-signal-archive/trains/service_date=2020-13-01/part-0000000000000000001.jsonl.zst",
            "mine-bringer/distant-signal-archive/trains/service_date=+2020-01-0/part-0000000000000000001.jsonl.zst",
            "mine-bringer/distant-signal-archive/trains/service_date=20200101/part-0000000000000000001.jsonl.zst",
            "mine-bringer/distant-signal-archive/trains/date=2020-01-01/part-0000000000000000001.jsonl.zst",
            // part id shape and suffix
            "mine-bringer/distant-signal-archive/trains/service_date=2020-01-01/part-000000000000000001.jsonl.zst",
            "mine-bringer/distant-signal-archive/trains/service_date=2020-01-01/part-00000000000000000001.jsonl.zst",
            "mine-bringer/distant-signal-archive/trains/service_date=2020-01-01/part-000000000000000000a.jsonl.zst",
            "mine-bringer/distant-signal-archive/trains/service_date=2020-01-01/part-0000000000000000001.jsonl",
            "mine-bringer/distant-signal-archive/trains/service_date=2020-01-01/part-0000000000000000001.jsonl.zst.bak",
            "mine-bringer/distant-signal-archive/trains/service_date=2020-01-01/0000000000000000001.jsonl.zst",
            "",
        ];
        for k in bad {
            assert_eq!(parse_key(&p, k), None, "{k}");
        }
    }

    #[test]
    fn expiry_uses_the_key_date_and_keeps_the_boundary_day() {
        let today = d("2028-10-01");
        assert!(
            !is_expired(d("2026-10-02"), today, 730),
            "730 days back is kept"
        );
        assert!(
            is_expired(d("2026-10-01"), today, 730),
            "731 days back goes"
        );
        assert!(!is_expired(today, today, 730));
    }

    #[test]
    fn the_retention_floor_cannot_be_undercut() {
        for days in [0, 1, 30, MIN_RETENTION_DAYS - 1, -730] {
            let a = ExpiryArgs {
                archive_expiry_retention_days: days,
                ..args()
            };
            let err = ExpirySettings::from_args(&a, true, PREFIX)
                .unwrap_err()
                .to_string();
            assert!(err.contains("floor"), "{days}: {err}");
        }
        let at_floor = ExpiryArgs {
            archive_expiry_retention_days: MIN_RETENTION_DAYS,
            ..args()
        };
        assert!(
            ExpirySettings::from_args(&at_floor, true, PREFIX)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn the_floor_has_no_config_knob() {
        // Only the retention itself is configurable; no flag or env var
        // lowers the floor.
        use clap::CommandFactory;
        #[derive(clap::Parser)]
        struct Probe {
            #[command(flatten)]
            expiry: ExpiryArgs,
        }
        let cmd = Probe::command();
        for arg in cmd.get_arguments() {
            let id = arg.get_id().as_str();
            assert!(!id.contains("min"), "unexpected knob {id}");
        }
    }

    #[test]
    fn disabled_expiry_checks_nothing() {
        let a = ExpiryArgs {
            archive_expiry_enabled: false,
            archive_expiry_retention_days: 1,
            ..args()
        };
        assert_eq!(ExpirySettings::from_args(&a, false, "").unwrap(), None);
    }

    #[test]
    fn unsafe_prefixes_and_settings_refuse_to_start() {
        let refuse = |a: &ExpiryArgs, enabled: bool, prefix: &str| {
            ExpirySettings::from_args(a, enabled, prefix)
                .unwrap_err()
                .to_string()
        };
        assert!(refuse(&args(), false, PREFIX).contains("ARCHIVE_ENABLED"));
        for short in ["", "/", "archive", "/archive/"] {
            assert!(
                refuse(&args(), true, short).contains("two path segments"),
                "{short:?}"
            );
        }
        for overlapping in [
            "mine-bringer/backups",
            "/mine-bringer/backups/",
            "mine-bringer/backups/distant-signal",
            "mine-bringer/pgbackrest/archive",
        ] {
            assert!(
                refuse(&args(), true, overlapping).contains("protected"),
                "{overlapping}"
            );
        }
        // A protected prefix inside the archive prefix also overlaps.
        let inner = ExpiryArgs {
            archive_protected_prefixes: vec![format!("{PREFIX}/trains")],
            ..args()
        };
        assert!(refuse(&inner, true, PREFIX).contains("protected"));
        // Segment-aware: a sibling that shares a string prefix is fine.
        assert!(ExpirySettings::from_args(&args(), true, "mine-bringer/backups-archive").is_ok());
        let slash_only = ExpiryArgs {
            archive_protected_prefixes: vec!["/".into()],
            ..args()
        };
        assert!(refuse(&slash_only, true, PREFIX).contains("no path segment"));
        let zero_cap = ExpiryArgs {
            archive_expiry_max_deletes_per_run: 0,
            ..args()
        };
        assert!(refuse(&zero_cap, true, PREFIX).contains("MAX_DELETES"));
        let fast = ExpiryArgs {
            archive_expiry_interval_secs: 0,
            ..args()
        };
        assert!(refuse(&fast, true, PREFIX).contains("INTERVAL"));
    }

    type KeyPick = fn(&str) -> bool;

    /// `InMemory` that counts DELETE calls, so a test can assert "no DELETE
    /// was sent" rather than only "the objects are still there". It can also
    /// fail LISTs and DELETEs, and notes when each run started.
    #[derive(Debug, Default)]
    struct CountingStore {
        inner: InMemory,
        deletes: AtomicU64,
        /// Fail LISTs of directories containing this ("" fails them all).
        unlistable: Mutex<Option<&'static str>>,
        /// Fail DELETEs of the keys this picks.
        undeletable: Mutex<Option<KeyPick>>,
        /// How long each DELETE takes.
        delete_time: Mutex<Duration>,
        /// When each DELETE was sent.
        delete_times: Mutex<Vec<Instant>>,
        /// When the first table of each run was listed.
        runs: Mutex<Vec<Instant>>,
    }

    fn down() -> object_store::Error {
        object_store::Error::Generic {
            store: "CountingStore",
            source: "unreachable".into(),
        }
    }

    impl std::fmt::Display for CountingStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("CountingStore")
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for CountingStore {
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: object_store::PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            self.inner.get_opts(location, options).await
        }
        fn delete_stream(
            &self,
            locations: futures_util::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<Path>> {
            // `ObjectStoreExt::delete` makes one call per key.
            self.deletes.fetch_add(1, Ordering::SeqCst);
            self.delete_times.lock().unwrap().push(Instant::now());
            let undeletable = *self.undeletable.lock().unwrap();
            let delete_time = *self.delete_time.lock().unwrap();
            let locations = locations.then(move |location| async move {
                if !delete_time.is_zero() {
                    tokio::time::sleep(delete_time).await;
                }
                match (location, undeletable) {
                    (Ok(key), Some(fails)) if fails(key.as_ref()) => Err(down()),
                    (location, _) => location,
                }
            });
            self.inner.delete_stream(locations.boxed())
        }
        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            if prefix.is_some_and(|p| p.as_ref().ends_with(EXPIRY_TABLES[0])) {
                self.runs.lock().unwrap().push(Instant::now());
            }
            let unlistable = *self.unlistable.lock().unwrap();
            if prefix.is_some_and(|p| unlistable.is_some_and(|part| p.as_ref().contains(part))) {
                return futures_util::stream::iter([Err(down())]).boxed();
            }
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    const CAP: u64 = 20_000;
    const TODAY: &str = "2028-10-01";
    const PROTECTED_KEY: &str = "mine-bringer/backups/postgres/2020-01-01.sql.zst.age";
    const STRAY_KEY: &str =
        "mine-bringer/distant-signal-archive/trains/service_date=2020-01-01/notes.txt";

    /// Three expired keys (two tables), two kept (one on the boundary day),
    /// one unmatched stray under the archive, one protected backup.
    async fn seeded() -> Arc<CountingStore> {
        let store = Arc::new(CountingStore::default());
        for k in [
            key("trains", "2026-09-29", 1),
            key("trains", "2026-09-30", 2),
            key("train_movement_events", "2026-09-28", 3),
            key("trains", "2026-10-02", 4),
            key("train_current_state", "2028-09-30", 5),
            STRAY_KEY.to_string(),
            PROTECTED_KEY.to_string(),
        ] {
            store
                .put(&Path::from(k), PutPayload::from_static(b"x"))
                .await
                .unwrap();
        }
        store
    }

    async fn keys(store: &CountingStore) -> Vec<String> {
        use futures_util::TryStreamExt;
        let mut all: Vec<String> = store
            .list(None)
            .map_ok(|m| m.location.to_string())
            .try_collect()
            .await
            .unwrap();
        all.sort();
        all
    }

    #[tokio::test]
    async fn dry_run_deletes_nothing_but_counts_what_it_would() {
        let store = seeded().await;
        let before = keys(&store).await;
        let e = Expirer::new(store.clone(), prefix(), settings(true, 20_000));
        let out = e.run_once(d(TODAY), CAP).await;

        assert_eq!(
            store.deletes.load(Ordering::SeqCst),
            0,
            "no DELETE may be sent"
        );
        assert_eq!(keys(&store).await, before);
        assert_eq!(get(&out.candidates, "trains"), 2);
        assert_eq!(get(&out.candidates, "train_movement_events"), 1);
        assert_eq!(get(&out.candidates, "train_current_state"), 0);
        assert_eq!(get(&out.would_delete, "trains"), 2);
        assert_eq!(get(&out.would_delete, "train_movement_events"), 1);
        assert_eq!(out.deleted, []);
        assert_eq!(get(&out.unmatched, "trains"), 1);
        assert_eq!(
            (out.list_errors, out.delete_errors, out.cap_reached),
            (0, 0, false)
        );
        assert!(out.oldest.contains(&("trains", d("2026-09-29"))));
    }

    #[tokio::test]
    async fn live_run_deletes_only_expired_matching_keys() {
        let store = seeded().await;
        let e = Expirer::new(store.clone(), prefix(), settings(false, 20_000));
        let out = e.run_once(d(TODAY), CAP).await;

        assert_eq!(get(&out.deleted, "trains"), 2);
        assert_eq!(get(&out.deleted, "train_movement_events"), 1);
        assert_eq!(out.would_delete, []);
        let mut expected = vec![
            key("trains", "2026-10-02", 4),
            key("train_current_state", "2028-09-30", 5),
            STRAY_KEY.to_string(),
            PROTECTED_KEY.to_string(),
        ];
        expected.sort();
        assert_eq!(keys(&store).await, expected);

        // A second run finds nothing more to do.
        let again = e.run_once(d(TODAY), CAP).await;
        assert_eq!(again.deleted, []);
        assert_eq!(get(&again.candidates, "trains"), 0);
    }

    #[tokio::test]
    async fn the_cap_limits_a_run_to_the_oldest_dates() {
        let store = seeded().await;
        let e = Expirer::new(store.clone(), prefix(), settings(false, 2));
        let out = e.run_once(d(TODAY), 2).await;
        assert!(out.cap_reached);
        assert_eq!(
            get(&out.candidates, "trains"),
            2,
            "candidates are counted before the cap"
        );
        // Oldest first: 2026-09-28 (movement events), then 2026-09-29.
        assert_eq!(get(&out.deleted, "train_movement_events"), 1);
        assert_eq!(get(&out.deleted, "trains"), 1);
        assert!(keys(&store).await.contains(&key("trains", "2026-09-30", 2)));

        // In dry-run the cap bounds would_delete the same way.
        let store = seeded().await;
        let dry = Expirer::new(store.clone(), prefix(), settings(true, 1));
        let out = dry.run_once(d(TODAY), 1).await;
        assert!(out.cap_reached);
        assert_eq!(get(&out.would_delete, "train_movement_events"), 1);
        assert_eq!(get(&out.would_delete, "trains"), 0);
        assert_eq!(store.deletes.load(Ordering::SeqCst), 0);
    }

    const MINUTE: u64 = 60;
    const DAY: u64 = 86_400;

    /// Adds objects expired by the real clock, which [`expiry_loop`] reads
    /// ([`seeded`]'s are only expired on [`TODAY`]).
    async fn add_expired(store: &CountingStore, ids: std::ops::Range<i64>) {
        for id in ids {
            store
                .put(
                    &Path::from(key("trains", "2020-01-01", id)),
                    PutPayload::from_static(b"x"),
                )
                .await
                .unwrap();
        }
    }

    async fn long_expired(objects: i64) -> Arc<CountingStore> {
        let store = Arc::new(CountingStore::default());
        add_expired(&store, 0..objects).await;
        store
    }

    /// Seconds between the starts of consecutive runs.
    fn waits(store: &CountingStore) -> Vec<u64> {
        let runs = store.runs.lock().unwrap();
        runs.windows(2).map(|w| (w[1] - w[0]).as_secs()).collect()
    }

    fn start(store: &Arc<CountingStore>, settings: ExpirySettings) -> tokio::task::JoinHandle<()> {
        tokio::spawn(expiry_loop(Expirer::new(store.clone(), prefix(), settings)))
    }

    /// Lets paused time pass, ending between runs rather than on one.
    async fn pass(secs: u64) {
        tokio::time::sleep(Duration::from_secs(secs) + Duration::from_millis(500)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_run_is_retried_soon_then_the_interval_returns() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let failed_runs = |n: u32| {
            let rendered = recorder.handle().render();
            let line =
                format!("distant_signal_aggregator_archive_expiry_consecutive_failed_runs {n}\n");
            assert!(rendered.contains(&line), "want {n}: {rendered}");
        };
        let store = long_expired(3).await;
        *store.unlistable.lock().unwrap() = Some("");
        let settings = settings(false, CAP);
        init_metrics(&settings);
        failed_runs(0);
        let task = start(&store, settings);

        pass(MINUTE).await;
        failed_runs(1);
        *store.unlistable.lock().unwrap() = None;
        pass(5 * MINUTE).await;
        assert_eq!(waits(&store), [5 * MINUTE]);
        failed_runs(0);
        assert_eq!(store.deletes.load(Ordering::SeqCst), 3);

        // Clean runs keep to the interval, and a new fault starts from the
        // shortest wait again.
        pass(DAY).await;
        *store.unlistable.lock().unwrap() = Some("");
        pass(DAY + 5 * MINUTE).await;
        assert_eq!(waits(&store), [5 * MINUTE, DAY, DAY, 5 * MINUTE]);
        failed_runs(2);
        task.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn the_retry_wait_grows_to_a_cap() {
        let store = long_expired(3).await;
        *store.unlistable.lock().unwrap() = Some("");
        let task = start(&store, settings(false, CAP));
        pass(DAY).await;
        task.abort();
        let waits = waits(&store);
        assert_eq!(waits[..4], [5, 10, 20, 40].map(|m| m * MINUTE));
        assert!(waits[4..].iter().all(|w| *w == 60 * MINUTE), "{waits:?}");
        // A day-long fault costs about one run an hour.
        assert_eq!(store.runs.lock().unwrap().len(), 27);
        assert_eq!(store.deletes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn retries_never_wait_longer_than_the_interval() {
        let store = long_expired(3).await;
        *store.unlistable.lock().unwrap() = Some("");
        let short = ExpirySettings {
            interval: Duration::from_mins(7),
            ..settings(false, CAP)
        };
        let task = start(&store, short);
        pass(30 * MINUTE).await;
        task.abort();
        assert_eq!(waits(&store), [5, 7, 7, 7].map(|m| m * MINUTE));
    }

    #[tokio::test(start_paused = true)]
    async fn a_run_and_its_retries_share_one_delete_cap() {
        let store = long_expired(20).await;
        // The oldest object of all can never be deleted, so every run fails.
        *store.undeletable.lock().unwrap() = Some(|k| k.contains("part-0000000000000000000"));
        let task = start(&store, settings(false, 4));
        pass(MINUTE).await;
        assert_eq!(store.deletes.load(Ordering::SeqCst), 4);
        // The cap is spent, so there is no retry until a day has passed.
        pass(DAY - 2 * MINUTE).await;
        assert_eq!(store.deletes.load(Ordering::SeqCst), 4);
        assert_eq!(waits(&store), [] as [u64; 0]);
        pass(2 * MINUTE).await;
        assert_eq!(store.deletes.load(Ordering::SeqCst), 8);
        assert_eq!(waits(&store), [DAY]);
        task.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn a_retry_cut_short_by_the_cap_does_not_count_as_clean() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let state = || {
            let rendered = recorder.handle().render();
            (
                metric(&rendered, "consecutive_failed_runs"),
                metric(&rendered, "last_success_timestamp_seconds").is_some(),
            )
        };
        let store = Arc::new(CountingStore::default());
        add_expired(&store, 10..13).await;
        *store.undeletable.lock().unwrap() = Some(|k| k.contains("part-0000000000000000012"));
        let task = start(&store, settings(false, 4));
        pass(MINUTE).await;
        assert_eq!(store.deletes.load(Ordering::SeqCst), 3);
        assert_eq!(state(), (Some(1.0), false));

        // The one DELETE left goes to a key that sorts before the failed one.
        add_expired(&store, 0..1).await;
        pass(5 * MINUTE).await;
        assert_eq!(waits(&store), [5 * MINUTE]);
        assert_eq!(store.deletes.load(Ordering::SeqCst), 4);
        assert_eq!(keys(&store).await, [key("trains", "2020-01-01", 12)]);
        assert_eq!(state(), (Some(1.0), false), "the failed key wasn't tried");

        // With the whole cap free again, the next run does settle it.
        *store.undeletable.lock().unwrap() = None;
        pass(DAY).await;
        assert_eq!(waits(&store), [5 * MINUTE, DAY]);
        assert_eq!(keys(&store).await, [] as [String; 0]);
        assert_eq!(state(), (Some(0.0), true));
        task.abort();
    }

    /// The retry has less than the cap left here too, but room for all of
    /// the work, so it does settle the failure.
    #[tokio::test(start_paused = true)]
    async fn a_retry_that_gets_through_everything_is_clean() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let store = long_expired(3).await;
        *store.undeletable.lock().unwrap() = Some(|k| k.contains("part-0000000000000000002"));
        let task = start(&store, settings(false, CAP));
        pass(MINUTE).await;
        let rendered = recorder.handle().render();
        assert_eq!(metric(&rendered, "consecutive_failed_runs"), Some(1.0));
        assert_eq!(metric(&rendered, "last_success_timestamp_seconds"), None);

        *store.undeletable.lock().unwrap() = None;
        pass(5 * MINUTE).await;
        task.abort();
        assert_eq!(waits(&store), [5 * MINUTE]);
        assert_eq!(store.deletes.load(Ordering::SeqCst), 4);
        let rendered = recorder.handle().render();
        assert_eq!(metric(&rendered, "consecutive_failed_runs"), Some(0.0));
        assert!(metric(&rendered, "last_success_timestamp_seconds").is_some());
    }

    /// The alerts need to see each series before its first error.
    #[test]
    fn every_error_stage_starts_at_zero() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        metrics::with_local_recorder(&recorder, || init_metrics(&settings(false, CAP)));
        let rendered = recorder.handle().render();
        for stage in ["list", "delete", "refused"] {
            let series = format!("errors_total{{stage=\"{stage}\"}}");
            assert_eq!(metric(&rendered, &series), Some(0.0), "{stage}");
        }
    }

    /// More work than the cap is normal after a long outage: it must not
    /// keep a repaired fault looking like a failure.
    #[test]
    fn a_full_budget_run_that_reaches_the_cap_is_clean() {
        let mut pacer = Pacer::new(&settings(false, 4));
        let now = Instant::now();
        pacer.after_run(&outcome(1, 1), 4, now);
        let capped = ExpiryOutcome {
            cap_reached: true,
            ..outcome(4, 0)
        };
        assert_eq!(pacer.after_run(&capped, 4, now), Duration::from_secs(DAY));
        assert_eq!(pacer.failed_runs, 0);
    }

    fn outcome(delete_attempts: u64, delete_errors: u64) -> ExpiryOutcome {
        ExpiryOutcome {
            delete_errors,
            delete_attempts,
            ..ExpiryOutcome::default()
        }
    }

    #[test]
    fn a_spent_cap_waits_for_the_oldest_spend_but_never_less_than_the_backoff() {
        let started = Instant::now();
        let at = |minutes| started + Duration::from_mins(minutes);
        let mut pacer = Pacer::new(&settings(false, 4));
        assert_eq!(
            pacer.after_run(&outcome(3, 1), 4, at(0)),
            Duration::from_mins(5)
        );
        assert_eq!(pacer.budget(at(5)), 1);
        // The oldest spend is an interval old 1435 minutes from now, the
        // newest 1440.
        assert_eq!(
            pacer.after_run(&outcome(1, 1), 1, at(5)),
            Duration::from_mins(1435)
        );
        assert_eq!(pacer.budget(at(1439)), 0);
        assert_eq!(pacer.budget(at(1440)), 3);

        // A spend that comes free in a minute doesn't cut the backoff.
        let mut pacer = Pacer::new(&settings(false, 4));
        pacer.after_run(&outcome(3, 1), 4, at(0));
        assert_eq!(
            pacer.after_run(&outcome(1, 1), 1, at(1439)),
            Duration::from_mins(10)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn any_interval_sees_at_most_the_cap_in_deletes() {
        const LIMIT: usize = 25;
        // Every DELETE fails, so each run stops after ten: three part runs
        // spend the cap. The first day's are slow and the rest instant, so a
        // spend counted from its run's start would come free too early.
        let store = long_expired(100).await;
        *store.undeletable.lock().unwrap() = Some(|_| true);
        *store.delete_time.lock().unwrap() = Duration::from_mins(10);
        let task = start(&store, settings(false, LIMIT as u64));
        pass(DAY / 2).await;
        assert_eq!(store.deletes.load(Ordering::SeqCst), LIMIT as u64);
        *store.delete_time.lock().unwrap() = Duration::ZERO;
        pass(4 * DAY).await;
        task.abort();

        let sent = store.delete_times.lock().unwrap().clone();
        assert!(sent.len() >= 4 * LIMIT, "only {} sent", sent.len());
        for w in sent.windows(LIMIT + 1) {
            assert!(
                w[LIMIT] - w[0] >= Duration::from_secs(DAY),
                "{} DELETEs in {:?}",
                w.len(),
                w[LIMIT] - w[0]
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_dry_run_spends_none_of_the_cap() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let store = long_expired(3).await;
        // Another table fails, so the run is retried after listing its cap.
        *store.unlistable.lock().unwrap() = Some("train_reasons");
        let task = start(&store, settings(true, 3));
        pass(15 * MINUTE).await;
        task.abort();
        assert_eq!(waits(&store), [5 * MINUTE, 10 * MINUTE]);
        let rendered = recorder.handle().render();
        assert_eq!(
            metric(&rendered, r#"would_delete{table="trains"}"#),
            Some(3.0)
        );
        assert_eq!(store.deletes.load(Ordering::SeqCst), 0);
    }

    /// The value of `distant_signal_aggregator_archive_expiry_<name>`.
    fn metric(rendered: &str, name: &str) -> Option<f64> {
        let series = format!("distant_signal_aggregator_archive_expiry_{name} ");
        rendered
            .lines()
            .find_map(|l| l.strip_prefix(&series))
            .map(|v| v.parse().unwrap())
    }

    /// Settings `from_args` refuses: a protected prefix inside the archive.
    fn protecting_trains() -> ExpirySettings {
        ExpirySettings {
            protected_prefixes: vec![segments(&format!("{PREFIX}/trains"))],
            ..settings(false, CAP)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_protected_key_is_refused_and_counts_as_an_error() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let store = seeded().await;
        let e = Expirer::new(store.clone(), prefix(), protecting_trains());
        let out = e.run_once(d(TODAY), CAP).await;
        // Only the expired key of the unprotected table goes.
        assert_eq!(out.deleted, [("train_movement_events", 1)]);
        assert_eq!(
            (out.refused, out.delete_attempts, out.delete_errors),
            (2, 1, 0)
        );
        assert_eq!(store.deletes.load(Ordering::SeqCst), 1);
        for id in [1, 2] {
            let kept = key(
                "trains",
                if id == 1 { "2026-09-29" } else { "2026-09-30" },
                id,
            );
            assert!(keys(&store).await.contains(&kept), "{kept}");
        }
        let rendered = recorder.handle().render();
        assert_eq!(
            metric(&rendered, r#"errors_total{stage="refused"}"#),
            Some(2.0)
        );
        assert_eq!(metric(&rendered, r#"errors_total{stage="delete"}"#), None);

        // The loop treats it as a failed run.
        let store = long_expired(1).await;
        let task = start(&store, protecting_trains());
        pass(5 * MINUTE).await;
        task.abort();
        assert_eq!(waits(&store), [5 * MINUTE]);
        let rendered = recorder.handle().render();
        assert_eq!(metric(&rendered, "consecutive_failed_runs"), Some(2.0));
        assert_eq!(metric(&rendered, "last_success_timestamp_seconds"), None);
        assert_eq!(store.deletes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_run_stops_after_ten_failed_deletes_in_a_row() {
        // Ids 0 to 4 fail and 5 goes, so the count starts again at 6.
        let store = long_expired(40).await;
        *store.undeletable.lock().unwrap() = Some(|k| !k.contains("part-0000000000000000005"));
        let e = Expirer::new(store.clone(), prefix(), settings(false, CAP));
        let out = e.run_once(d(TODAY), CAP).await;
        assert_eq!((out.delete_attempts, out.delete_errors), (16, 15));
        assert_eq!(store.deletes.load(Ordering::SeqCst), 16);
    }

    /// Collects the messages logged at error level.
    #[derive(Clone, Default)]
    struct ErrorLog(Arc<Mutex<Vec<String>>>);

    impl ErrorLog {
        fn count(&self, part: &str) -> usize {
            let messages = self.0.lock().unwrap();
            messages.iter().filter(|m| m.contains(part)).count()
        }
    }

    impl<S: tracing::Subscriber> tracing_subscriber::layer::Layer<S> for ErrorLog {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            struct Message(String);
            impl tracing::field::Visit for Message {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    if field.name() == "message" {
                        self.0 = format!("{value:?}");
                    }
                }
            }
            if *event.metadata().level() == tracing::Level::ERROR {
                let mut message = Message(String::new());
                event.record(&mut message);
                self.0.lock().unwrap().push(message.0);
            }
        }
    }

    #[tokio::test]
    async fn failed_deletes_and_refused_keys_are_logged_up_to_a_limit() {
        use tracing_subscriber::layer::SubscriberExt;
        let log = ErrorLog::default();
        // With one live dispatcher, tracing-core lets a callsite that a
        // parallel test registers cache "never" for every thread. A second
        // one turns that shortcut off.
        let _second = tracing::Dispatch::new(tracing_subscriber::registry());
        let _guard =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(log.clone()));

        // Odd ids fail, so there are never ten failures in a row.
        let store = long_expired(60).await;
        *store.undeletable.lock().unwrap() = Some(odd_id);
        let e = Expirer::new(store.clone(), prefix(), settings(false, CAP));
        let out = e.run_once(d(TODAY), CAP).await;
        assert_eq!(out.delete_errors, 30);
        assert_eq!(log.count("DELETE failed"), 20);
        assert_eq!(log.count("further failed DELETEs not logged"), 1);

        let store = long_expired(30).await;
        let e = Expirer::new(store, prefix(), protecting_trains());
        let out = e.run_once(d(TODAY), CAP).await;
        assert_eq!(out.refused, 30);
        assert_eq!(log.count("refusing to delete"), 20);
        assert_eq!(log.count("further refused keys not logged"), 1);
    }

    fn odd_id(key: &str) -> bool {
        let id = key.trim_end_matches(".jsonl.zst");
        id.ends_with(['1', '3', '5', '7', '9'])
    }

    #[tokio::test(start_paused = true)]
    async fn retries_of_a_dry_run_delete_nothing() {
        let store = long_expired(3).await;
        let before = keys(&store).await;
        *store.unlistable.lock().unwrap() = Some("");
        let task = start(&store, settings(true, CAP));
        pass(MINUTE).await;
        *store.unlistable.lock().unwrap() = None;
        pass(DAY).await;
        task.abort();
        assert_eq!(waits(&store), [5 * MINUTE]);
        assert_eq!(store.deletes.load(Ordering::SeqCst), 0);
        assert_eq!(keys(&store).await, before);
    }

    #[tokio::test(start_paused = true)]
    async fn stopping_during_a_wait_ends_at_once() {
        let store = long_expired(3).await;
        *store.unlistable.lock().unwrap() = Some("");
        let task = start(&store, settings(false, CAP));
        pass(MINUTE).await;
        let stopped = Instant::now();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(stopped.elapsed(), Duration::ZERO);
        *store.unlistable.lock().unwrap() = None;
        pass(DAY).await;
        assert_eq!(store.runs.lock().unwrap().len(), 1);
        assert_eq!(store.deletes.load(Ordering::SeqCst), 0);
    }
}
