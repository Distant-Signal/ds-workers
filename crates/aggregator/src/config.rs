use clap::Parser;
use ds_lines::{LineCatalogue, parse_lines};

/// Rejects a negative retention value, loudly, at startup.
///
/// Signal Box Audit Low finding: every `*_retention_days`/
/// `*_retention_hours` field below feeds a `queries.rs` prune query shaped
/// like `WHERE <col> < (CURRENT_DATE - $1::int)` or
/// `NOW() - ($1 || ' days')::interval`. Subtracting a NEGATIVE value flips
/// the arithmetic into ADDITION -- `CURRENT_DATE - (-7)` is 7 days in the
/// FUTURE, so `day < CURRENT_DATE - (-7)` matches every row up to and
/// including today, deleting current data instead of the old/stale data
/// the cutoff is supposed to target. A negative value could only ever
/// reach here via a typo'd or deliberately hostile `--*-retention-days`/
/// env var -- there is no legitimate reason to configure one -- so this
/// fails startup outright rather than silently accepting it, the same
/// "fail loud on bad config" convention `parse_lines`/`parse_stanox_crs`
/// already use for THEIR own `value_parsers` (see `common::config::parse_lines`'s
/// doc comment).
fn non_negative_retention(s: &str) -> anyhow::Result<i64> {
    let value: i64 = s
        .parse()
        .map_err(|e| anyhow::anyhow!("invalid retention value {s:?}: {e}"))?;
    anyhow::ensure!(
        value >= 0,
        "retention value must not be negative, got {value} -- a negative retention window \
         becomes a FUTURE cutoff that deletes today's data instead of old data"
    );
    Ok(value)
}

/// RDM's ceiling, in days, on every copy of LDBWS-derived data. The pinned
/// board tables may not be held longer than this
/// (`Config::ldbws_pinned_boards_max_days`).
pub(crate) const LDBWS_CEILING_DAYS: i64 = 300;

/// Like [`non_negative_retention`], and refuses a value above
/// [`LDBWS_CEILING_DAYS`]: that bound is RDM's licence ceiling, not a tuning
/// knob, so a larger value fails startup rather than being clamped quietly.
fn ldbws_ceiling_retention(s: &str) -> anyhow::Result<i64> {
    let value = non_negative_retention(s)?;
    anyhow::ensure!(
        value <= LDBWS_CEILING_DAYS,
        "LDBWS_PINNED_BOARDS_MAX_DAYS must not exceed {LDBWS_CEILING_DAYS}, got {value}: RDM's \
         {LDBWS_CEILING_DAYS}-day ceiling applies to every copy of LDBWS-derived data"
    );
    Ok(value)
}

/// CLI/env configuration for the `aggregator` service.
/// `Debug` is safe to log: every credential is a [`ds_runtime::secret::Secret`]
/// (SVC-12).
#[derive(Debug, Parser)]
pub(crate) struct Config {
    #[arg(long, env, hide_env_values = true)]
    pub database_url: ds_runtime::secret::Secret,

    /// The line catalogue, loaded once at startup: the one built into the
    /// binary (`ds_lines::EMBEDDED`), or a directory of line-catalogue TOML
    /// files. Same default as the `api` crate's `--lines-dir`, since both
    /// load the same catalogue independently (see the plan's Global
    /// Constraints on keeping this behind a narrow, swappable interface).
    #[arg(long = "lines-dir", env = "LINES_DIR", default_value = ds_lines::EMBEDDED, value_parser = parse_lines)]
    pub lines: LineCatalogue,

    /// DESIGN.md §4 target cadence is "every 30-60s"; 60 is the
    /// conservative end.
    #[arg(long, env, default_value_t = 60)]
    pub poll_interval_secs: u64,

    /// How long to keep `line_status_history` rows before pruning them.
    #[arg(long, env, default_value_t = 7, value_parser = non_negative_retention)]
    pub history_retention_days: i64,

    /// How long to keep `line_status_daily_stats` rows before pruning them.
    /// `line_status_daily_stats` is fed by LDBWS-derived `StationSample`
    /// data (see `common::SampleStats`'s doc comment), and RDM's Live
    /// Departure Board licence (Schedule 1 §9) requires deleting all data
    /// received within 1 year. 300 leaves real margin under that 365-day
    /// ceiling to comfortably absorb poll/prune cadence, mirroring
    /// `history_retention_days`'s shape exactly. See
    /// docs/superpowers/plans/2026-09-01-ldbws-data-retention.md (Task 2)
    /// for the full finding and remediation plan -- the exact number below
    /// 365 remains a product/UX call (how far back the Trends tab should
    /// let a user scroll, docs/superpowers/specs/2026-08-31-line-history-graphics-design.md,
    /// Open question 1), this default just guarantees a ceiling exists.
    #[arg(long, env, default_value_t = 300, value_parser = non_negative_retention)]
    pub daily_stats_retention_days: i64,

    /// How long to keep `line_status_half_hourly_stats` rows before
    /// pruning them.
    ///
    /// Bumped from 48 hours to 840 (35 days) by
    /// docs/superpowers/specs/2026-09-05-configurable-trend-granularity-design.md
    /// Decision 3: this table is now also read directly (30-minute
    /// granularity) AND grouped into 1-hour/6-hour buckets
    /// (`crates/api/src/data/queries.rs`'s `sub_daily_stats_for_range`) by
    /// the History page's Trends tab, over the user's actual selected
    /// range -- up to the existing 30-day `RangePreset` ceiling, plus a
    /// 5-day buffer. 48 hours was sized only for the line-info page's
    /// fixed rolling-24h embed (`HalfHourlyTrendsResults`), which still
    /// only ever requests the most recent 24 hours regardless of this
    /// value -- this bump is purely additive for that view, unchanged
    /// behavior.
    ///
    /// This table is fed the SAME LDBWS-derived `SampleStats` value as
    /// `line_status_daily_stats` every cycle (`main.rs`'s `run_cycle`), so
    /// the same RDM Live Departure Board licence lineage applies: the
    /// repo owner confirmed directly that "half-hourly is still fine as
    /// long as we aren't retaining for more than 300 days" -- the same
    /// 300-day ceiling `daily_stats_retention_days` already uses. 840
    /// hours (35 days) clears that with enormous margin, mirroring
    /// `daily_stats_retention_days`'s own "real margin under a hard
    /// compliance ceiling, not a number picked to just barely clear it"
    /// reasoning.
    ///
    /// This field's UNIT is unchanged from the table's original
    /// 1-hour-bucket era: retention is measured in wall-clock hours, not
    /// bucket count. At 840 hours, storage is ~105 lines x 48 rows/day x
    /// 35 days ~= 176,400 rows -- trivial for Postgres, same order of
    /// magnitude this repo's specs have called "trivial" elsewhere.
    #[arg(long, env, default_value_t = 840, value_parser = non_negative_retention)]
    pub half_hourly_stats_retention_hours: i64,

    /// How long to keep `full_coverage_line_stats` rows (one per line per
    /// rail day since 2026-09-27; previously one overwritten row per line),
    /// in whole service dates.
    ///
    /// These are per-line daily aggregates derived from TRUST movements
    /// (counts and an average delay, no raw events), kept so a day's
    /// full-coverage result -- and whether it was `partial` -- can be
    /// audited against `line_status_daily_coverage_stats` before
    /// full-coverage is ever enabled for a line. 90 days covers a quarter
    /// of pilot evaluation at ~250 rows a day (~22k rows), well inside the
    /// 300-day ceiling the sibling LDBWS-derived stats tables keep.
    #[arg(long, env, default_value_t = 90, value_parser = non_negative_retention)]
    pub full_coverage_line_stats_retention_days: i64,

    /// How long to keep `trust_event_backlog` rows before pruning them.
    ///
    /// DEFAULT IS 1 DAY, DELIBERATELY. The design spec this table
    /// implements
    /// (docs/superpowers/specs/2026-09-05-trust-event-backlog-design.md,
    /// Decision 5) found only a secondhand, imprecisely sourced citation
    /// that TRUST/Train Movements retention is unrestricted by licence --
    /// genuinely favorable evidence, but weaker than the quoted-clause
    /// standard this repo holds itself to for LDBWS
    /// (docs/superpowers/plans/2026-09-01-ldbws-data-retention.md). A
    /// human must confirm TRUST's real licence terms directly with RDM
    /// before this value is ever configured above 1 in a real production
    /// deployment -- do not bump this default, or any Helm values.yaml
    /// default derived from it, without that confirmation happening
    /// first. See
    /// docs/superpowers/plans/2026-09-05-trust-event-backlog-plan.md's
    /// own "Scope decision: retention tier and the licensing safeguard"
    /// section.
    #[arg(long, env, default_value_t = 1, value_parser = non_negative_retention)]
    pub trust_event_backlog_retention_days: i64,

    /// How long to keep `trains` (and, via CASCADE,
    /// `train_movement_events`/`train_current_state`) rows before pruning
    /// them. Reuses the past-dates sibling design's own 30-day figure
    /// (docs/superpowers/specs/2026-09-06-schedule-line-population-past-dates-design.md)
    /// rather than inventing a second number for a structurally similar
    /// concern -- see this plan's Global Constraints. Unlike
    /// `trust_event_backlog_retention_days`'s cautious default-1-until-licence-
    /// confirmed posture, this can default straight to 30 from day one: the
    /// RDM licensing question that caution exists to enforce has already been
    /// confirmed clear by the repo owner for this data.
    #[arg(long, env, default_value_t = 30, value_parser = non_negative_retention)]
    pub trains_retention_days: i64,

    /// How long to keep `schedule_destination_departures` rows before
    /// pruning them, in whole service dates.
    ///
    /// **8, not 1**, and the difference matters. 1 would match
    /// `trust_event_backlog_retention_days` above, but that default exists
    /// to enforce an RDM licensing safeguard for TRUST Train Movements
    /// data -- a constraint that does not apply to CIF SCHEDULE timetable
    /// data at all. Copying the number would copy a restriction that isn't
    /// real here while giving up the margin that is: `service_date` is a
    /// RAIL day, which crosses midnight, and a CIF delivery can land late,
    /// so a too-tight window can delete a still-searchable day shortly
    /// before its replacement arrives.
    ///
    /// `GET /public/trains/search` can now search up to 7 days INTO THE
    /// PAST (`crates/api/src/routes/trains.rs::SEARCH_WINDOW_BACKWARD_DAYS`)
    /// -- unlike the "nothing reads a past service date" reasoning this
    /// default used to be justified by, this window now has a real reader.
    /// 8, not 7: one extra day of safety margin beyond the search window,
    /// the same reasoning this field's default has always used (previously
    /// "2 rather than 1" for the identical reason), so a boundary date
    /// can't flake into a 404 if `aggregator`'s prune cycle runs against
    /// that date moments before a request for it lands. See
    /// docs/superpowers/specs/2026-09-09-trains-search-multi-day-design.md
    /// §1.2/§3.
    ///
    /// At ~377,000 rows per day, 8 days is ~3,016,000 rows and roughly
    /// 600MB with the index (§1.3 of the design doc above; that section's
    /// own ~675MB figure is the 9-day TOTAL resident size once today's own
    /// unretained row is counted alongside this 8-day backward window, not
    /// a second estimate of this field's own retained span).
    ///
    /// Unlike `trust_event_backlog_retention_days` there is deliberately NO
    /// warning emitted when this is configured higher: nothing legal is at
    /// stake, only disk.
    #[arg(long, env, default_value_t = 8, value_parser = non_negative_retention)]
    pub schedule_destination_departures_retention_days: i64,

    /// Retention window, in days of `service_date`, for the OTHER three
    /// CIF-derived published products: `schedule_calling_points_full`,
    /// `schedule_network_departures` and `schedule_line_population` (which
    /// has its own shorter `schedule_line_population_retention_days` below
    /// since 2026-10-01).
    ///
    /// **None of the three had a pruning job anywhere in this repo until
    /// 2026-09-25, and all three genuinely accrue.** The reasoning that
    /// justified leaving them alone -- "their wholesale replace is scoped per
    /// `(crs, service_date)` / `(line_id, service_date)` over a bounded key
    /// space, so steady-state size is trivial" -- was only ever half true: the
    /// KEY space is bounded, but `service_date` is not one of the bounds.
    /// `schedule-reference` publishes a new `service_date` on every delivery
    /// (and, for `schedule_calling_points_full`, every date of its forward
    /// window -- today to today+28 by default, `schedule-reference`'s
    /// `SCHEDULE_FORWARD_PUBLISH_DAYS` -- per cycle), so each product grows
    /// by roughly a day's worth of rows per day,
    /// forever. `schedule_calling_points_full` is the one that actually hurts:
    /// it is one row per calling point of every non-cancelled schedule --
    /// realistically 2-3x `schedule_destination_departures`' ~377,000 rows per
    /// date, since it includes the passing points and junction TIPLOCs that
    /// product excludes.
    ///
    /// 8, matching `schedule_destination_departures_retention_days` above, for
    /// the same reason: it is one day past the 7-day backward window
    /// `crates/api/src/routes/trains.rs`'s `SEARCH_WINDOW_BACKWARD_DAYS` works
    /// in, so a boundary date cannot flake into a 404 because a prune ran
    /// moments before a request for it landed. Retention only ever prunes
    /// PAST dates (`service_date < CURRENT_DATE - N`); the forward window
    /// (`schedule-reference`'s `SCHEDULE_FORWARD_PUBLISH_DAYS`) is
    /// independent of it.
    ///
    /// **One known consequence, stated rather than hidden:** beyond this
    /// window, `journey::build_journey_stops`' fallback read of
    /// `schedule_calling_points_full` for an old TRACKED train (`trains` rows
    /// live up to `trains_retention_days`, 30) finds nothing. That fallback is
    /// already the second source -- `trains.calling_points`, populated by
    /// schedule-matching, is the primary one -- and keeping ~1M rows/day for 30
    /// days to serve it would cost several GB. If that fallback ever needs to
    /// reach further back, raise this deliberately and budget the disk;
    /// `service_date` partitioning with a partition swap is the right
    /// mitigation before a longer unpartitioned window.
    ///
    /// Rows of a train a journey leg is bound to are kept past this window
    /// (`TRAINS_SNAPSHOT_GUARD_MAX_DAYS`; docs/cold-archive.md, "Pinned
    /// schedule, Darwin and board rows"), so it bounds the unpinned rows only.
    ///
    /// Like `schedule_destination_departures_retention_days`, and unlike
    /// `trust_event_backlog_retention_days`, nothing legal is at stake in
    /// raising this -- only disk -- so no warning is emitted.
    #[arg(long, env, default_value_t = 8, value_parser = non_negative_retention)]
    pub schedule_derived_products_retention_days: i64,

    /// Retention window, in days of `service_date`, for
    /// `schedule_line_population` alone; it overrides
    /// `schedule_derived_products_retention_days` for that table. `3` keeps
    /// today and the three days before (`service_date < CURRENT_DATE - 3`
    /// is pruned).
    ///
    /// **Why shorter (Train Register N3, 2026-10-01).** Each row is one
    /// line's whole day of schedules with every calling point, ~8.8 MB of
    /// JSON on average and up to ~31 MB. Measured in production that day:
    /// 9 dates x 243 rows, 1.5 GB of TOAST, and ~2.1 GB of JSON text per
    /// date. The nightly `pg_dump` writes that text out (~17 GB through one
    /// `gzip -9`) and spent 481 s on this one table, ~8x any other. The
    /// table was already at its steady state (8 days of retention, one date
    /// published per day), so it would not shrink by itself, and recompressing
    /// it with lz4 would not shorten the dump, which costs per byte of text.
    ///
    /// Nothing needs the older dates:
    /// - `full-coverage-consumer` reads today and tomorrow only;
    /// - the pending-pin and NR-primary schedule-match sweeps reach back 2
    ///   days (`list_pending_pins_for_schedule_match`,
    ///   `reconciliation`'s candidate query);
    /// - `schedule-reference` publishes only the current date.
    ///
    /// The one reader that can ask for an older date is the public
    /// `/Train/{uid}/{date}` enrichment of a train that was never
    /// schedule-matched while its date was recent. Beyond this window it
    /// finds no population and serves the train without the schedule
    /// overlay, as it already does past the 8-day window. Every tracked or
    /// already-matched train keeps its schedule on `trains`.
    ///
    /// 3 cuts the table, and the dump time spent on it, by more than half
    /// (9 dates to 4). One day of slack over the sweeps' 2 covers the
    /// UTC/London date boundary.
    #[arg(long, env, default_value_t = 3, value_parser = non_negative_retention)]
    pub schedule_line_population_retention_days: i64,

    /// How long to keep a `trains` row (and its cascaded
    /// `train_movement_events`/`train_current_state` rows) when NO
    /// `train_subscriptions` row references it (`trains_id`) -- i.e.
    /// nobody ever pinned this journey. `trains_retention_days` above
    /// still governs a train with at least one subscription: a real user
    /// tracked that journey, and their history for it should not
    /// disappear sooner just because this shorter tier shipped. This
    /// field only shortens the window for the orphan case -- rows this
    /// service itself resolved from the schedule/TRUST feeds but that no
    /// one is actually watching, which make up the bulk of `trains` at
    /// national scale and have no per-user value once stale. 14 (2
    /// weeks) is comfortably under the existing 30-day
    /// `trains_retention_days` default, and reuses the same already-
    /// confirmed-clear RDM licensing posture that default's own doc
    /// comment cites -- this is a narrower cut of the same data, not a
    /// new licensing question.
    #[arg(long, env, default_value_t = 14, value_parser = non_negative_retention)]
    pub untracked_trains_retention_days: i64,

    /// Hard upper bound, in days since `service_date`, on the journey hold
    /// (the variable keeps its first name, `TRAINS_SNAPSHOT_GUARD_MAX_DAYS`,
    /// which the chart already lists). A `trains` row in any version of
    /// a journey, the current one or an earlier one, is kept, with its
    /// movement events, current state and reasons, for as long as the journey
    /// exists, whatever `trains_retention_days` and
    /// `untracked_trains_retention_days` say: the api deletes the journey when
    /// it passes the journey retention (548 days), which releases the train. Past this bound the row is pruned anyway, so
    /// a journey retention that stopped running cannot grow `trains` without
    /// bound (a WARN counts those rows). Keep it above the journey retention;
    /// 0 turns the hold off. Needs the aggregator role's SELECT on
    /// the view `journey_version_trains` (ds-core).
    #[arg(long, env, default_value_t = 600, value_parser = non_negative_retention)]
    pub trains_snapshot_guard_max_days: i64,

    /// How long, in days after the row's own `polled_at`, the journey hold
    /// keeps the LDBWS-derived `tracked_stop_boards` and
    /// `tracked_stop_arrival_boards` rows of a pinned train. The rest of the
    /// hold (`trains_snapshot_guard_max_days`) is unaffected. RDM's
    /// 300-day ceiling applies to every copy of LDBWS data, so a value above
    /// 300 is refused at startup. A pinned board polled more than this many
    /// days ago is deleted by the next retention run; 0 turns the hold off
    /// for the boards (the ordinary 24-hour rule). Decision of 2026-11-22
    /// (DS-638); docs/cold-archive.md, "Pinned schedule, Darwin and board rows".
    #[arg(long, env, default_value_t = 300, value_parser = ldbws_ceiling_retention)]
    pub ldbws_pinned_boards_max_days: i64,

    /// Port for the aggregator's Prometheus `/metrics` endpoint. The
    /// aggregator has no HTTP server of its own, so `ds_runtime::metrics::install`
    /// starts a dedicated listener on this port.
    #[arg(long, env, default_value_t = 9091)]
    pub metrics_port: u16,

    /// Whether to start this service's Prometheus `/metrics` listener at
    /// all. Distinct from `metrics_port` (which port to use IF started) --
    /// this is what actually satisfies "metrics.enabled=false leaves the
    /// service working exactly as it does today" (see the Helm chart's
    /// `metrics.enabled` value and this branch's final whole-branch
    /// review, Important finding #2): omitting the containerPort/env/
    /// annotations in the chart alone does not stop the process from
    /// listening, since Kubernetes container ports are purely
    /// declarative.
    #[arg(long, env, default_value_t = true)]
    pub metrics_enabled: bool,

    /// `/livez` (liveness: loop progress) and `/healthz` (readiness: also
    /// false until the initial database connection is up) -- SVC-08/INF-5.
    #[command(flatten)]
    pub health: ds_runtime::service_args::HealthArgs,

    /// Global override for `LineDefinition.full_coverage_enabled`
    /// (Decision 3's per-line TOML rollout gate, `crates/common/src/lib.rs`).
    /// When `true`, `aggregation::merge_full_coverage` treats EVERY
    /// catalogued line as full-coverage-enabled, regardless of what its
    /// own `lines/*.toml` entry sets -- a single runtime flag to flip on
    /// full coverage everywhere at once, instead of editing 100+ TOML
    /// files. Default `false` is deliberate: this flag must never
    /// silently change behavior for a deployment that doesn't explicitly
    /// set it, and `true` is never baked in here as the default (that
    /// would require a rebuild to ever revert) -- an operator opts in via
    /// this env var / the Helm chart's `aggregator.fullCoverageEnabledDefault`
    /// value.
    #[arg(long, env, default_value_t = false)]
    pub full_coverage_enabled_default: bool,

    /// Which live board departures count for a line's LDBWS-inferred
    /// status and sample stats (`crate::sample_filter`): `legacy` (the
    /// default, today's rule exactly), `shadow` (legacy decides; the
    /// `touches` rule is evaluated beside it and the difference recorded in
    /// the `aggregator_sample_filter_*` metrics) or `touches` (a filtered
    /// line also counts its operators' trains whose pattern touches its
    /// distinguishing stations). Any other value fails startup.
    #[arg(long, env, value_enum, default_value_t = crate::sample_filter::SampleFilterMode::Legacy)]
    pub sample_filter_mode: crate::sample_filter::SampleFilterMode,

    /// Where the board-inferred status comes from (`crate::darwin_shadow`,
    /// docs/darwin-shadow.md): `ldbws` (the default) or `shadow` (LDBWS
    /// still decides; a Darwin-derived sample is built and compared with it
    /// in the `aggregator_darwin_*` metrics). Any other value fails startup.
    #[arg(long, env, value_enum, default_value_t = crate::darwin_shadow::SampleSource::Ldbws)]
    pub sample_source: crate::darwin_shadow::SampleSource,

    /// The fewest affected trains (cancelled, or delayed or skipping a
    /// stop) a live-board-inferred line status needs before it is reported
    /// as anything but Good Service. With fewer, the status stays Good
    /// Service and
    /// `distant_signal_aggregator_single_train_reports_suppressed_total`
    /// counts the suppressed report. Incident, Knowledgebase and TRUST
    /// based statuses are not affected. `1` is the old rate-only rule.
    #[arg(long, env, default_value_t = crate::sample_filter::DEFAULT_MIN_AFFECTED_TRAINS)]
    pub min_affected_trains: usize,

    /// Optional archive-then-delete cold storage for retention prunes
    /// (`ARCHIVE_*` env vars). Off by default; see `crate::archive`.
    #[command(flatten)]
    pub archive: crate::archive::ArchiveArgs,

    /// Windowed full-coverage severity (`FULL_COVERAGE_WINDOW_*`). Off by
    /// default; see `crate::full_coverage_window`.
    #[command(flatten)]
    pub full_coverage_window: crate::full_coverage_window::WindowArgs,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn minimal_args(extra: &[&str]) -> Vec<String> {
        let mut args = vec![
            "aggregator".to_string(),
            "--database-url".to_string(),
            "postgres://user:pass@localhost/db".to_string(),
        ];
        args.extend(extra.iter().map(ToString::to_string));
        args
    }

    /// With no `--lines-dir`, the aggregator matches against the embedded
    /// catalogue (`ds_lines` proves that equals `lines/`).
    #[test]
    fn the_default_catalogue_is_the_embedded_one() {
        let config = Config::try_parse_from(minimal_args(&[])).expect("parses");
        let embedded = ds_lines::embedded().expect("embedded catalogue");
        assert!(!config.lines.is_empty());
        let ids = |lines: &[common::LineDefinition]| -> Vec<String> {
            lines.iter().map(|l| l.id.clone()).collect()
        };
        assert_eq!(ids(&config.lines), ids(&embedded));
    }

    #[test]
    fn a_negative_retention_days_value_is_rejected_at_parse_time() {
        // Signal Box Audit Low finding: a negative retention value becomes
        // a FUTURE cutoff (`CURRENT_DATE - (-7)`), which would delete
        // TODAY's data instead of old data. This must fail startup loudly,
        // not silently parse.
        let result = Config::try_parse_from(minimal_args(&["--history-retention-days", "-7"]));
        assert!(
            result.is_err(),
            "a negative history_retention_days must be rejected at parse time"
        );
    }

    #[test]
    fn every_retention_field_rejects_a_negative_value() {
        for flag in [
            "--history-retention-days",
            "--daily-stats-retention-days",
            "--half-hourly-stats-retention-hours",
            "--trust-event-backlog-retention-days",
            "--trains-retention-days",
            "--schedule-destination-departures-retention-days",
            "--schedule-derived-products-retention-days",
            "--untracked-trains-retention-days",
        ] {
            let result = Config::try_parse_from(minimal_args(&[flag, "-1"]));
            assert!(
                result.is_err(),
                "{flag} must reject a negative value, but parsing succeeded"
            );
        }
    }

    #[test]
    fn the_pinned_board_hold_is_refused_above_the_rdm_ceiling() {
        for value in ["301", "600", "-1"] {
            assert!(
                Config::try_parse_from(minimal_args(&["--ldbws-pinned-boards-max-days", value]))
                    .is_err(),
                "{value} must be refused: RDM's 300-day ceiling is a licence rule"
            );
        }
        for (value, want) in [("300", 300), ("299", 299), ("0", 0)] {
            let config =
                Config::try_parse_from(minimal_args(&["--ldbws-pinned-boards-max-days", value]))
                    .expect("at or under the ceiling is accepted");
            assert_eq!(config.ldbws_pinned_boards_max_days, want);
        }
    }

    #[test]
    fn a_non_negative_retention_days_value_still_parses_normally() {
        let config = Config::try_parse_from(minimal_args(&["--history-retention-days", "0"]))
            .expect("zero is a valid (if aggressive) retention window");
        assert_eq!(config.history_retention_days, 0);
    }

    #[test]
    fn default_retention_values_parse_with_no_overrides() {
        // Regression against accidentally requiring the new value_parser
        // args to be explicitly supplied: every default must still parse
        // cleanly on its own.
        let config =
            Config::try_parse_from(minimal_args(&[])).expect("defaults alone must still parse");
        assert_eq!(config.history_retention_days, 7);
        assert_eq!(config.daily_stats_retention_days, 300);
        assert_eq!(config.full_coverage_line_stats_retention_days, 90);
        assert_eq!(config.half_hourly_stats_retention_hours, 840);
        assert_eq!(config.trust_event_backlog_retention_days, 1);
        assert_eq!(config.trains_retention_days, 30);
        assert_eq!(config.schedule_destination_departures_retention_days, 8);
        assert_eq!(config.schedule_derived_products_retention_days, 8);
        assert_eq!(config.schedule_line_population_retention_days, 3);
        assert_eq!(config.untracked_trains_retention_days, 14);
        assert_eq!(config.trains_snapshot_guard_max_days, 600);
        assert_eq!(config.ldbws_pinned_boards_max_days, 300);
        assert!(
            !config.archive.archive_enabled,
            "archiving must be off unless explicitly enabled"
        );
        let expiry = &config.archive.expiry;
        assert!(
            !expiry.archive_expiry_enabled,
            "archive expiry is off by default"
        );
        assert!(
            expiry.archive_expiry_dry_run,
            "archive expiry is dry-run by default"
        );
        assert_eq!(expiry.archive_expiry_retention_days, 730);
        assert_eq!(expiry.archive_expiry_max_deletes_per_run, 20_000);
        assert_eq!(expiry.archive_protected_prefixes, [] as [String; 0]);
        let window = &config.full_coverage_window;
        assert_eq!(
            window.mode,
            crate::full_coverage_window::WindowMode::Off,
            "windowed full coverage is off unless explicitly enabled"
        );
        assert_eq!(window.full_coverage_window_enforce_lines, "");
        assert_eq!(window.full_coverage_window_min_escalation_rank, 4);
        assert_eq!(window.full_coverage_window_stats_retention_days, 14);
        assert_eq!(
            window.full_coverage_window_sparse_enforce_lines, "",
            "sparse all-cancelled verdicts are shadow-only by default"
        );
        assert_eq!(window.full_coverage_sparse_min_cancelled, 2);
        assert_eq!(
            config.sample_filter_mode,
            crate::sample_filter::SampleFilterMode::Legacy,
            "the sample filter keeps today's rule unless explicitly switched"
        );
        assert_eq!(config.min_affected_trains, 2);
    }

    #[test]
    fn min_affected_trains_parses_and_rejects_non_numbers() {
        let config = Config::try_parse_from(minimal_args(&["--min-affected-trains", "1"]))
            .expect("a count parses");
        assert_eq!(config.min_affected_trains, 1);
        assert!(Config::try_parse_from(minimal_args(&["--min-affected-trains", "two"])).is_err());
    }

    #[test]
    fn the_sample_source_is_ldbws_unless_set_to_shadow() {
        use crate::darwin_shadow::SampleSource;
        let parse = |extra: &[&str]| Config::try_parse_from(minimal_args(extra));
        assert_eq!(
            parse(&[]).expect("parses").sample_source,
            SampleSource::Ldbws
        );
        let shadow = parse(&["--sample-source", "shadow"]).expect("parses");
        assert_eq!(shadow.sample_source, SampleSource::Shadow);
        // Phase 1 has no cutover.
        assert!(parse(&["--sample-source", "darwin"]).is_err());
    }

    #[test]
    fn the_sample_filter_mode_parses_and_rejects_unknown_values() {
        use crate::sample_filter::SampleFilterMode;
        for (value, want) in [
            ("legacy", SampleFilterMode::Legacy),
            ("shadow", SampleFilterMode::Shadow),
            ("touches", SampleFilterMode::Touches),
        ] {
            let config = Config::try_parse_from(minimal_args(&["--sample-filter-mode", value]))
                .expect("a known mode parses");
            assert_eq!(config.sample_filter_mode, want);
            assert_eq!(want.as_str(), value);
        }
        for value in ["on", "enforce", ""] {
            assert!(
                Config::try_parse_from(minimal_args(&["--sample-filter-mode", value])).is_err(),
                "{value:?} must be refused"
            );
        }
    }

    #[test]
    fn archive_expiry_flags_parse() {
        let config = Config::try_parse_from(minimal_args(&[
            "--archive-expiry-enabled",
            "true",
            "--archive-expiry-dry-run",
            "false",
            "--archive-protected-prefixes",
            "mine-bringer/backups/,mine-bringer/pgbackrest/",
        ]))
        .unwrap();
        let expiry = &config.archive.expiry;
        assert!(expiry.archive_expiry_enabled);
        assert!(!expiry.archive_expiry_dry_run);
        assert_eq!(
            expiry.archive_protected_prefixes,
            ["mine-bringer/backups/", "mine-bringer/pgbackrest/"]
        );
    }

    #[test]
    fn the_window_mode_and_allowlist_parse() {
        let config = Config::try_parse_from(minimal_args(&[
            "--full-coverage-window-mode",
            "shadow",
            "--full-coverage-window-enforce-lines",
            "a,b",
        ]))
        .unwrap();
        assert_eq!(
            config.full_coverage_window.mode,
            crate::full_coverage_window::WindowMode::Shadow
        );
        assert!(
            Config::try_parse_from(minimal_args(&["--full-coverage-window-mode", "on"])).is_err()
        );
    }
}
