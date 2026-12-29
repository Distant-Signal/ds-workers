//! `enricher refill-causes`: rereads the cause every stored incident states
//! (`cause.rs`) and stores it, without a model call. Incidents extracted
//! before the live path did this hold the model's guess, or `other` where
//! the text states a cause. Runbook: docs/enricher-causes.md.
//!
//! ```text
//! enricher refill-causes --dry-run     # report only
//! enricher refill-causes               # write
//! enricher refill-causes --restore < changes.log
//! ```
//!
//! - **Bounded.** It walks `incidents` in primary-key order with a keyset
//!   cursor, `--batch-size` at a time, on one connection, and writes each
//!   batch with one short `UPDATE`.
//! - **Safe beside the running enricher.** A write only lands while the row
//!   still holds the category and the text that were read
//!   (`queries::write_causes`).
//! - **Only stated causes.** An incident whose texts state none ends up with
//!   none (`other`): what was stored was a guess.
//! - **Repeatable.** The reading depends only on the stored texts, so a
//!   second run changes nothing.
//! - **Quiet.** Only `extracted_category` changes. Nothing else derives from
//!   it: no history row, status, push or re-extraction follows.
//! - **Reversible.** Each change is printed as one line with the old value
//!   before it is written, whatever `RUST_LOG` says, and `--restore` reads
//!   the lines back. A run that can't print them stops.

use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, Write};
use std::process::ExitCode;
use std::time::Duration;

use anyhow::Context;
use clap::Parser;
use common::text_hash::text_hash;
use ds_runtime::secret::Secret;
use ds_store::maintenance::Needs;
use sqlx::PgPool;

use crate::category::FALLBACK;
use crate::cause;
use crate::queries::{self, CauseChange, TextVersion};

const TOOL: &str = "enricher refill-causes";
const ROLE: &str = "the enricher role (distant_signal_enricher)";
const NEEDS: &[Needs] = &[
    Needs::Table {
        table: "incidents",
        privilege: "SELECT",
    },
    Needs::Table {
        table: "incident_history",
        privilege: "SELECT",
    },
    Needs::Column {
        table: "incidents",
        column: "extracted_category",
        privilege: "UPDATE",
    },
];
/// The message of the line printed for each change, which `--restore` reads.
const CHANGE: &str = "cause change";
/// `old` in that line when nothing was stored.
const UNSET: &str = "(unset)";

/// `enricher refill-causes`: store the cause each incident's text states.
#[derive(Debug, Parser)]
#[command(
    name = "enricher refill-causes",
    bin_name = "enricher refill-causes",
    version
)]
struct Args {
    /// The database, as the enricher role.
    #[arg(long, env, hide_env_values = true)]
    database_url: Option<Secret>,
    /// Report what would change, write nothing.
    #[arg(long)]
    dry_run: bool,
    /// Undo a run: read its log on stdin and put each old value back, where
    /// the row still holds the value that run wrote.
    #[arg(long, conflicts_with_all = ["after", "until"])]
    restore: bool,
    /// Rows read, and at most updated, per batch.
    #[arg(long, default_value_t = 200, value_parser = clap::value_parser!(i64).range(1..=1000))]
    batch_size: i64,
    /// Start after this `incident_id` (a previous run's last logged `cursor`).
    #[arg(long)]
    after: Option<String>,
    /// Stop after this `incident_id` (inclusive): a trial run over a slice.
    #[arg(long)]
    until: Option<String>,
    /// Pause between batches, in milliseconds.
    #[arg(long, default_value_t = 100)]
    pause_ms: u64,
}

/// The walk's settings.
#[derive(Debug, Clone, Default)]
struct Options {
    dry_run: bool,
    batch_size: i64,
    after: Option<String>,
    until: Option<String>,
    pause: Duration,
}

/// What a run saw and did.
#[derive(Debug, Default, PartialEq, Eq)]
struct Report {
    /// Rows read.
    examined: u64,
    /// Rows that gain a cause: nothing, or `other`, was stored.
    filled: u64,
    /// Rows whose stored cause is replaced by the one stated.
    corrected: u64,
    /// Rows whose stored cause becomes `other`: no version states a cause, or
    /// the text states one outside the set.
    cleared: u64,
    /// Rows written (0 on a dry run).
    updated: u64,
    /// Rows that changed between the read and the write, left alone.
    skipped: u64,
    /// Every (stored, new) pair with its row count.
    changes: BTreeMap<(String, String), u64>,
    /// The last `incident_id` walked, for `--after`.
    cursor: Option<String>,
}

/// One incident as stored.
#[derive(Debug, Clone, sqlx::FromRow)]
struct Row {
    incident_id: String,
    summary: String,
    description: String,
    extracted_category: Option<String>,
}

async fn load_batch(
    pool: &PgPool,
    after: Option<&str>,
    options: &Options,
) -> sqlx::Result<Vec<Row>> {
    sqlx::query_as(
        "SELECT incident_id, summary, description, extracted_category FROM incidents \
         WHERE ($1::text IS NULL OR incident_id > $1) \
           AND ($2::text IS NULL OR incident_id <= $2) \
         ORDER BY incident_id LIMIT $3",
    )
    .bind(after)
    .bind(options.until.as_deref())
    .bind(options.batch_size)
    .fetch_all(pool)
    .await
}

/// Reads each row's last stated cause, fetching earlier texts only for the
/// rows whose current text doesn't settle it.
async fn read_causes(pool: &PgPool, rows: &[Row]) -> anyhow::Result<Vec<Option<cause::Stated>>> {
    let current: Vec<_> = rows
        .iter()
        .map(|row| cause::stated(&row.summary, &row.description))
        .collect();
    let unsettled: Vec<&str> = rows
        .iter()
        .zip(&current)
        .filter(|(_, stated)| stated.is_none_or(cause::Stated::is_vague))
        .map(|(row, _)| row.incident_id.as_str())
        .collect();
    let mut earlier: HashMap<String, Vec<TextVersion>> = HashMap::new();
    if !unsettled.is_empty() {
        for version in queries::fetch_text_versions(pool, &unsettled).await? {
            earlier
                .entry(version.incident_id.clone())
                .or_default()
                .push(version);
        }
    }
    Ok(rows
        .iter()
        .zip(current)
        .map(|(row, current)| {
            let versions = earlier.get(&row.incident_id).map_or(&[][..], Vec::as_slice);
            cause::last_stated(
                current,
                versions
                    .iter()
                    .filter_map(|v| cause::stated(&v.summary, &v.description)),
            )
        })
        .collect())
}

/// The write one row needs, if any, counted in `report`.
fn plan(row: Row, stated: Option<cause::Stated>, report: &mut Report) -> Option<CauseChange> {
    let old = row.extracted_category;
    let is_blank = old.as_deref().is_none_or(|c| c == FALLBACK);
    let new = stated.map_or(FALLBACK, |s| s.category);
    // Nothing stored is as good as `other`, so it isn't worth a write.
    if old.as_deref().unwrap_or(FALLBACK) == new {
        return None;
    }
    if new == FALLBACK {
        report.cleared += 1;
    } else if is_blank {
        report.filled += 1;
    } else {
        report.corrected += 1;
    }
    *report
        .changes
        .entry((
            old.clone().unwrap_or_else(|| UNSET.to_owned()),
            new.to_owned(),
        ))
        .or_default() += 1;
    Some(CauseChange {
        incident_id: row.incident_id,
        old,
        new: Some(new.to_owned()),
        text: (row.summary, row.description),
    })
}

/// Prints one line per change: what `--restore` reads, and what a dry run is
/// checked by. Not through the logger, which drops lines below its level and
/// ignores a closed output.
fn print_changes(
    out: &mut impl Write,
    changes: &[CauseChange],
    dry_run: bool,
) -> anyhow::Result<()> {
    for change in changes {
        let line = serde_json::json!({
            "message": CHANGE,
            "incident_id": change.incident_id,
            "old": change.old.as_deref().unwrap_or(UNSET),
            "new": change.new.as_deref().unwrap_or(UNSET),
            "text_hash": text_hash(&change.text.0, &change.text.1),
            "dry_run": dry_run,
        });
        writeln!(out, "{line}").context("printing a change")?;
    }
    out.flush().context("printing the changes")
}

/// Walks the table and stores every stated cause (or, on a dry run, only
/// reports what it would do).
async fn run(pool: &PgPool, options: &Options, out: &mut impl Write) -> anyhow::Result<Report> {
    anyhow::ensure!(options.batch_size > 0, "the batch size must be positive");
    let mut report = Report {
        cursor: options.after.clone(),
        ..Report::default()
    };
    loop {
        let rows = load_batch(pool, report.cursor.as_deref(), options)
            .await
            .context("reading a batch of incidents")?;
        let Some(last) = rows.last().map(|row| row.incident_id.clone()) else {
            break;
        };
        let full = i64::try_from(rows.len()).unwrap_or(i64::MAX) >= options.batch_size;
        report.examined += rows.len() as u64;
        let causes = read_causes(pool, &rows)
            .await
            .context("reading earlier texts")?;
        let changes: Vec<_> = rows
            .into_iter()
            .zip(causes)
            .filter_map(|(row, stated)| plan(row, stated, &mut report))
            .collect();
        // Before the write, so nothing is written that can't be undone.
        print_changes(out, &changes, options.dry_run)
            .context("stopped before writing this batch")?;
        if !options.dry_run && !changes.is_empty() {
            let updated = queries::write_causes(pool, &changes)
                .await
                .with_context(|| format!("writing the batch ending at {last}"))?;
            report.updated += updated;
            report.skipped += changes.len() as u64 - updated;
        }
        report.cursor = Some(last);
        tracing::info!(
            examined = report.examined,
            updated = report.updated,
            cursor = report.cursor.as_deref(),
            "refilled a batch of causes"
        );
        if !full {
            break;
        }
        if !options.pause.is_zero() {
            tokio::time::sleep(options.pause).await;
        }
    }
    Ok(report)
}

/// A change to put back.
#[derive(Debug, PartialEq, Eq)]
struct Undo {
    incident_id: String,
    /// What the run stored.
    written: String,
    /// What it replaced.
    old: Option<String>,
    /// The hash of the text it read.
    text_hash: String,
}

/// The changes a run's log lists.
fn parse_log(log: impl BufRead) -> anyhow::Result<Vec<Undo>> {
    let mut undos = Vec::new();
    for line in log.lines() {
        let line = line.context("reading the log")?;
        let Ok(entry) = serde_json::from_str::<serde_json::Value>(&line) else {
            continue;
        };
        if entry["message"] != CHANGE || entry["dry_run"] == true {
            continue;
        }
        let field = |name: &str| {
            entry[name]
                .as_str()
                .map(str::to_owned)
                .with_context(|| format!("a change without `{name}`: {line}"))
        };
        undos.push(Undo {
            incident_id: field("incident_id")?,
            written: field("new")?,
            old: Some(field("old")?).filter(|old| old != UNSET),
            text_hash: field("text_hash")?,
        });
    }
    Ok(undos)
}

/// Puts back what a run's log says it replaced, where the incident still has
/// the cause that run stored and the text it read. Returns the rows written.
async fn restore(pool: &PgPool, undos: &[Undo], options: &Options) -> anyhow::Result<u64> {
    let mut restored = 0;
    if options.dry_run {
        return Ok(restored);
    }
    for batch in undos.chunks(usize::try_from(options.batch_size)?) {
        let ids: Vec<&str> = batch.iter().map(|undo| undo.incident_id.as_str()).collect();
        let texts: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT incident_id, summary, description FROM incidents WHERE incident_id = ANY($1)",
        )
        .bind(&ids)
        .fetch_all(pool)
        .await?;
        let mut texts: HashMap<_, _> = texts
            .into_iter()
            .map(|(id, summary, description)| (id, (summary, description)))
            .collect();
        let changes: Vec<_> = batch
            .iter()
            .filter_map(|undo| {
                let text = texts.remove(&undo.incident_id)?;
                (text_hash(&text.0, &text.1) == undo.text_hash).then(|| CauseChange {
                    incident_id: undo.incident_id.clone(),
                    old: Some(undo.written.clone()),
                    new: undo.old.clone(),
                    text,
                })
            })
            .collect();
        restored += queries::write_causes(pool, &changes).await?;
        tokio::time::sleep(options.pause).await;
    }
    Ok(restored)
}

/// The subcommand's entry point (`main.rs` dispatches here on
/// `enricher refill-causes`).
pub(crate) async fn main() -> ExitCode {
    // `info` unless RUST_LOG says otherwise: the lines are the output.
    ds_runtime::logging::init_with_filter(
        "enricher-refill-causes",
        ds_runtime::logging::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| ds_runtime::logging::EnvFilter::new("info")),
    );
    // `skip(1)`: the binary's path; the subcommand stands in as the name.
    let args = Args::parse_from(std::env::args_os().skip(1));
    ds_runtime::logging::exit_code(cli(args).await)
}

async fn cli(args: Args) -> anyhow::Result<()> {
    let url = args
        .database_url
        .as_ref()
        .map(Secret::expose)
        .filter(|url| !url.trim().is_empty())
        .context("set DATABASE_URL (or --database-url)")?;
    // One connection, whatever DB_MAX_CONNECTIONS the pod sets: the role's
    // CONNECTION LIMIT leaves one spare beside the service's own pool.
    let mut settings = ds_runtime::pg::PoolSettings::from_env("enricher-refill-causes", 1)?;
    settings.max_connections = 1;
    let pool = settings.connect(url).await?;
    let user = ds_store::maintenance::refuse_api_role(&pool, TOOL, ROLE).await?;
    ds_store::maintenance::require(&pool, TOOL, ROLE, NEEDS).await?;
    let options = Options {
        dry_run: args.dry_run,
        batch_size: args.batch_size,
        after: args.after,
        until: args.until,
        pause: Duration::from_millis(args.pause_ms),
    };
    if args.restore {
        let undos = parse_log(std::io::stdin().lock())?;
        let restored = restore(&pool, &undos, &options).await?;
        tracing::info!(
            user,
            listed = undos.len(),
            restored,
            dry_run = options.dry_run,
            "cause restore complete"
        );
        return Ok(());
    }
    let report = run(&pool, &options, &mut std::io::stdout()).await?;
    for ((old, new), rows) in &report.changes {
        tracing::info!(old, new, rows, "changes by cause");
    }
    tracing::info!(
        user,
        examined = report.examined,
        filled = report.filled,
        corrected = report.corrected,
        cleared = report.cleared,
        updated = report.updated,
        skipped = report.skipped,
        dry_run = options.dry_run,
        cursor = report.cursor.as_deref(),
        "cause refill complete"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_cli_is_well_formed() {
        use clap::CommandFactory;
        Args::command().debug_assert();
        let args = Args::try_parse_from(["refill-causes", "--dry-run", "--after", "I9"]).unwrap();
        assert!(args.dry_run && !args.restore);
        assert_eq!(args.batch_size, 200);
        assert!(Args::try_parse_from(["refill-causes", "--batch-size", "0"]).is_err());
        assert!(Args::try_parse_from(["refill-causes", "--restore", "--after", "I9"]).is_err());
    }

    fn planned(stored: Option<&str>, description: &str) -> (Option<String>, Report) {
        let mut report = Report::default();
        let change = plan(
            Row {
                incident_id: "I1".to_owned(),
                summary: "Disruption".to_owned(),
                description: description.to_owned(),
                extracted_category: stored.map(str::to_owned),
            },
            cause::stated("Disruption", description),
            &mut report,
        );
        (change.and_then(|c| c.new), report)
    }

    #[test]
    fn plans_only_what_the_text_supports() {
        const POINTS: &str = "A points failure closed the line.";
        for stored in [None, Some("other")] {
            let (new, report) = planned(stored, POINTS);
            assert_eq!((new.as_deref(), report.filled), (Some("points_failure"), 1));
        }
        let (new, report) = planned(Some("train_fault"), POINTS);
        assert_eq!(
            (new.as_deref(), report.corrected),
            (Some("points_failure"), 1)
        );
        let (new, report) = planned(
            Some("power_supply_failure"),
            "A problem with the station lighting closed the station.",
        );
        assert_eq!((new.as_deref(), report.cleared), (Some("other"), 1));
        // Nothing stated: an old guess goes.
        let (new, report) = planned(Some("train_fault"), "This has ended.");
        assert_eq!((new.as_deref(), report.cleared), (Some("other"), 1));
        assert_eq!(planned(None, "This has ended."), (None, Report::default()));
        assert_eq!(
            planned(Some("points_failure"), POINTS),
            (None, Report::default())
        );
    }

    fn change(id: &str, old: Option<&str>, new: &str) -> CauseChange {
        CauseChange {
            incident_id: id.to_owned(),
            old: old.map(str::to_owned),
            new: Some(new.to_owned()),
            text: ("s".to_owned(), "d".to_owned()),
        }
    }

    #[test]
    fn a_log_parses_back_into_its_undo() {
        let mut log = b"{\"message\":\"refilled a batch of causes\"}\nnot json\n".to_vec();
        let changes = [
            change("I1", Some("other"), "flooding"),
            change("I2", None, "fire"),
        ];
        print_changes(&mut log, &changes, false).unwrap();
        print_changes(&mut log, &[change("I3", None, "fire")], true).unwrap();
        let undo = |id: &str, written: &str, old: Option<&str>| Undo {
            incident_id: id.to_owned(),
            written: written.to_owned(),
            old: old.map(str::to_owned),
            text_hash: text_hash("s", "d"),
        };
        assert_eq!(
            parse_log(&log[..]).unwrap(),
            [
                undo("I1", "flooding", Some("other")),
                undo("I2", "fire", None)
            ]
        );
        assert!(parse_log(&br#"{"message":"cause change","incident_id":"I1"}"#[..]).is_err());
    }

    /// An output nobody reads any more, as when `kubectl exec` drops.
    struct Closed;

    impl Write for Closed {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::ErrorKind::BrokenPipe.into())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    // -- DB-gated --

    const PREFIX: &str = "TEST-ENRICHER-CAUSE-REFILL-";

    async fn clear(pool: &PgPool) {
        for table in ["incident_history", "incidents"] {
            sqlx::query(&format!("DELETE FROM {table} WHERE incident_id LIKE $1"))
                .bind(format!("{PREFIX}%"))
                .execute(pool)
                .await
                .expect("clear fixtures");
        }
    }

    /// Seeds an incident with its texts, oldest first; the last is current.
    async fn seed(pool: &PgPool, suffix: &str, stored: Option<&str>, texts: &[&str]) {
        let id = format!("{PREFIX}{suffix}");
        for (minute, text) in (0_i32..).zip(texts) {
            sqlx::query(
                "INSERT INTO incident_history (incident_id, summary, description, operators, \
                     affected_stations, is_planned, priority, recorded_at) \
                 VALUES ($1, 's', $2, '{}', '{}', false, 3, \
                         '2026-10-01T00:00:00Z'::timestamptz + make_interval(mins => $3))",
            )
            .bind(&id)
            .bind(text)
            .bind(minute)
            .execute(pool)
            .await
            .expect("seed history");
        }
        sqlx::query(
            "INSERT INTO incidents (incident_id, summary, description, operators, affected_stations, \
                 priority, is_cleared, extracted_category, extracted_at) \
             VALUES ($1, 's', $2, '{}', '{}', 3, true, $3, '2026-10-01T00:00:00Z')",
        )
        .bind(&id)
        .bind(texts.last())
        .bind(stored)
        .execute(pool)
        .await
        .expect("seed incident");
    }

    async fn seed_all(pool: &PgPool) {
        clear(pool).await;
        seed(
            pool,
            "1",
            Some("other"),
            &["A points failure closed the line."],
        )
        .await;
        seed(
            pool,
            "2",
            Some("other"),
            &[
                "A signal failure closed the line.",
                "A fire at the depot closed the line.",
                "This has ended.",
            ],
        )
        .await;
        seed(pool, "3", Some("trespass"), &["This has ended."]).await;
        seed(pool, "4", None, &["Flooding closed the line."]).await;
        seed(
            pool,
            "5",
            Some("train_fault"),
            &["Flooding closed the line."],
        )
        .await;
    }

    async fn stored(pool: &PgPool) -> Vec<Option<String>> {
        let rows: Vec<(Option<String>, bool)> = sqlx::query_as(
            "SELECT extracted_category, extracted_at = '2026-10-01T00:00:00Z' FROM incidents \
             WHERE incident_id LIKE $1 ORDER BY incident_id",
        )
        .bind(format!("{PREFIX}%"))
        .fetch_all(pool)
        .await
        .expect("read fixtures");
        assert!(rows.iter().all(|(_, same)| *same), "extracted_at untouched");
        rows.into_iter().map(|(category, _)| category).collect()
    }

    fn options(dry_run: bool) -> Options {
        Options {
            dry_run,
            // Smaller than the fixture set, so the walk takes several batches.
            batch_size: 2,
            after: Some(PREFIX.to_owned()),
            until: Some(format!("{PREFIX}9")),
            pause: Duration::ZERO,
        }
    }

    /// A dry run writes nothing and counts what a real run then does; a
    /// second real run changes nothing; the undo puts every value back.
    #[tokio::test]
    #[ignore = "requires a live database; run with `cargo test -p enricher cause_refill -- --ignored --test-threads=1`"]
    async fn cause_refill_is_dry_runnable_repeatable_and_reversible() {
        let pool = crate::test_db::pool().await;
        ds_store::maintenance::require(&pool, TOOL, ROLE, NEEDS)
            .await
            .expect("the enricher role holds the refill's grants");
        seed_all(&pool).await;
        let before = stored(&pool).await;

        let dry = run(&pool, &options(true), &mut Vec::new()).await.unwrap();
        assert_eq!((dry.examined, dry.updated), (5, 0));
        assert_eq!((dry.filled, dry.corrected, dry.cleared), (3, 1, 1));
        assert_eq!(stored(&pool).await, before, "a dry run writes nothing");

        assert!(
            run(&pool, &options(false), &mut Closed).await.is_err(),
            "a run that can't print its changes stops"
        );
        assert_eq!(stored(&pool).await, before, "and has written nothing");

        let mut log = Vec::new();
        let real = run(&pool, &options(false), &mut log).await.unwrap();
        assert_eq!((real.updated, real.skipped), (5, 0));
        assert_eq!(real.changes, dry.changes);
        let after: Vec<_> = stored(&pool)
            .await
            .into_iter()
            .map(Option::unwrap)
            .collect();
        assert_eq!(
            after,
            ["points_failure", "fire", "other", "flooding", "flooding"]
        );

        let again = run(&pool, &options(false), &mut Vec::new()).await.unwrap();
        assert_eq!(
            (again.examined, again.updated, again.changes.len()),
            (5, 0, 0)
        );

        // Since the run, one incident has a new text with the same cause and
        // another a new cause: both are left alone.
        for (suffix, column, value) in [
            ("4", "description", "Flooding still closes the line."),
            ("5", "extracted_category", "fire"),
        ] {
            sqlx::query(&format!(
                "UPDATE incidents SET {column} = $2 WHERE incident_id = $1"
            ))
            .bind(format!("{PREFIX}{suffix}"))
            .bind(value)
            .execute(&pool)
            .await
            .expect("move a row");
        }
        let undos = parse_log(&log[..]).unwrap();
        assert_eq!(undos.len(), 5);
        assert_eq!(restore(&pool, &undos, &options(true)).await.unwrap(), 0);
        assert_eq!(restore(&pool, &undos, &options(false)).await.unwrap(), 3);
        let restored = stored(&pool).await;
        assert_eq!(restored[..3], before[..3]);
        assert_eq!(restored[3].as_deref(), Some("flooding"));
        assert_eq!(restored[4].as_deref(), Some("fire"));
        clear(&pool).await;
    }

    /// A row whose category or text moved after it was read is left alone.
    #[tokio::test]
    #[ignore = "requires a live database; run with `cargo test -p enricher cause_refill -- --ignored --test-threads=1`"]
    async fn cause_refill_never_overwrites_a_row_that_moved() {
        let pool = crate::test_db::pool().await;
        seed_all(&pool).await;
        let change = |suffix: &str, old: Option<&str>, description: &str| CauseChange {
            incident_id: format!("{PREFIX}{suffix}"),
            old: old.map(str::to_owned),
            new: Some("fire".to_owned()),
            text: ("s".to_owned(), description.to_owned()),
        };
        let written = queries::write_causes(
            &pool,
            &[
                change(
                    "1",
                    Some("train_fault"),
                    "A points failure closed the line.",
                ),
                change("4", None, "An older text."),
                change("5", Some("train_fault"), "Flooding closed the line."),
            ],
        )
        .await
        .unwrap();
        assert_eq!(written, 1);
        let after = stored(&pool).await;
        assert_eq!(after[0].as_deref(), Some("other"));
        assert_eq!(after[3], None);
        assert_eq!(after[4].as_deref(), Some("fire"));
        clear(&pool).await;
    }
}
