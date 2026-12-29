//! What one leg's failure does to a cycle that goes through everyone's
//! legs: it doesn't stop it. The others may be pushes that can't wait for
//! the next run, and a leg that always fails would block those after it for
//! good. The cycle still reports an error at its end, for its metric.

/// The failures of one run of a cycle.
pub(crate) struct LegFailures {
    /// The cycle, as its logs and its error name it.
    cycle: &'static str,
    failed: usize,
}

impl LegFailures {
    pub(crate) fn new(cycle: &'static str) -> Self {
        Self { cycle, failed: 0 }
    }

    /// Logs a failed leg and lets the run go on to the next one. A leg whose
    /// owner deleted their account, or that was deleted itself, after the
    /// run listed it is no failure of the cycle.
    ///
    /// # Errors
    ///
    /// `err` again when the database is what failed ([`database_failed`]):
    /// the run ends there.
    pub(crate) fn next_leg(
        &mut self,
        err: anyhow::Error,
        step: &'static str,
        journey_leg_id: i64,
    ) -> anyhow::Result<()> {
        if database_failed(&err) {
            return Err(err);
        }
        let gone = matches!(
            database_error(&err),
            Some(sqlx::Error::Database(db)) if db.is_foreign_key_violation()
        );
        if gone {
            tracing::warn!(
                error = format!("{err:#}"),
                cycle = self.cycle,
                step,
                journey_leg_id,
                "a leg or its owner went while the cycle ran; skipping it"
            );
        } else {
            self.count();
            tracing::error!(
                error = format!("{err:#}"),
                cycle = self.cycle,
                step,
                journey_leg_id,
                "one leg failed; will retry next cycle"
            );
        }
        Ok(())
    }

    /// Counts a failure the caller has logged.
    pub(crate) fn count(&mut self) {
        self.failed += 1;
    }

    /// The run's result, once every leg has had its turn.
    ///
    /// # Errors
    ///
    /// When anything failed.
    pub(crate) fn finish(self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.failed == 0,
            "{} failed in the {}; each is logged above",
            self.failed,
            self.cycle
        );
        Ok(())
    }
}

fn database_error(err: &anyhow::Error) -> Option<&sqlx::Error> {
    err.chain().find_map(|cause| cause.downcast_ref())
}

/// Whether `err` is the database being out of reach, going away or too slow
/// for `statement_timeout`, rather than something about one row. The next
/// leg would fail the same way, up to a minute later, while every other
/// cycle waits.
pub(crate) fn database_failed(err: &anyhow::Error) -> bool {
    if ds_runtime::pg::is_query_canceled(err) {
        return true;
    }
    match database_error(err) {
        Some(
            sqlx::Error::PoolTimedOut
            | sqlx::Error::PoolClosed
            | sqlx::Error::WorkerCrashed
            | sqlx::Error::Io(_)
            | sqlx::Error::Tls(_),
        ) => true,
        // Connection exceptions, a shutdown or a restart, and too many
        // connections.
        Some(sqlx::Error::Database(db)) => db.code().is_some_and(|code| {
            code.starts_with("08") || matches!(code.as_ref(), "57P01" | "57P02" | "57P03" | "53300")
        }),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::error::{DatabaseError, ErrorKind};
    use std::borrow::Cow;

    /// A Postgres error of one SQLSTATE.
    #[derive(Debug)]
    struct State(&'static str);

    impl std::fmt::Display for State {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }

    impl std::error::Error for State {}

    impl DatabaseError for State {
        fn message(&self) -> &str {
            self.0
        }

        fn code(&self) -> Option<Cow<'_, str>> {
            Some(self.0.into())
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> ErrorKind {
            match self.0 {
                "23503" => ErrorKind::ForeignKeyViolation,
                _ => ErrorKind::Other,
            }
        }
    }

    fn state(code: &'static str) -> anyhow::Error {
        anyhow::Error::from(sqlx::Error::Database(Box::new(State(code)))).context("save the train")
    }

    /// Whether the run goes on after `err`, and then whether it failed.
    fn after(err: anyhow::Error) -> (bool, bool) {
        let mut failures = LegFailures::new("test cycle");
        let goes_on = failures.next_leg(err, "a step", 1).is_ok();
        (goes_on, failures.finish().is_err())
    }

    #[test]
    fn a_database_that_fails_ends_the_run() {
        for code in ["57014", "57P01", "57P02", "57P03", "08006", "53300"] {
            assert!(!after(state(code)).0, "{code}");
        }
        for err in [sqlx::Error::PoolTimedOut, sqlx::Error::PoolClosed] {
            assert!(!after(err.into()).0);
        }
    }

    #[test]
    fn an_ordinary_error_goes_on_and_fails_the_run_at_its_end() {
        assert_eq!(after(state("22P02")), (true, true));
        assert_eq!(after(sqlx::Error::RowNotFound.into()), (true, true));
        assert_eq!(after(anyhow::anyhow!("owner mismatch")), (true, true));
    }

    #[test]
    fn a_leg_that_is_gone_is_no_failure() {
        assert_eq!(after(state("23503")), (true, false));
    }

    #[test]
    fn the_error_says_how_many_failed() {
        let mut failures = LegFailures::new("template sweep");
        failures.count();
        for _ in 0..2 {
            assert!(failures.next_leg(state("22P02"), "a step", 1).is_ok());
        }
        assert_eq!(
            failures.finish().unwrap_err().to_string(),
            "3 failed in the template sweep; each is logged above"
        );
    }
}
