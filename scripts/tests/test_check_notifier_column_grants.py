"""Tests for scripts/check-notifier-column-grants.py and its db-tests.py step.

uv run python -m unittest discover -s scripts/tests
"""

import contextlib
import importlib.util
import io
import re
import sys
import unittest
from collections.abc import Sequence
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest import mock

SCRIPTS = Path(__file__).resolve().parent.parent


def load(filename: str, name: str) -> ModuleType:
    """Import a hyphenated script as a module."""
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / filename)
    if spec is None or spec.loader is None:
        raise ImportError(filename)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


check = load("check-notifier-column-grants.py", "check_notifier_column_grants")
grants = load("check-notifier-grants.py", "check_notifier_grants_for_columns")
db_tests = load("db-tests.py", "db_tests_for_columns")

ROLE = re.compile(check.ROLE_PATTERN)
NOTIFIER = "ds_rs_notifier_ae08a7e7"


def joined(*lines: str) -> str:
    """Return `lines` as text."""
    return "\n".join(lines)


def entry(user: str, app: str, level: str, message: str) -> str:
    """Return one server log line in LOG_LINE_PREFIX's layout."""
    return f"2026-12-17 20:21:41.710 UTC [2857358] {user}@db {app} {level}:  {message}"


LOG = joined(
    entry(NOTIFIER, "[unknown]", "LOG", "execute sqlx_s_1: SELECT ts.id"),
    "\tFROM train_subscriptions ts",
    "\tWHERE ts.trains_id = $1",
    entry(NOTIFIER, "[unknown]", "DETAIL", "Parameters: $1 = '7'"),
    entry("ds_rs_api_ae08a7e7", "[unknown]", "LOG", "execute s: SELECT 1"),
    entry(NOTIFIER, "psql", "LOG", "statement: BEGIN"),
    entry(
        NOTIFIER,
        "[unknown]",
        "LOG",
        "execute <unnamed>: INSERT INTO users (id) VALUES ('TEST-A')",
    ),
    entry(
        NOTIFIER,
        "[unknown]",
        "LOG",
        "execute s: SELECT ts.id FROM train_subscriptions ts WHERE ts.trains_id = $1",
    ),
    entry(NOTIFIER, "[unknown]", "ERROR", "boom"),
    "",
)
# A production statement, a test fixture and a production `format!` template.
SOURCE = (
    "lib.rs",
    joined(
        'fn live() { sqlx::query("SELECT ts.id \\',
        '    FROM train_subscriptions ts WHERE ts.trains_id = $1"); }',
        'fn built() { format!("WITH {ctes} SELECT 1 FROM trains"); }',
        "#[cfg(test)]",
        "#[expect(",
        '    reason = "tests"',
        ")]",
        "mod tests {",
        "    fn seed() {",
        "        format!(\"INSERT INTO users (id) VALUES ('{user}')\");",
        "    }",
        '    fn seed2() { sqlx::query("DELETE FROM users WHERE id = $1"); }',
        "}",
        "",
    ),
)


def corpus() -> Any:  # noqa: ANN401  # the script's Corpus, loaded by path
    """Return the Corpus of SOURCE."""
    return check.build_corpus([SOURCE], grants.strip_test_code, frozenset())


class ParseLogTest(unittest.TestCase):
    """The server log yields the notifier role's statements."""

    def test_reads_the_notifier_role_only_with_continuation_lines(self) -> None:
        """Other roles, DETAIL and ERROR lines are not statements."""
        found = check.parse_log(LOG, ROLE)
        self.assertEqual(
            found,
            [
                "SELECT ts.id\nFROM train_subscriptions ts\nWHERE ts.trains_id = $1",
                "BEGIN",
                "INSERT INTO users (id) VALUES ('TEST-A')",
                "SELECT ts.id FROM train_subscriptions ts WHERE ts.trains_id = $1",
            ],
        )

    def test_distinct_ignores_whitespace_differences(self) -> None:
        """The same statement laid out differently counts once."""
        found = check.distinct(check.parse_log(LOG, ROLE))
        self.assertEqual(len(found), 3)

    def test_only_queries_are_explainable(self) -> None:
        """BEGIN, SET and DEALLOCATE are skipped; DML and WITH are not."""
        for sql in (
            "SELECT 1",
            "with x as (select 1) select 1",
            "INSERT INTO t",
            "UPDATE t",
        ):
            with self.subTest(sql=sql):
                self.assertTrue(check.explainable(sql))
        for sql in ("BEGIN", "SET x = 1", "DEALLOCATE a", ""):
            with self.subTest(sql=sql):
                self.assertFalse(check.explainable(sql))


class ClassifyTest(unittest.TestCase):
    """Test fixtures are told from the notifier's own SQL by their text."""

    def test_fixtures_and_code(self) -> None:
        """Code and unknown statements are replayed; test-only ones are not."""
        built = corpus()
        statements = [
            "SELECT ts.id FROM train_subscriptions ts WHERE ts.trains_id = $1",
            "WITH a AS (SELECT 1) SELECT 1 FROM trains",
            "INSERT INTO users (id) VALUES ('TEST-A')",
            "DELETE FROM users WHERE id = $1",
            "SELECT 1 FROM somewhere_unknown",
        ]
        self.assertEqual(
            [check.is_fixture(sql, built) for sql in statements],
            [False, False, True, True, False],
        )

    def test_a_statement_in_both_is_code(self) -> None:
        """The same text in non-test code and a test is still replayed."""
        both = (
            "x.rs",
            joined(
                'fn a() { q("DELETE FROM users WHERE id = $1"); }',
                "#[cfg(test)]",
                "mod t {",
                '    fn b() { q("DELETE FROM users WHERE id = $1"); }',
                "}",
                "",
            ),
        )
        built = check.build_corpus([both], grants.strip_test_code, frozenset())
        self.assertFalse(check.is_fixture("DELETE FROM users WHERE id = $1", built))

    def test_a_prefix_of_a_test_literal_is_not_a_fixture(self) -> None:
        """Only a whole literal makes a fixture, not a part of the source."""
        built = corpus()
        # The first half of the DELETE fixture, as a truncated log line.
        self.assertFalse(check.is_fixture("DELETE FROM users WHERE", built))
        self.assertTrue(check.is_fixture("DELETE FROM users WHERE id = $1", built))

    def test_whole_file_test_modules_are_fixtures(self) -> None:
        """A file named in TEST_FILES contributes to test text only."""
        only = ("t.rs", 'fn b() { q("DELETE FROM users WHERE id = $1"); }\n')
        built = check.build_corpus([only], grants.strip_test_code, frozenset({"t.rs"}))
        self.assertTrue(check.is_fixture("DELETE FROM users WHERE id = $1", built))

    def test_notifier_statements_counts(self) -> None:
        """The log's statements are split into replay, fixture and other."""
        wanted, fixtures, other = check.notifier_statements(LOG, ROLE, corpus())
        self.assertEqual(len(wanted), 1)
        self.assertEqual((fixtures, other), (1, 1))


class ReplayTest(unittest.TestCase):
    """EXPLAIN's verdict becomes ok, denied or unchecked."""

    def run_with(
        self, results: list[tuple[bool, str, str]], sql: str
    ) -> tuple[Any, list[Any]]:
        """Return (outcome, the types each EXPLAIN got) given EXPLAIN's answers."""
        answers = iter(results)
        calls: list[Any] = []

        def fake(
            _url: str, _sql: str, types: Sequence[str] | None
        ) -> tuple[bool, str, str]:
            calls.append(types)
            return next(answers)

        with mock.patch.object(check, "run_explain", fake):
            outcome = check.check_statement("url", sql)
        return outcome, calls

    def test_ok(self) -> None:
        """A plan that starts is ok."""
        outcome, calls = self.run_with([(True, "", "")], "SELECT 1")
        self.assertEqual(outcome.status, "ok")
        self.assertEqual(calls, [None])

    def test_a_missing_column_privilege_is_denied(self) -> None:
        """SQLSTATE 42501 is a refusal."""
        outcome, _ = self.run_with(
            [(False, "42501", "permission denied for table train_subscriptions")],
            "SELECT service_date FROM train_subscriptions",
        )
        self.assertEqual(outcome.status, "denied")
        self.assertIn("train_subscriptions", outcome.detail)

    def test_untyped_parameters_are_retried_with_types(self) -> None:
        """An inference error is retried with typed parameters, then judged."""
        outcome, calls = self.run_with(
            [
                (False, "42883", "operator"),
                (False, "42883", "operator"),
                (False, "42501", "denied"),
            ],
            "SELECT 1 FROM t WHERE a <= $1 - $2",
        )
        self.assertEqual(outcome.status, "denied")
        self.assertEqual(len(calls), 3)
        self.assertEqual(len(calls[1]), 2)

    def test_other_errors_are_unchecked(self) -> None:
        """A syntax error is not a verdict, and is not retried."""
        outcome, calls = self.run_with([(False, "42601", "syntax")], "SELECT FROM $1")
        self.assertEqual(outcome.status, "unchecked")
        self.assertEqual(len(calls), 1)

    def test_a_statement_with_an_inner_semicolon_is_not_sent(self) -> None:
        """One simple query would run more than the EXPLAIN: flag it instead."""
        outcome, calls = self.run_with([], "SELECT 1; DELETE FROM users")
        self.assertEqual(outcome.status, "unchecked")
        self.assertEqual(calls, [])
        self.assertFalse(check.has_inner_semicolon("SELECT ';' FROM t;"))
        self.assertFalse(check.has_inner_semicolon('SELECT "a;b" FROM t'))
        self.assertTrue(check.has_inner_semicolon("SELECT 1;SELECT 2"))

    def test_parameter_count(self) -> None:
        """The highest $n is the count."""
        self.assertEqual(check.parameter_count("a = $1 AND b = $3 AND c = $1"), 3)
        self.assertEqual(check.parameter_count("SELECT 1"), 0)


class ReportTest(unittest.TestCase):
    """What fails the job."""

    def report(self, *outcomes: object) -> int:
        """Return the exit status of the replay report, its output discarded."""
        with contextlib.redirect_stdout(io.StringIO()):
            return int(check.report(list(outcomes)))

    def test_ok_and_inference_only_gaps_pass(self) -> None:
        """A few statements Postgres could not type are warnings."""
        gap = check.Outcome("SELECT $1", "unchecked", "42883: x", "42883")
        self.assertEqual(self.report(check.Outcome("SELECT 1", "ok"), gap), 0)

    def test_too_many_inference_gaps_fail(self) -> None:
        """More than MAX_UNCHECKED fails, so the blind spot cannot grow."""
        gap = check.Outcome("SELECT $1", "unchecked", "42883: x", "42883")
        self.assertEqual(self.report(*[gap] * (check.MAX_UNCHECKED + 1)), 1)

    def test_a_truncated_statement_fails(self) -> None:
        """A syntax error (a cut-off log line) is not an inference gap."""
        cut = check.Outcome("SELECT a, b FR", "unchecked", "42601: syntax", "42601")
        self.assertEqual(self.report(check.Outcome("SELECT 1", "ok"), cut), 1)

    def test_a_missing_connection_fails(self) -> None:
        """No SQLSTATE (psql could not connect) fails."""
        lost = check.Outcome("SELECT 1", "unchecked", "no SQLSTATE: x", "")
        self.assertEqual(self.report(lost), 1)

    def test_a_refusal_fails(self) -> None:
        """42501 fails."""
        self.assertEqual(self.report(check.Outcome("S", "denied", "no")), 1)


class DbTestsStepTest(unittest.TestCase):
    """The narrowed pass runs the replay after the notifier's tests."""

    def test_narrow_pass_ends_with_the_replay(self) -> None:
        """The last step is the command, skipped without the log variable."""
        step = db_tests.PASSES["narrow"][-1]
        self.assertEqual(step.packages, ("notifier",))
        self.assertEqual(step.only_with_env, "NOTIFIER_STATEMENT_LOG")
        self.assertIn("check-notifier-column-grants.py", step.describe())

    def test_the_step_is_skipped_without_the_variable(self) -> None:
        """Without NOTIFIER_STATEMENT_LOG the pass notes the skip and passes."""
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            status = db_tests.run_pass("narrow", None, dry_run=True, base_env={})
        self.assertEqual(status, 0)
        self.assertIn("skipped: NOTIFIER_STATEMENT_LOG is not set", out.getvalue())

    def test_the_step_runs_with_the_variable(self) -> None:
        """With it set, the command is reached (dry run: printed only)."""
        out = io.StringIO()
        env = {"NOTIFIER_STATEMENT_LOG": "statements.log"}
        with contextlib.redirect_stdout(out):
            status = db_tests.run_pass("narrow", None, dry_run=True, base_env=env)
        self.assertEqual(status, 0)
        self.assertNotIn("skipped", out.getvalue())


if __name__ == "__main__":
    unittest.main()
