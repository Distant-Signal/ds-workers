#!/usr/bin/env python3
# ruff: noqa: T201  # a CLI: its report is stdout
# ruff: noqa: S607  # psql and docker are run from PATH, as the CI jobs have them
r"""Replay the notifier's logged SQL as its narrowed role, to catch column grants.

  scripts/check-notifier-column-grants.py log-on             # DATABASE_URL: superuser
  scripts/check-notifier-column-grants.py capture --out FILE # CI: the container's log
  scripts/check-notifier-column-grants.py log-off            # after capture
  scripts/check-notifier-column-grants.py replay [--log FILE] # DATABASE_URL_NOTIFIER

scripts/check-notifier-grants.py reads the SQL and checks each relation is
granted, so it cannot see a COLUMN the role lacks: `train_subscriptions` is
column-granted to the notifier (`service_date` is INSERT-only), and a query
that selected it stopped every train push in production (DS-970) while the
whole DB suite passed, because the suite runs the notifier's role with
`--observe` (table-wide DML). This check closes that gap:

1. `log-on` turns on `log_statement = 'all'` (and the line prefix `parse_log`
   reads) on the test server, before the `--observe` per-service pass runs
   the notifier's whole DB suite as its role.
2. `capture` writes the server's log to a file (CI: the Postgres service
   container's output; locally the log file is already there).
3. `replay` runs in the `--narrow` pass (so DATABASE_URL_NOTIFIER is the
   role holding exactly the pinned ds-core's grants) and runs every distinct
   statement the notifier's code issued as `EXPLAIN (GENERIC_PLAN)`. That
   plans the statement and starts its executor without running it, which is
   where Postgres checks the table AND column privileges (and function
   EXECUTE), with no rows and no side effects. A refusal (SQLSTATE 42501)
   fails the check.

Telling notifier code from test fixtures. The DB tests seed and clean up
through the same pool, role and application_name as the code under test, so
neither the role nor the session separates them: the owner-only fixture
writes (INSERT train_subscriptions with `resolution_status`, DELETEs,
UPDATEs of journeys/users/pinned_lines) would all be refused. The statement
text does: every statement is compared (whitespace, backslashes and double
quotes removed) for equality with a string literal, or a `format!` template
with its holes filled, of crates/notifier/src outside `#[cfg(test)]` items
(the same split as check-notifier-grants.py) and of all of it. A statement
equal only to test-code SQL is a fixture and is skipped; one equal to
non-test code, and one equal to neither (SQL assembled from pieces), is
replayed, so an unrecognised statement is checked, never skipped.

Limits. A statement whose parameter types Postgres cannot infer without a
value (`$1 IS NULL` and the like) fails in parse analysis, before the
privilege check: it is retried with typed parameters. One that still ends in
such an inference error (INFERENCE_STATES) is a warning, up to MAX_UNCHECKED
of them; any other failure to plan a statement (a syntax error from a
truncated log line, a missing relation, a statement with an inner `;`, which
is not sent) fails the job. Only SQL the
DB suite ran is seen, so code the tests do not reach is not checked (the
relation check still covers its tables); SQL inside ds-core's crates (it
runs in the notifier's session, but ds-core tests it) is classified as
non-test code only if this crate's source contains it, so it is replayed
too, which is wanted: it runs as the notifier's role.

Stdlib only; needs psql.
"""

from __future__ import annotations

import argparse
import importlib.util
import itertools
import os
import re
import subprocess
import sys
import urllib.parse
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Sequence
    from types import ModuleType

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "crates" / "notifier" / "src"
# What parse_log reads: time, pid, role@database, application_name.
LOG_LINE_PREFIX = "%m [%p] %u@%d %a "
# The notifier's login role: ds-core's test-postgres-roles.py names it
# ds_rs_notifier_<suffix>; production's is distant_signal_notifier.
ROLE_PATTERN = r"ds_rs_notifier_[0-9a-f]+|distant_signal_notifier"
# Fewer distinct statements than this means the log is not the suite's: 91 are
# replayed today, so this is about 80% of that, leaving room for a few tests
# to go away, and a truncated or partial log is caught.
MIN_STATEMENTS = 75
# Statements that may stay unchecked because of an inference state (below):
# more than this fails, so a new blind spot cannot grow unnoticed.
MAX_UNCHECKED = 5
# Types tried for a parameter Postgres cannot infer.
PARAM_TYPES = (
    "timestamptz",
    "double precision",
    "boolean",
    "date",
    "text",
    "bigint",
    "integer",
)
# At most this many typed retries per statement.
MAX_TYPE_GUESSES = 500
EXPLAINABLE = ("select", "with", "insert", "update", "delete", "merge")
LOG_LINE = re.compile(
    r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d\.\d+ \S+ \[\d+\] (?P<user>[^@ ]*)@(?P<db>\S*) "
    r"(?P<app>.*?) (?P<level>[A-Z]+\d?):  (?P<message>.*)$"
)
STATEMENT_MESSAGE = re.compile(r"^(?:statement|execute [^:]*): (?P<sql>.*)$", re.DOTALL)
ERROR_LINE = re.compile(
    r"^ERROR:  (?P<state>[0-9A-Z]{5}): (?P<message>.*)$", re.MULTILINE
)
PARAMETER_ERROR = re.compile(r"parameter \$(?P<number>\d+)")
PARAMETER = re.compile(r"\$(\d+)")
STRING_LITERAL = re.compile(r'"((?:[^"\\]|\\.)*)"', re.DOTALL)
PLACEHOLDER = re.compile(r"\{[^{}]*\}")
INSUFFICIENT_PRIVILEGE = "42501"
# The only SQLSTATEs an unchecked statement may end with without failing the
# check: 42P18 (cannot infer a parameter's type) and the operator, cast and
# type errors a wrong type guess gives. They mean parse analysis never got to
# the privilege check for want of parameter types, which the typed retries
# (PARAM_TYPES, at most MAX_TYPE_GUESSES) could not supply. Any other state
# (a syntax error from a truncated log line, a missing relation, a lost
# connection) fails the job.
INFERENCE_STATES = frozenset({"42P18", "42883", "42804", "22P02", "42725", "42P08"})


def load_sibling(filename: str, name: str) -> ModuleType:
    """Import a hyphenated script of this directory as a module."""
    path = ROOT / "scripts" / filename
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def squash(sql: str) -> str:
    r"""Return `sql` with whitespace, backslashes and double quotes removed.

    A Rust string literal's `\`-newline continuations and quotes are gone
    from the logged text, so this makes source and log compare equal.
    """
    return re.sub(r'[\s\\"]+', "", sql)


def parse_log(text: str, role: re.Pattern[str]) -> list[str]:
    """Return the statements `role`'s sessions logged, in order, with repeats.

    Reads `log_statement = 'all'` lines (`statement: ...`, `execute NAME:
    ...`) under LOG_LINE_PREFIX; a statement's later lines start with a tab.
    """
    found: list[list[str]] = []
    current: list[str] | None = None
    for line in text.splitlines():
        if line.startswith("\t"):
            if current is not None:
                current.append(line[1:])
            continue
        current = None
        match = LOG_LINE.match(line)
        if (
            match is None
            or match["level"] != "LOG"
            or not role.fullmatch(match["user"])
        ):
            continue
        message = STATEMENT_MESSAGE.match(match["message"])
        if message is not None:
            current = [message["sql"]]
            found.append(current)
    return ["\n".join(lines) for lines in found]


def distinct(statements: Iterable[str]) -> list[str]:
    """Return each statement once (whitespace-insensitively), in first-seen order."""
    seen: dict[str, str] = {}
    for statement in statements:
        seen.setdefault(" ".join(statement.split()), statement.strip())
    return list(seen.values())


def explainable(statement: str) -> bool:
    """Whether EXPLAIN can plan `statement` (not BEGIN, SET, DEALLOCATE, ...)."""
    words = statement.split(None, 1)
    return bool(words) and words[0].lower() in EXPLAINABLE


@dataclass(frozen=True)
class Corpus:
    """The notifier's SQL string literals, squashed for comparison with the log.

    `code_literals` are those outside `#[cfg(test)]` items and whole-file test
    modules, `all_literals` all of them. A logged statement is compared by
    equality with a whole literal, never as a part of the source text, so a
    prefix of a fixture is not taken for one. `code_templates` and
    `all_templates` are the `format!`-style literals (`{id}` placeholders) of
    each, as patterns a statement with the placeholders filled in matches.
    """

    code_literals: frozenset[str]
    all_literals: frozenset[str]
    code_templates: tuple[re.Pattern[str], ...]
    all_templates: tuple[re.Pattern[str], ...]


def template_patterns(text: str) -> list[re.Pattern[str]]:
    """Return a pattern for each SQL string literal in `text` with `{...}` holes.

    A literal that starts with an explainable keyword and has at least one
    `{...}` placeholder (a `format!` template) matches a logged statement
    with each placeholder replaced by anything.
    """
    patterns: list[re.Pattern[str]] = []
    for literal in STRING_LITERAL.findall(text):
        squashed = squash(literal)
        if not squashed.lower().startswith(EXPLAINABLE):
            continue
        parts = PLACEHOLDER.split(squashed)
        if len(parts) > 1:
            patterns.append(re.compile(".*".join(re.escape(part) for part in parts)))
    return patterns


def literals(text: str) -> frozenset[str]:
    """Return the squashed string literals of `text`."""
    return frozenset(
        squash(literal).rstrip(";") for literal in STRING_LITERAL.findall(text)
    )


def build_corpus(
    sources: Iterable[tuple[str, str]],
    strip: Callable[..., str],
    test_files: frozenset[str],
) -> Corpus:
    """Return the squashed non-test and complete SQL literals of `sources`.

    `strip` is check-notifier-grants.py's `strip_test_code`, keeping SQL
    comments (see its docstring).
    """
    code: set[str] = set()
    everything: set[str] = set()
    code_templates: list[re.Pattern[str]] = []
    all_templates: list[re.Pattern[str]] = []
    for filename, text in sources:
        everything |= literals(text)
        all_templates += template_patterns(text)
        if filename not in test_files:
            stripped = strip(text, sql_comments=False)
            code |= literals(stripped)
            code_templates += template_patterns(stripped)
    return Corpus(
        frozenset(code),
        frozenset(everything),
        tuple(code_templates),
        tuple(all_templates),
    )


def appears(
    squashed: str, known: frozenset[str], templates: Iterable[re.Pattern[str]]
) -> bool:
    """Whether a squashed statement is a known literal or fills one of `templates`."""
    return squashed in known or any(t.fullmatch(squashed) for t in templates)


def is_fixture(statement: str, corpus: Corpus) -> bool:
    """Whether `statement` is test-fixture SQL: in test code and nowhere else."""
    squashed = squash(statement.rstrip().rstrip(";"))
    return appears(squashed, corpus.all_literals, corpus.all_templates) and not appears(
        squashed, corpus.code_literals, corpus.code_templates
    )


@dataclass(frozen=True)
class Outcome:
    """What EXPLAIN did with one statement."""

    statement: str
    # "ok", "denied" (42501) or "unchecked" (it failed before the privilege check).
    status: str
    detail: str = ""
    # The SQLSTATE of an unchecked statement's last error ("" if none).
    state: str = ""


def run_explain(
    url: str, sql: str, types: Sequence[str] | None
) -> tuple[bool, str, str]:
    """Run EXPLAIN on `sql`; return (ok, SQLSTATE, message) of the first error."""
    body = sql.strip().rstrip(";")
    if types is None:
        command = f"EXPLAIN (GENERIC_PLAN) {body}"
    else:
        nulls = ", ".join("NULL" for _ in types)
        command = (
            f"PREPARE notifier_replay({', '.join(types)}) AS {body}; "
            f"EXPLAIN EXECUTE notifier_replay({nulls})"
        )
    done = subprocess.run(  # noqa: S603  # fixed argv; the statement is a -c argument
        [
            "psql",
            "-X",
            "-q",
            "-A",
            "-t",
            "-v",
            "VERBOSITY=verbose",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            command,
            url,
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    if done.returncode == 0:
        return True, "", ""
    error = ERROR_LINE.search(done.stderr)
    if error is None:
        return False, "", done.stderr.strip()
    return False, error["state"], error["message"]


def parameter_count(sql: str) -> int:
    """Return the highest `$n` in `sql` (0 if none)."""
    return max((int(n) for n in PARAMETER.findall(sql)), default=0)


def has_inner_semicolon(sql: str) -> bool:
    """Whether `sql` has a `;` outside quotes, other than a trailing one."""
    quote = ""
    body = sql.strip().rstrip(";").rstrip()
    for char in body:
        if quote:
            if char == quote:
                quote = ""
        elif char in {"'", '"'}:
            quote = char
        elif char == ";":
            return True
    return False


def check_statement(url: str, sql: str) -> Outcome:
    """Plan `sql` as the role at `url`: ok, denied, or unchecked.

    A parameter Postgres cannot type fails in parse analysis, before the
    privilege check; the statement is then retried with each combination of
    PARAM_TYPES for its parameters (PREPARE with types, EXPLAIN EXECUTE with
    NULLs) until one passes the analysis, so the privilege check ran.
    """
    if has_inner_semicolon(sql):
        # One simple query would run more than the EXPLAIN: not sent.
        return Outcome(sql, "unchecked", "more than one statement", "multi")
    ok, state, message = run_explain(url, sql, None)
    if ok:
        return Outcome(sql, "ok")
    if state == INSUFFICIENT_PRIVILEGE:
        return Outcome(sql, "denied", message)
    count = parameter_count(sql)
    if state in INFERENCE_STATES and count:
        for tried, types in enumerate(itertools.product(PARAM_TYPES, repeat=count)):
            if tried >= MAX_TYPE_GUESSES:
                break
            ok, retry_state, retry_message = run_explain(url, sql, types)
            if ok:
                return Outcome(sql, "ok")
            if retry_state == INSUFFICIENT_PRIVILEGE:
                return Outcome(sql, "denied", retry_message)
    return Outcome(sql, "unchecked", f"{state or 'no SQLSTATE'}: {message}", state)


def replay(url: str, statements: Iterable[str]) -> list[Outcome]:
    """Run check_statement for each of `statements`, one at a time.

    The service roles have a connection limit, so no parallelism.
    """
    return [check_statement(url, sql) for sql in statements]


def short(sql: str, width: int = 240) -> str:
    """Return `sql` on one line, cut to `width` characters."""
    flat = " ".join(sql.split())
    return flat if len(flat) <= width else flat[: width - 3] + "..."


def notifier_statements(
    log: str, role: re.Pattern[str], corpus: Corpus
) -> tuple[list[str], int, int]:
    """Return (statements to replay, fixtures skipped, not explainable)."""
    wanted: list[str] = []
    fixtures = 0
    other = 0
    for statement in distinct(parse_log(log, role)):
        if not explainable(statement):
            other += 1
        elif is_fixture(statement, corpus):
            fixtures += 1
        else:
            wanted.append(statement)
    return wanted, fixtures, other


def psql_scalar(url: str, query: str) -> str:
    """Return the one value `query` yields (psql, unaligned, tuples only)."""
    done = subprocess.run(  # noqa: S603  # fixed argv
        ["psql", "-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-c", query, url],
        check=True,
        capture_output=True,
        text=True,
    )
    return done.stdout.strip()


def cmd_log_on(_: argparse.Namespace) -> int:
    """Turn statement logging on for the server DATABASE_URL names."""
    url = os.environ["DATABASE_URL"]
    for setting in (
        "log_statement = 'all'",
        # Bind values are user data and most of the volume; the text is enough.
        "log_parameter_max_length = 0",
        f"log_line_prefix = '{LOG_LINE_PREFIX}'",
    ):
        psql_scalar(url, f"ALTER SYSTEM SET {setting}")
    psql_scalar(url, "SELECT pg_reload_conf()")
    print("statement logging is on (log_statement = all)")
    return 0


def cmd_log_off(_: argparse.Namespace) -> int:
    """Put the settings log-on changed back (the log is ~3 MB a job otherwise)."""
    url = os.environ["DATABASE_URL"]
    for setting in ("log_statement", "log_parameter_max_length", "log_line_prefix"):
        psql_scalar(url, f"ALTER SYSTEM RESET {setting}")
    psql_scalar(url, "SELECT pg_reload_conf()")
    print("statement logging is off")
    return 0


def container_for(url: str) -> str:
    """Return the id of the Docker container publishing the URL's Postgres port."""
    port = urllib.parse.urlparse(url).port or 5432
    done = subprocess.run(  # noqa: S603  # fixed argv
        ["docker", "ps", "-q", "--filter", f"publish={port}"],
        check=True,
        capture_output=True,
        text=True,
    )
    ids = done.stdout.split()
    if len(ids) != 1:
        print(f"::error::expected one container publishing port {port}, found {ids}")
        raise SystemExit(2)
    return ids[0]


def cmd_capture(args: argparse.Namespace) -> int:
    """Write the Postgres service container's log to --out."""
    container = container_for(os.environ["DATABASE_URL"])
    with args.out.open("w") as out:
        subprocess.run(  # noqa: S603  # fixed argv
            ["docker", "logs", container],
            check=True,
            stdout=out,
            stderr=subprocess.STDOUT,
        )
    print(f"{args.out}: {args.out.stat().st_size} bytes of server log")
    return 0


def cmd_replay(args: argparse.Namespace) -> int:
    """Replay the logged notifier SQL as the narrowed role; fail on a refusal."""
    log_path = args.log or os.environ.get("NOTIFIER_STATEMENT_LOG")
    if not log_path:
        print("::error::no statement log: pass --log or set NOTIFIER_STATEMENT_LOG")
        return 2
    narrowed = os.environ.get("DS_TEST_NARROWED_ROLES", "").split(",")
    url = os.environ.get("DATABASE_URL_NOTIFIER")
    if "notifier" not in narrowed or not url:
        print(
            "::error::run this under test-postgres-roles.py --mode per-service "
            "--narrow notifier (DS_TEST_NARROWED_ROLES, DATABASE_URL_NOTIFIER): "
            "an --observe'd or owner role is allowed everything"
        )
        return 2
    grants = load_sibling("check-notifier-grants.py", "check_notifier_grants")
    sources = [(path.name, path.read_text()) for path in sorted(SRC.glob("*.rs"))]
    corpus = build_corpus(sources, grants.strip_test_code, grants.TEST_FILES)
    statements, fixtures, other = notifier_statements(
        Path(log_path).read_text(errors="replace"), re.compile(args.role), corpus
    )
    print(
        f"{len(statements)} notifier statements to replay "
        f"({fixtures} test-fixture and {other} non-query statements skipped)"
    )
    if len(statements) < args.min_statements:
        print(
            f"::error::only {len(statements)} statements in {log_path} "
            f"(expected at least {args.min_statements}): was log_statement on for the "
            "notifier's --observe pass, and is the log the whole run's?"
        )
        return 2
    return report(replay(url, statements))


def report(outcomes: Sequence[Outcome]) -> int:
    """Print what the replay found; return the exit status (1: fail the job)."""
    denied = [o for o in outcomes if o.status == "denied"]
    unchecked = [o for o in outcomes if o.status == "unchecked"]
    blind = [o for o in unchecked if o.state in INFERENCE_STATES]
    broken = [o for o in unchecked if o.state not in INFERENCE_STATES]
    for outcome in blind:
        print(f"::warning::not checked ({outcome.detail}): {short(outcome.statement)}")
    for outcome in broken:
        print(
            f"::error::could not be planned ({outcome.detail}): "
            f"{short(outcome.statement)}"
        )
    for outcome in denied:
        print(
            "::error::the notifier role is refused: "
            f"{outcome.detail}: {short(outcome.statement)}"
        )
    print(
        f"{len(outcomes) - len(denied) - len(unchecked)} ok, {len(denied)} refused, "
        f"{len(unchecked)} not checked"
    )
    if len(blind) > MAX_UNCHECKED:
        print(
            f"::error::{len(blind)} statements could not be typed, more than "
            f"{MAX_UNCHECKED}: cast their parameters or raise the limit"
        )
    return 1 if denied or broken or len(blind) > MAX_UNCHECKED else 0


def main(argv: Sequence[str] | None = None) -> int:
    """Parse the command line and dispatch."""
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("log-on", help="turn statement logging on").set_defaults(
        run=cmd_log_on
    )
    sub.add_parser("log-off", help="turn it off again").set_defaults(run=cmd_log_off)
    capture = sub.add_parser("capture", help="save the service container's log")
    capture.add_argument("--out", type=Path, required=True)
    capture.set_defaults(run=cmd_capture)
    again = sub.add_parser("replay", help="replay the logged statements")
    again.add_argument("--log", type=Path, help="default: $NOTIFIER_STATEMENT_LOG")
    again.add_argument(
        "--role", default=ROLE_PATTERN, help="regex of the notifier's login role"
    )
    again.add_argument("--min-statements", type=int, default=MIN_STATEMENTS)
    again.set_defaults(run=cmd_replay)
    args = parser.parse_args(argv)
    return int(args.run(args))


if __name__ == "__main__":
    sys.exit(main())
