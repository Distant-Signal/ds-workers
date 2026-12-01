//! Which live board departures count for a line: the `SAMPLE_FILTER_MODE`
//! switch (DS-638), off by default.
//!
//! A line's LDBWS-inferred status, its sample availability and its
//! daily/half-hourly sample stats all read the departures at its
//! `sample_stations` that "belong" to it (`aggregation::relevant_departures`).
//! Today's rule (`legacy`) keeps a departure when its operator is one of the
//! line's and, if the line has a `destination_crs_filter`, its FINAL
//! destination is in that filter. That throws away most of a filtered line's
//! own trains (median recall 0.44): a train that only passes through, or
//! ends past the filter's stations, never counts, and a line whose sample
//! station is its own terminus counts nothing there at all.
//!
//! The `touches` rule keeps every departure the legacy rule keeps, and ALSO
//! keeps a same-operator departure whose known pattern touches one of the
//! line's [distinguishing stations](distinguishing_stations): the board
//! station itself, the destination, or one of the later calling points the
//! board reports (`StationDeparture::calling_points`). The board carries no
//! origin, so origin is not part of the pattern yet. It applies only to a
//! catalogue line that has a filter, is not an operator-wide line and has
//! at least one distinguishing station: every other line keeps the legacy
//! rule exactly. So `touches` only ever ADDS departures to a line.
//!
//! Modes:
//! - **`legacy`** (the default): today's rule, exactly.
//! - **`shadow`**: statuses and stats still use the legacy rule; each cycle
//!   also evaluates the `touches` rule for every line it applies to and
//!   records the difference (metrics below, and a log line when a line's
//!   inferred severity starts or stops disagreeing).
//! - **`touches`**: statuses and stats use the `touches` rule; the
//!   comparison with the legacy rule is still recorded.
//!
//! Schedule membership (ds-core's `line_membership`) never reads these
//! fields, so no mode changes a line's population or scopes: only its
//! LDBWS-inferred status and its sample stats.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Mutex, PoisonError};

use common::{LineDefinition, Severity, StationDeparture, severity_rank};

/// `SAMPLE_FILTER_MODE`: see the module doc.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, clap::ValueEnum)]
pub(crate) enum SampleFilterMode {
    /// Today's rule, exactly.
    #[default]
    Legacy,
    /// The legacy rule decides; the `touches` rule is evaluated and compared.
    Shadow,
    /// The `touches` rule decides.
    Touches,
}

impl SampleFilterMode {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            SampleFilterMode::Legacy => "legacy",
            SampleFilterMode::Shadow => "shadow",
            SampleFilterMode::Touches => "touches",
        }
    }
}

/// The category `common` gives an operator-wide line (`northern`): its
/// stations are every other line's, so it neither has distinguishing
/// stations nor takes them away from anyone.
const OPERATOR_CATEGORY: &str = "operator";

/// The category `From<CustomLine>` gives a user's custom line.
const CUSTOM_CATEGORY: &str = "custom";

/// Every CRS a line answers to: its stations, and both sides of its
/// `crs_aliases` (an alias key is a CIF sub-CRS of one of its stations).
fn footprint(line: &LineDefinition) -> impl Iterator<Item = &str> {
    line.stations
        .iter()
        .map(|s| s.crs.as_str())
        .chain(line.crs_aliases.keys().map(String::as_str))
        .chain(line.crs_aliases.values().map(String::as_str))
}

fn shares_an_operator(a: &LineDefinition, b: &LineDefinition) -> bool {
    a.operators.iter().any(|op| b.operators.contains(op))
}

/// `line`'s exclusive stations: those of its `stations` that no other line
/// sharing one of its operators holds, leaving out operator-wide lines and
/// the lines in `line`'s own `trunk_for` (a trunk does not lose its
/// branches' stations to them). A station also stops being exclusive when
/// another such line holds one of its alias CRS.
fn exclusive_stations<'a>(line: &'a LineDefinition, lines: &[LineDefinition]) -> BTreeSet<&'a str> {
    let others: HashSet<&str> = lines
        .iter()
        .filter(|other| {
            other.id != line.id
                && other.category != OPERATOR_CATEGORY
                && other.category != CUSTOM_CATEGORY
                && !line.trunk_for.contains(&other.id)
                && shares_an_operator(line, other)
        })
        .flat_map(footprint)
        .collect();
    line.stations
        .iter()
        .map(|s| s.crs.as_str())
        .filter(|crs| {
            !others.contains(crs)
                && !line
                    .crs_aliases
                    .iter()
                    .any(|(alias, target)| target == crs && others.contains(alias.as_str()))
        })
        .collect()
}

/// Every catalogue line's distinguishing stations: its own
/// [exclusive stations](exclusive_stations), plus those of every line in
/// its `trunk_for` (so a trunk's trains are recognised by the branches they
/// run on). Empty for a line that has none. Keyed by line id; custom lines
/// are left out.
///
/// A pure function of the catalogue, computed once at startup from the
/// lines the loader returned (so a line the loader leaves out, such as one
/// not open yet, neither gets a set nor takes stations from another). It
/// follows the line-filter research's simulator (`_exclusive` in its
/// `sim.py`), with `crs_aliases` honoured in both directions. It belongs in
/// `ds-lines` beside the catalogue it derives from (a
/// `LineDefinition::distinguishing_crs` filled after loading); it lives here
/// until a ds-core release can carry it, and should move as it is.
pub(crate) fn distinguishing_stations(
    lines: &[LineDefinition],
) -> BTreeMap<String, BTreeSet<String>> {
    let catalogue: Vec<LineDefinition> = lines
        .iter()
        .filter(|l| l.category != CUSTOM_CATEGORY)
        .cloned()
        .collect();
    let exclusive: HashMap<&str, BTreeSet<&str>> = catalogue
        .iter()
        .map(|line| (line.id.as_str(), exclusive_stations(line, &catalogue)))
        .collect();
    catalogue
        .iter()
        .map(|line| {
            let mut set: BTreeSet<String> = BTreeSet::new();
            for id in std::iter::once(&line.id).chain(line.trunk_for.iter()) {
                if let Some(stations) = exclusive.get(id.as_str()) {
                    set.extend(stations.iter().map(ToString::to_string));
                }
            }
            (line.id.clone(), set)
        })
        .collect()
}

/// The CRS codes that make a departure "touch" one line: its distinguishing
/// stations and every alias of them, from the line's own `crs_aliases` and
/// those of the lines in its `trunk_for` (a board may report a CIF sub-CRS,
/// and the catalogue the station's own).
pub(crate) type TouchSet = HashSet<String>;

/// Every line the `touches` rule applies to, with its [`TouchSet`]: a
/// catalogue line with a non-empty `destination_crs_filter`, not
/// operator-wide, with at least one distinguishing station. Lines left out
/// keep the legacy rule in every mode.
pub(crate) fn touch_sets(lines: &[LineDefinition]) -> HashMap<String, TouchSet> {
    let by_id: HashMap<&str, &LineDefinition> = lines.iter().map(|l| (l.id.as_str(), l)).collect();
    distinguishing_stations(lines)
        .into_iter()
        .filter_map(|(id, stations)| {
            let line = by_id.get(id.as_str())?;
            if line.destination_crs_filter.is_empty()
                || line.category == OPERATOR_CATEGORY
                || stations.is_empty()
            {
                return None;
            }
            let mut set: TouchSet = stations.iter().cloned().collect();
            let aliases = std::iter::once(*line)
                .chain(
                    line.trunk_for
                        .iter()
                        .filter_map(|branch| by_id.get(branch.as_str()).copied()),
                )
                .flat_map(|l| l.crs_aliases.iter());
            for (alias, target) in aliases {
                if stations.contains(target) {
                    set.insert(alias.clone());
                }
                if stations.contains(alias) {
                    set.insert(target.clone());
                }
            }
            Some((id, set))
        })
        .collect()
}

/// Whether `dep`, seen on `board_crs`'s board, touches `set`: the board
/// station, the destination or a later calling point is in it.
pub(crate) fn pattern_touches(dep: &StationDeparture, board_crs: &str, set: &TouchSet) -> bool {
    set.contains(board_crs)
        || set.contains(&dep.destination_crs)
        || dep.calling_points.iter().any(|cp| set.contains(&cp.crs))
}

/// The rule one evaluation uses (`aggregation::relevant_departures`).
#[derive(Debug, Clone, Copy)]
pub(crate) enum SampleRule<'a> {
    /// Operator, then final destination in the filter (today's rule).
    Legacy,
    /// The legacy rule, OR the pattern touches the line's [`TouchSet`] for
    /// the lines in this map.
    Touches(&'a HashMap<String, TouchSet>),
}

impl<'a> SampleRule<'a> {
    /// The touch set this rule adds for `line_id`, if any.
    pub(crate) fn touch_set(self, line_id: &str) -> Option<&'a TouchSet> {
        match self {
            SampleRule::Legacy => None,
            SampleRule::Touches(sets) => sets.get(line_id),
        }
    }
}

/// The default for `MIN_AFFECTED_TRAINS`: a board-inferred line status needs
/// at least this many affected trains (cancelled, or delayed or skipping a
/// stop). `1` restores the rate-only rule.
pub(crate) const DEFAULT_MIN_AFFECTED_TRAINS: usize = 2;

/// The mode and the startup-computed touch sets, threaded into every cycle.
#[derive(Debug)]
pub(crate) struct SampleRelevance {
    mode: SampleFilterMode,
    touch: HashMap<String, TouchSet>,
    /// `MIN_AFFECTED_TRAINS`, applied to the board-inferred rate path under
    /// every mode (`aggregation::classify_gated`).
    min_affected_trains: usize,
    /// The lines whose inferred severity disagreed last cycle, and how, so
    /// a disagreement is logged when it starts and when it ends rather than
    /// every cycle.
    disagreeing: Mutex<BTreeMap<String, Direction>>,
}

impl Default for SampleRelevance {
    fn default() -> Self {
        Self {
            mode: SampleFilterMode::default(),
            touch: HashMap::new(),
            min_affected_trains: DEFAULT_MIN_AFFECTED_TRAINS,
            disagreeing: Mutex::default(),
        }
    }
}

impl SampleRelevance {
    pub(crate) fn new(mode: SampleFilterMode, lines: &[LineDefinition]) -> Self {
        Self {
            mode,
            touch: touch_sets(lines),
            ..Self::default()
        }
    }

    /// Sets the minimum number of affected trains (`MIN_AFFECTED_TRAINS`).
    pub(crate) fn with_min_affected_trains(mut self, min_affected_trains: usize) -> Self {
        self.min_affected_trains = min_affected_trains;
        self
    }

    pub(crate) fn min_affected_trains(&self) -> usize {
        self.min_affected_trains
    }

    pub(crate) fn mode(&self) -> SampleFilterMode {
        self.mode
    }

    /// How many lines the `touches` rule applies to.
    pub(crate) fn touch_line_count(&self) -> usize {
        self.touch.len()
    }

    /// The rule statuses and stats use.
    pub(crate) fn status_rule(&self) -> SampleRule<'_> {
        match self.mode {
            SampleFilterMode::Legacy | SampleFilterMode::Shadow => SampleRule::Legacy,
            SampleFilterMode::Touches => SampleRule::Touches(&self.touch),
        }
    }

    /// The `touches` rule, for the comparison: `None` in `legacy`, which
    /// compares nothing.
    pub(crate) fn comparison_rule(&self) -> Option<SampleRule<'_>> {
        (self.mode != SampleFilterMode::Legacy).then_some(SampleRule::Touches(&self.touch))
    }

    /// Whether the comparison covers `line_id` (the `touches` rule applies
    /// to it; on every other line both rules are the same).
    pub(crate) fn compares(&self, line_id: &str) -> bool {
        self.mode != SampleFilterMode::Legacy && self.touch.contains_key(line_id)
    }

    /// Records one cycle's comparison: the counters, the gauges, and a log
    /// line for each line that started or stopped disagreeing.
    pub(crate) fn record(&self, tally: &ShadowTally) {
        tally.record_metrics();
        let mut last = self
            .disagreeing
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for (line_id, d) in &tally.disagreements {
            if last.get(line_id) != Some(&d.direction) {
                tracing::info!(
                    line = %line_id,
                    direction = d.direction.as_str(),
                    legacy_severity = ?d.legacy.severity,
                    touches_severity = ?d.touches.severity,
                    legacy_relevant = d.legacy.relevant,
                    touches_relevant = d.touches.relevant,
                    "sample filter: the touches rule's inferred severity differs from the legacy rule's"
                );
            }
        }
        for line_id in last.keys() {
            if !tally.disagreements.contains_key(line_id) {
                tracing::info!(
                    line = %line_id,
                    "sample filter: the touches rule's inferred severity agrees with the legacy rule's again"
                );
            }
        }
        *last = tally
            .disagreements
            .iter()
            .map(|(id, d)| (id.clone(), d.direction))
            .collect();
    }
}

/// Which way the `touches` rule's inferred severity differs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Direction {
    /// The `touches` rule infers a worse severity than the legacy rule.
    NewWorse,
    /// The `touches` rule infers a better severity than the legacy rule.
    NewBetter,
}

impl Direction {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Direction::NewWorse => "new_worse",
            Direction::NewBetter => "new_better",
        }
    }

    /// How `touches` compares with `legacy`, by `severity_rank` (never
    /// `Severity`'s `Ord`); `None` when they rank the same.
    pub(crate) fn between(legacy: Severity, touches: Severity) -> Option<Self> {
        match severity_rank(touches).cmp(&severity_rank(legacy)) {
            std::cmp::Ordering::Greater => Some(Direction::NewWorse),
            std::cmp::Ordering::Less => Some(Direction::NewBetter),
            std::cmp::Ordering::Equal => None,
        }
    }
}

/// What one rule gives one line in one cycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RuleOutcome {
    /// Relevant departures pooled over the line's sample stations.
    pub relevant: usize,
    /// At least `min_sample_size` of them (`SampleAvailability::Available`).
    pub usable: bool,
    /// The LDBWS-inferred severity (`aggregation::infer_from_samples`).
    pub severity: Severity,
}

/// One line whose two inferred severities differ.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Disagreement {
    pub direction: Direction,
    pub legacy: RuleOutcome,
    pub touches: RuleOutcome,
}

/// One cycle's comparison, summed over the lines it covers.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ShadowTally {
    pub line_cycles: u64,
    pub legacy_relevant: u64,
    pub touches_relevant: u64,
    pub legacy_usable: u64,
    pub touches_usable: u64,
    pub disagreements: BTreeMap<String, Disagreement>,
}

impl ShadowTally {
    pub(crate) fn add(&mut self, line_id: &str, legacy: RuleOutcome, touches: RuleOutcome) {
        self.line_cycles += 1;
        self.legacy_relevant += legacy.relevant as u64;
        self.touches_relevant += touches.relevant as u64;
        self.legacy_usable += u64::from(legacy.usable);
        self.touches_usable += u64::from(touches.usable);
        if let Some(direction) = Direction::between(legacy.severity, touches.severity) {
            self.disagreements.insert(
                line_id.to_string(),
                Disagreement {
                    direction,
                    legacy,
                    touches,
                },
            );
        }
    }

    pub(crate) fn count(&self, direction: Direction) -> u64 {
        self.disagreements
            .values()
            .filter(|d| d.direction == direction)
            .count() as u64
    }

    #[expect(
        clippy::cast_precision_loss,
        reason = "line counts stay far below 2^52"
    )]
    fn record_metrics(&self) {
        use ds_runtime::metrics::metric_name;
        metrics::counter!(metric_name("aggregator_sample_filter_line_cycles_total"))
            .increment(self.line_cycles);
        for (rule, relevant, usable) in [
            ("legacy", self.legacy_relevant, self.legacy_usable),
            ("touches", self.touches_relevant, self.touches_usable),
        ] {
            metrics::counter!(
                metric_name("aggregator_sample_filter_relevant_departures_total"),
                "rule" => rule
            )
            .increment(relevant);
            metrics::counter!(
                metric_name("aggregator_sample_filter_usable_cycles_total"),
                "rule" => rule
            )
            .increment(usable);
        }
        for direction in [Direction::NewWorse, Direction::NewBetter] {
            let n = self.count(direction);
            metrics::counter!(
                metric_name("aggregator_sample_filter_severity_disagreements_total"),
                "direction" => direction.as_str()
            )
            .increment(n);
            metrics::gauge!(
                metric_name("aggregator_sample_filter_lines_disagreeing"),
                "direction" => direction.as_str()
            )
            .set(n as f64);
        }
    }
}

/// Registers every series at 0 and sets the mode and line-count gauges, so
/// a dashboard sees the mode before the first cycle and `increase()` sees
/// each counter's first increment.
#[expect(
    clippy::cast_precision_loss,
    reason = "line counts stay far below 2^52"
)]
pub(crate) fn init_metrics(relevance: &SampleRelevance) {
    use ds_runtime::metrics::metric_name;
    for mode in [
        SampleFilterMode::Legacy,
        SampleFilterMode::Shadow,
        SampleFilterMode::Touches,
    ] {
        metrics::gauge!(metric_name("aggregator_sample_filter_mode"), "mode" => mode.as_str())
            .set(if mode == relevance.mode() { 1.0 } else { 0.0 });
    }
    metrics::gauge!(metric_name("aggregator_sample_filter_touch_lines"))
        .set(relevance.touch_line_count() as f64);
    ShadowTally::default().record_metrics();
    crate::aggregation::NonTrainExcluded::default().record_metrics();
    crate::aggregation::SuppressedReports::default().record_metrics();
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::{BoardCallingPoint, Station};

    fn line(id: &str, operators: &[&str], stations: &[&str], filter: &[&str]) -> LineDefinition {
        LineDefinition {
            opens: None,
            id: id.to_string(),
            name: id.to_string(),
            mode: "national-rail".to_string(),
            category: "commuter".to_string(),
            operators: operators.iter().map(ToString::to_string).collect(),
            stations: stations
                .iter()
                .map(|crs| Station {
                    crs: (*crs).to_string(),
                    tiploc: None,
                    role: "minor".to_string(),
                    segment: None,
                })
                .collect(),
            sample_stations: vec![],
            match_keywords: vec![],
            excluded_keywords: vec![],
            severity_overrides: HashMap::new(),
            destination_crs_filter: filter.iter().map(ToString::to_string).collect(),
            headcode_prefixes: vec![],
            full_coverage_enabled: false,
            pass_through: Vec::new(),
            crs_aliases: BTreeMap::new(),
            trunk_for: Vec::new(),
        }
    }

    fn set(codes: &[&str]) -> BTreeSet<String> {
        codes.iter().map(ToString::to_string).collect()
    }

    fn dep(operator: &str, destination: &str, calls: &[&str]) -> StationDeparture {
        StationDeparture {
            mode: None,
            service_id: "svc".to_string(),
            operator: operator.to_string(),
            destination_crs: destination.to_string(),
            scheduled: "10:00".to_string(),
            estimated: "On time".to_string(),
            is_cancelled: false,
            delay_minutes: 0,
            cancel_reason: None,
            delay_reason: None,
            headcode: None,
            skipped_stations: vec![],
            platform: None,
            planned_platform: None,
            rsid: None,
            calling_points: calls
                .iter()
                .map(|crs| BoardCallingPoint {
                    crs: (*crs).to_string(),
                    location_name: None,
                    st: None,
                    et: None,
                    at: None,
                    is_cancelled: false,
                })
                .collect(),
        }
    }

    #[test]
    fn exclusive_stations_ignore_other_operators_and_operator_wide_lines() {
        let mut wide = line("wide", &["AA"], &["A1", "A2", "A3", "B1"], &[]);
        wide.category = OPERATOR_CATEGORY.to_string();
        let lines = vec![
            line("a", &["AA"], &["HUB", "A1", "A2"], &["A2"]),
            line("b", &["AA"], &["HUB", "B1"], &["B1"]),
            // Another operator holding A1 does not make it shared.
            line("c", &["CC"], &["HUB", "A1"], &[]),
            wide,
        ];
        let sets = distinguishing_stations(&lines);
        assert_eq!(sets["a"], set(&["A1", "A2"]));
        assert_eq!(sets["b"], set(&["B1"]));
        assert_eq!(sets["c"], set(&["A1", "HUB"]));
        // An operator-wide line keeps only what no other line holds.
        assert_eq!(sets["wide"], set(&["A3"]));
    }

    #[test]
    fn a_trunk_gets_its_branches_exclusive_stations_and_keeps_its_own() {
        let mut trunk = line("trunk", &["GR"], &["KGX", "PBO", "NNG", "DON"], &[]);
        trunk.trunk_for = vec!["branch".to_string()];
        let lines = vec![
            trunk,
            line("branch", &["GR"], &["KGX", "PBO", "NNG", "LCN"], &["LCN"]),
        ];
        let sets = distinguishing_stations(&lines);
        // NNG and PBO stay the trunk's: its own branch does not take them.
        assert_eq!(sets["trunk"], set(&["DON", "KGX", "LCN", "NNG", "PBO"]));
        assert_eq!(sets["branch"], set(&["LCN"]));
    }

    #[test]
    fn aliases_count_in_both_directions() {
        let mut a = line("a", &["XR"], &["PAD", "ABW"], &["ABW"]);
        a.crs_aliases.insert("PDX".to_string(), "PAD".to_string());
        a.crs_aliases.insert("ABX".to_string(), "ABW".to_string());
        // Another same-operator line holding the alias ABX takes ABW away.
        let b = line("b", &["XR"], &["ABX", "SRA"], &["SRA"]);
        let lines = vec![a, b];
        let sets = distinguishing_stations(&lines);
        assert_eq!(sets["a"], set(&["PAD"]));
        // ...and a's alias of ABX makes ABX a's footprint too, so it is not
        // b's alone.
        assert_eq!(sets["b"], set(&["SRA"]));
        let touch = touch_sets(&lines);
        // The board may report the CIF sub-CRS of a distinguishing station.
        assert_eq!(
            touch["a"],
            ["PAD", "PDX"]
                .iter()
                .map(ToString::to_string)
                .collect::<TouchSet>()
        );
        assert!(pattern_touches(
            &dep("XR", "ZZZ", &["PDX"]),
            "SRA",
            &touch["a"]
        ));
        assert!(pattern_touches(&dep("XR", "PDX", &[]), "SRA", &touch["a"]));
        assert!(pattern_touches(&dep("XR", "ZZZ", &[]), "PDX", &touch["a"]));
    }

    #[test]
    fn touch_sets_skip_unfiltered_operator_wide_custom_and_empty_lines() {
        let mut wide = line("wide", &["AA"], &["W1"], &["W1"]);
        wide.category = OPERATOR_CATEGORY.to_string();
        let mut custom = line("custom-1", &["AA"], &["C1"], &["C1"]);
        custom.category = CUSTOM_CATEGORY.to_string();
        let lines = vec![
            line("filtered", &["AA"], &["HUB", "F1"], &["F1"]),
            line("unfiltered", &["AA"], &["HUB", "U1"], &[]),
            // Every station shared: no distinguishing station.
            line("empty", &["AA"], &["HUB", "U1"], &["HUB"]),
            wide,
            custom,
        ];
        let touch = touch_sets(&lines);
        assert_eq!(touch.keys().collect::<Vec<_>>(), vec!["filtered"]);
        // A custom line neither gets a set nor takes stations away.
        assert!(!distinguishing_stations(&lines).contains_key("custom-1"));
    }

    #[test]
    fn pattern_touches_reads_the_board_the_destination_and_the_later_calls() {
        let touch: TouchSet = ["HHL", "LLS", "RHY"]
            .iter()
            .map(ToString::to_string)
            .collect();
        assert!(pattern_touches(
            &dep("AW", "BGN", &["CDQ", "CDF"]),
            "RHY",
            &touch
        ));
        assert!(pattern_touches(
            &dep("AW", "BGD", &["HHL", "LLS"]),
            "CDQ",
            &touch
        ));
        assert!(pattern_touches(&dep("AW", "LLS", &[]), "CDQ", &touch));
        assert!(!pattern_touches(
            &dep("AW", "PEN", &["CDF", "GTN", "PEN"]),
            "CDQ",
            &touch
        ));
        // No calling points (a row stored before the poller kept them): the
        // board station and destination still count, nothing else does.
        assert!(!pattern_touches(&dep("AW", "CDF", &[]), "CDQ", &touch));
    }

    #[test]
    fn modes_choose_the_status_rule_and_the_comparison() {
        let lines = vec![line("a", &["AA"], &["A1"], &["A1"])];
        let legacy = SampleRelevance::new(SampleFilterMode::Legacy, &lines);
        assert!(matches!(legacy.status_rule(), SampleRule::Legacy));
        assert!(legacy.comparison_rule().is_none());
        assert!(!legacy.compares("a"));
        let shadow = SampleRelevance::new(SampleFilterMode::Shadow, &lines);
        assert!(matches!(shadow.status_rule(), SampleRule::Legacy));
        assert!(shadow.comparison_rule().is_some());
        assert!(shadow.compares("a"));
        assert!(!shadow.compares("other"));
        let touches = SampleRelevance::new(SampleFilterMode::Touches, &lines);
        assert!(touches.status_rule().touch_set("a").is_some());
        assert!(touches.status_rule().touch_set("other").is_none());
    }

    #[test]
    fn the_tally_sums_outcomes_and_sorts_disagreements_by_direction() {
        let outcome = |relevant, usable, severity| RuleOutcome {
            relevant,
            usable,
            severity,
        };
        let mut tally = ShadowTally::default();
        tally.add(
            "same",
            outcome(2, false, Severity::GoodService),
            outcome(2, false, Severity::GoodService),
        );
        tally.add(
            "worse",
            outcome(1, false, Severity::GoodService),
            outcome(6, true, Severity::SevereDelays),
        );
        tally.add(
            "better",
            outcome(3, true, Severity::MinorDelays),
            outcome(9, true, Severity::GoodService),
        );
        assert_eq!(tally.line_cycles, 3);
        assert_eq!(tally.legacy_relevant, 6);
        assert_eq!(tally.touches_relevant, 17);
        assert_eq!(tally.legacy_usable, 1);
        assert_eq!(tally.touches_usable, 2);
        assert_eq!(tally.count(Direction::NewWorse), 1);
        assert_eq!(tally.count(Direction::NewBetter), 1);
        assert_eq!(tally.disagreements["worse"].direction, Direction::NewWorse);
        // Recording twice (the transition log state) neither panics nor
        // changes the tally.
        let relevance = SampleRelevance::new(SampleFilterMode::Shadow, &[]);
        relevance.record(&tally);
        relevance.record(&ShadowTally::default());
    }
}
