//! Reads the cause a notice states, from the operators' stock phrases.
//!
//! National Rail notices word a cause in one of a few dozen set phrases ("a
//! fault with the signalling system", "a broken down train"), so
//! [`stated`] can read it without a model, the same way every time. It
//! returns `None` when the text states no cause, which is not the same as
//! `Some("other")`: a cause that fits none of [`CATEGORIES`], such as a
//! problem with the station lighting.
//!
//! [`CATEGORIES`]: crate::category::CATEGORIES

use std::borrow::Cow;
use std::sync::LazyLock;

use regex::Regex;

/// How a phrase ranks against another in the same sentence. The most
/// specific wins, then the earliest: "heavy rain flooding the railway" is
/// flooding, "the police dealing with a trespasser" is trespass.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Rank {
    /// Names the cause itself.
    Cause,
    /// Weather or an inspection: often the reason for a named cause.
    Background,
    /// Who is dealing with it, which says least about what it is.
    Response,
}

/// A cause a text states.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Stated {
    /// One of [`CATEGORIES`](crate::category::CATEGORIES); `other` when the
    /// cause fits none of the rest.
    pub category: &'static str,
    rank: Rank,
}

impl Stated {
    /// Whether an earlier version of the notice may say more: "the
    /// emergency services dealing with an incident" follows "a person hit
    /// by a train" as the notice is updated, and doesn't correct it.
    pub(crate) fn is_vague(self) -> bool {
        self.rank == Rank::Response
    }
}

/// The phrases of each category, matched without regard to case.
const PHRASES: &[(&str, Rank, &str)] = &[
    (
        "person_hit_by_train",
        Rank::Cause,
        r"\b(person|someone|people|pedestrian)\b.{0,25}\b(hit|struck) by a train",
    ),
    (
        "bridge_strike",
        Rank::Cause,
        r"\b(vehicle|lorry|car|van)\b.{0,25}\b(striking|colliding|hitting|hit|struck|collided)\b.{0,20}\bbridge|bridge strike|\bbridge\b.{0,40}\b(struck|hit) by an? (\w+ )?(vehicle|lorry|car|van)\b",
    ),
    (
        "level_crossing_failure",
        Rank::Cause,
        r"\b(fault|failure|problem|issue|damage|damaged|failed)\b.{0,30}level crossing|level crossing.{0,30}\b(fault|failure|failing|damaged|failed)\b|collid\w* with .{0,20}level crossing",
    ),
    (
        "staff_shortage",
        Rank::Cause,
        r"shortage of (\S+ ){0,5}(trains? ?crew|drivers|managers|conductors|guards|staff|signall)|signalling staff|signallers? (being )?(unavailable|taken ill)|(train ?crew|staff|driver|crew)\b.{0,20}\b(being )?(unavailable|not (being )?available|availability|taken ill|sickness)",
    ),
    (
        "obstruction_on_line",
        Rank::Cause,
        r"\btrees?\b.{0,15}\b(block|fall|on the|down|obstruct|caught)|\b(fallen|falling) trees?\b|obstruction|\bobjects? .{0,10}\b(on|in|caught)\b|\bblocking the (railway|line|track)|debris on|trolley on|wartime bomb|unexploded",
    ),
    (
        "power_supply_failure",
        Rank::Cause,
        r"overhead (electric|line|wire)|electric(ity|al) supply|power supply|power cut|electric (third )?rail|conductor rail|loss of power",
    ),
    (
        "points_failure",
        Rank::Cause,
        r"\bpoints? (failure|fault)|\bpoints (has |have |had )?developed an? (\w+ )?fault|(fault with|failed|failure of|problem with) (the |a )?(set of )?points\b",
    ),
    (
        "signal_failure",
        Rank::Cause,
        r"signall?ing (system|equipment|fault|failure|problem|issue)|\bsignals? (failure|fault)|(fault|problem|issue) with (the |a )?signal|communications? (equipment|systems?)|radio system|track circuit",
    ),
    (
        "vandalism",
        Rank::Cause,
        r"vandal|\bt ?heft\b.{0,30}(cable|equipment)|cable theft",
    ),
    (
        "fire",
        Rank::Cause,
        r"\b(a|an|earlier|of) (\w+ )?fire\b|\bfire (at|near|next|on|beside|close|in)\b|smoke",
    ),
    ("trespass", Rank::Cause, r"trespass"),
    (
        "animal_on_line",
        Rank::Cause,
        r"\b(animals?|cows?|sheep|swans?|deer|horses?|cattle|livestock)\b.{0,20}\b(on|near|blocking|obstructing)\b|(striking|hitting|hit|struck) (an animal|a cow|a deer|a horse|sheep|animals|livestock)",
    ),
    ("landslip", Rank::Cause, r"\bland ?(slip|slide)"),
    ("flooding", Rank::Cause, r"\bflood|burst water main"),
    (
        "industrial_action",
        Rank::Cause,
        r"industrial action|\bstrike action|\b(rail|train) strikes?\b",
    ),
    (
        "train_fault",
        Rank::Cause,
        r"broken[ -]down\b.{0,10}\btrain|\btrains?\b.{0,80}\b(broken|broke|breaking) down|train repairs|inspection on a train|\b(fault|problem|issue) (on|with) (a |an? earlier |this |the )?(\w+ )?train\b|\bfaulty train|trains?\b.{0,80}\b(need|being in need of|in need of|needing|requiring) (of )?repair|train fault|failed train|train failure|developing a fault|\btrain\b[^|]{0,80}\bdeveloped an? (\w+ )?fault",
    ),
    (
        "track_fault",
        Rank::Cause,
        r"defective track|\b(track|rail) (defect|fault)|broken rail|(fault|problem|defect) with the track|\brepairs? (to|of|on) the (track|railway|line)",
    ),
    (
        "engineering_works",
        Rank::Cause,
        r"engineering works?\b|\brail works\b|maintenance work|improvement works?\b|upgrade works?\b|\btrack work\b|o ?verrunning|track renewal",
    ),
    (
        "operational_incident",
        Rank::Cause,
        r"operational (incident|issue|problem)|not stopping in the correct position|\bcongestion\b|late[- ]running|(train ?crew|driver) (being|been|has been|is|was) delayed",
    ),
    // Stated, but nothing in the set fits: better no cause than a wrong one.
    (
        "other",
        Rank::Cause,
        r"station lighting|line[- ]?side equipment|road accident|number of (\S+ )?incidents|platform equipment|communication alarm|emergency alarm|disturbance|disruptive passenger|slippery rail|safety alarm|swing bridge|\bbridge\b.{0,60}\bdamage|damaged? (to )?(a |the )?bridge|derail|gas leak",
    ),
    (
        "severe_weather",
        Rank::Background,
        r"(severe|poor|bad|adverse|extreme|hot) weather|weather warning|(high|strong) winds?\b|(due to|caused by|because of|following|damage from) storm \w+|\bsnow\b|high temperatures|heavy rain|lightning",
    ),
    (
        "track_fault",
        Rank::Background,
        r"(safety )?inspections? of the (track|line|railway)|speed restrict",
    ),
    (
        "emergency_services_incident",
        Rank::Response,
        r"emergency services?\b|\bthe emergency have|\bpolice\b|(passenger|person|someone|customer)\b.{0,15}\b(taken|being) ill|security alert|medical (emergency|incident)|welfare incident",
    ),
];

struct Phrase {
    category: &'static str,
    rank: Rank,
    pattern: Regex,
}

static COMPILED: LazyLock<Vec<Phrase>> = LazyLock::new(|| {
    PHRASES
        .iter()
        .map(|&(category, rank, pattern)| Phrase {
            category,
            rank,
            pattern: regex(&format!("(?i){pattern}")),
        })
        .collect()
});
/// A tag that ends a line of text.
static BLOCK_TAG: LazyLock<Regex> =
    LazyLock::new(|| regex(r"(?i)</?(p|li|ul|ol|br|div|h[1-6]|tr)\b[^>]*>"));
static TAG: LazyLock<Regex> = LazyLock::new(|| regex(r"</?[a-zA-Z!][^>]*>"));
/// Standing advice under a notice's own text ("Check before you travel"),
/// which can mention strikes, police or engineering work of its own.
static ADVICE: LazyLock<Regex> = LazyLock::new(|| {
    regex(
        r"(?i)check before you travel|compensation|delay repay|plan your journey|ticket acceptance|social media|live updates",
    )
});

/// Standing safety advice ("the conductor rail is always live").
static SAFETY: LazyLock<Regex> = LazyLock::new(|| {
    regex(
        r"(?i)\b(never|do not|don't) (go|step|walk|climb|get|stray|cross|trespass|enter)\b.{0,25}\b(tracks?|railway|lines?|rails?)\b|\bstay off the (tracks?|railway|lines?)|\b(rails?|lines?|wires?|cables?)( (is|are|remains?|stays?|usually|normally|always|still|extremely))+ live\b|\bthird rail\b.{0,40}\blive\b|\bcarr(y|ies|ying)\b.{0,25}\b(lethal|deadly|fatal)\b",
    )
});
/// Damage, a fault or something in the way: a sentence with one isn't only
/// [`SAFETY`] advice.
static DAMAGE: LazyLock<Regex> = LazyLock::new(|| {
    regex(r"(?i)damag|fault|fail|\bfall|\bfell\b|brok|struck|caught|block|obstruct")
});

fn regex(pattern: &str) -> Regex {
    #[expect(
        clippy::expect_used,
        reason = "constant patterns, each compiled by a test"
    )]
    Regex::new(pattern).expect("a valid constant pattern")
}

/// Words that hold a cause's phrase but don't state it, and what is read in
/// their place, in order.
static NOT_A_CAUSE: LazyLock<[(Regex, &str); 6]> = LazyLock::new(|| {
    [
        // Places: Birmingham Snow Hill, London Bridge. Case matters.
        (regex(r"\b(Snow Hill|[A-Z][a-z'-]+ Bridge)\b"), "the area"),
        // A timetable, not a cause: "not due to run until Monday".
        (
            regex(
                r"(?i)\bnot due to (be|run|call|stop|start|restart|resume|begin|open|reopen|operate|arrive|depart|leave|return|finish|end)\b",
            ),
            "not expected",
        ),
        // What the notice rules out, up to the end of its clause.
        (
            regex(
                r"(?i)\b(not (being )?(due to|caused by|because of|(related|linked|connected) (to|with))|unrelated to)\b.*?([,;]|\b(but|because)\b|\band (is|are|was|were)\b|$)",
            ),
            " ",
        ),
        // Marks where a clause gives another's reason, for phrases that must
        // not reach across it (`[^|]`).
        (regex(r"(?i)\b(as|because|after|since)\b"), "|$0"),
        (
            regex(r"(?i)\bfire (brigade|services?|crews?|engines?)\b"),
            "emergency services",
        ),
        (regex(r"(?i)\bfire alarm"), "safety alarm"),
    ]
});

/// The text's sentences, without tags or entities, up to the first standing
/// advice.
fn sentences(html: &str) -> Vec<String> {
    let text = BLOCK_TAG.replace_all(html, "\n");
    let text = TAG.replace_all(&text, "");
    let text = text
        .replace("&nbsp;", " ")
        .replace('\u{a0}', " ")
        .replace("&amp;", "&")
        .replace("&rsquo;", "'")
        .replace('\u{2019}', "'");
    text.split('\n')
        .flat_map(|line| line.split(". "))
        .map(|s| s.split_whitespace().collect::<Vec<_>>().join(" "))
        .filter(|s| !s.is_empty())
        .take_while(|s| !ADVICE.is_match(s))
        .filter(|s| !SAFETY.is_match(s) || DAMAGE.is_match(s))
        .collect()
}

/// The cause one sentence names.
fn in_sentence(sentence: &str) -> Option<Stated> {
    let mut sentence = Cow::Borrowed(sentence);
    for (pattern, instead) in &*NOT_A_CAUSE {
        if pattern.is_match(&sentence) {
            sentence = Cow::Owned(pattern.replace_all(&sentence, *instead).into_owned());
        }
    }
    COMPILED
        .iter()
        .filter_map(|phrase| {
            let found = phrase.pattern.find(&sentence)?;
            Some((phrase.rank, found.start(), phrase.category))
        })
        .min_by_key(|&(rank, start, _)| (rank, start))
        .map(|(rank, _, category)| Stated { category, rank })
}

/// The cause a notice states: the first sentence of the description that
/// names one, else the summary. `None` when neither does.
pub(crate) fn stated(summary: &str, description: &str) -> Option<Stated> {
    sentences(description)
        .iter()
        .find_map(|s| in_sentence(s))
        .or_else(|| in_sentence(summary))
}

/// The last cause a notice stated: `current` if it names one, else the
/// newest of `earlier` (newest first) that does. A vague `current` yields to
/// an earlier version that named the cause.
pub(crate) fn last_stated(
    current: Option<Stated>,
    earlier: impl IntoIterator<Item = Stated>,
) -> Option<Stated> {
    match current {
        Some(stated) if !stated.is_vague() => Some(stated),
        _ => {
            let mut vague = current;
            for stated in earlier {
                if !stated.is_vague() {
                    return Some(stated);
                }
                vague = vague.or(Some(stated));
            }
            vague
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::category::{CATEGORIES, FALLBACK};

    #[track_caller]
    fn assert_states(text: &str, want: &str) {
        let got = stated("Disruption between Ambridge and Borchester", text);
        assert_eq!(got.map(|s| s.category), Some(want), "{text:?}");
    }

    #[track_caller]
    fn assert_states_none(text: &str) {
        let got = stated("Disruption between Ambridge and Borchester", text);
        assert_eq!(got, None, "{text:?}");
    }

    #[test]
    fn every_phrase_compiles_and_names_a_category() {
        for (phrase, (category, _, _)) in COMPILED.iter().zip(PHRASES) {
            assert!(CATEGORIES.contains(category), "{category}");
            assert_eq!(phrase.category, *category);
        }
        for category in CATEGORIES {
            assert!(
                PHRASES.iter().any(|(c, _, _)| *c == category),
                "no phrase for {category}"
            );
        }
        assert!(!ADVICE.is_match("") && !TAG.is_match("") && !BLOCK_TAG.is_match(""));
        assert!(!SAFETY.is_match("") && !DAMAGE.is_match(""));
        assert_eq!(NOT_A_CAUSE.len(), 6);
    }

    #[test]
    #[expect(clippy::too_many_lines, reason = "a table of phrases")]
    fn reads_each_stock_phrase() {
        for (text, want) in [
            (
                "A fault with the signalling system at Ambridge means lines are blocked.",
                "signal_failure",
            ),
            (
                "An issue with the communication systems at Ambridge is causing delays.",
                "signal_failure",
            ),
            (
                "Lines have reopened following a points failure at Ambridge.",
                "points_failure",
            ),
            (
                "Disruption caused by a failed set of points has now ended.",
                "points_failure",
            ),
            (
                "A speed restriction over defective track means trains run slowly.",
                "track_fault",
            ),
            (
                "Following a safety inspection of the track, lines have reopened.",
                "track_fault",
            ),
            (
                "Urgent repairs to the railway mean lines are closed.",
                "track_fault",
            ),
            (
                "There is damage to the overhead electric wires.",
                "power_supply_failure",
            ),
            (
                "A failure of the electricity supply means lines are blocked.",
                "power_supply_failure",
            ),
            (
                "A fault with a level crossing means trains run slowly.",
                "level_crossing_failure",
            ),
            (
                "A road vehicle has collided with a set of level crossing barriers.",
                "level_crossing_failure",
            ),
            (
                "A broken down train at Ambridge is blocking the line.",
                "train_fault",
            ),
            (
                "The train that runs between Ambridge and Felpersham has broken down.",
                "train_fault",
            ),
            ("A train at Ambridge has developed a fault.", "train_fault"),
            (
                "There are more trains than usual needing repairs at the same time.",
                "train_fault",
            ),
            (
                "Overrunning engineering works mean lines are closed.",
                "engineering_works",
            ),
            (
                "Following o verrunning works, lines have reopened.",
                "engineering_works",
            ),
            (
                "Track work is taking place at Ambridge, closing some lines.",
                "engineering_works",
            ),
            (
                "A vehicle striking a bridge at Ambridge means lines are blocked.",
                "bridge_strike",
            ),
            (
                "A landslip at Ambridge means lines are blocked.",
                "landslip",
            ),
            ("Flooding at Ambridge means lines are blocked.", "flooding"),
            ("High winds mean trains run slowly.", "severe_weather"),
            (
                "There is a tree blocking the railway.",
                "obstruction_on_line",
            ),
            (
                "An object caught on the overhead electric wires is causing delays.",
                "obstruction_on_line",
            ),
            (
                "Animals on the railway mean lines are blocked.",
                "animal_on_line",
            ),
            (
                "Trespassers on the railway mean lines are blocked.",
                "trespass",
            ),
            (
                "A person has been hit by a train at Ambridge.",
                "person_hit_by_train",
            ),
            ("A fire next to the track means lines are blocked.", "fire"),
            (
                "The police are dealing with an incident at Ambridge.",
                "emergency_services_incident",
            ),
            (
                "A passenger being taken ill on a train is causing delays.",
                "emergency_services_incident",
            ),
            (
                "The theft of signalling cable means lines are blocked.",
                "vandalism",
            ),
            (
                "Industrial action by train drivers means a reduced service.",
                "industrial_action",
            ),
            (
                "There is a shortage of Borchester Railway train crew available today.",
                "staff_shortage",
            ),
            (
                "Signalling staff not being available means lines are closed.",
                "staff_shortage",
            ),
            (
                "An operational incident at Ambridge is causing delays.",
                "operational_incident",
            ),
        ] {
            assert_states(text, want);
        }
    }

    /// A stated cause outside the set is `other`, never its nearest guess.
    #[test]
    fn a_cause_outside_the_set_is_other() {
        for text in [
            "A problem with the station lighting means trains cannot call here.",
            "A bridge being damaged at Ambridge means lines are blocked.",
            "Following a fire alarm sounding at Ambridge, lines have reopened.",
            "A communication alarm being activated on a train caused delays.",
            "Passengers causing a disturbance on a train caused delays.",
            "Slippery rails mean trains cannot run.",
            "A problem with the line-side equipment caused delays.",
            "A number of incidents between Ambridge and Felpersham caused delays.",
        ] {
            assert_states(text, FALLBACK);
        }
    }

    #[test]
    fn states_no_cause() {
        for text in [
            "",
            "Disruption between Ambridge and Borchester has now ended.",
            "A problem currently under investigation means lines are blocked.",
            "Trains can now run normally.",
            // A pointer to another page isn't a cause.
            "You can follow this on the dedicated Storm Lynda page.",
        ] {
            assert_states_none(text);
        }
    }

    #[test]
    fn the_most_specific_phrase_of_a_sentence_wins() {
        assert_states(
            "Heavy rain flooding the railway has closed the line.",
            "flooding",
        );
        assert_states(
            "The police are dealing with a trespasser on the tracks.",
            "trespass",
        );
        assert_states(
            "The emergency services are attending after a person was hit by a train.",
            "person_hit_by_train",
        );
        assert_states(
            "The fire brigade are dealing with an incident.",
            "emergency_services_incident",
        );
        assert_states(
            "A fallen tree has damaged the overhead electric wires.",
            "obstruction_on_line",
        );
    }

    /// Station names and words that only contain a phrase don't match.
    #[test]
    fn place_names_are_not_causes() {
        assert_states_none("Trains from Liverpool Street to Horsham and Deerness are delayed.");
        assert_states_none("Trains calling at Embankment and Fireclay Road are delayed.");
        assert_states_none("Trains calling at Birmingham Snow Hill are delayed.");
        assert_states_none("Damage at Weybridge is causing delays.");
        assert_states(
            "The police are dealing with an incident at Birmingham Snow Hill.",
            "emergency_services_incident",
        );
        for place in ["London Bridge", "Weybridge"] {
            assert_states(
                &format!("At {place} there is damage to the overhead electric wires."),
                "power_supply_failure",
            );
        }
        assert_states(
            "A vehicle has collided with level crossing barriers near London Bridge.",
            "level_crossing_failure",
        );
    }

    /// "Developed a fault" belongs to whatever developed it, not to a train
    /// named earlier in the sentence.
    #[test]
    fn a_fault_that_developed_is_not_always_a_trains() {
        for (text, want) in [
            (
                "The train that runs between Ambridge and Borchester has developed a fault.",
                "train_fault",
            ),
            (
                "Trains are delayed because the signalling system has developed a fault.",
                "signal_failure",
            ),
            (
                "Trains are delayed after a level crossing developed a fault.",
                "level_crossing_failure",
            ),
            (
                "A train is delayed because the overhead wires developed a fault.",
                "power_supply_failure",
            ),
            (
                "Trains are delayed as a set of points has developed a fault.",
                "points_failure",
            ),
        ] {
            assert_states(text, want);
        }
        assert_states_none(
            "The train at Ambridge is delayed because a lift has developed a fault.",
        );
    }

    #[test]
    fn a_bridge_struck_by_a_vehicle_is_a_bridge_strike() {
        assert_states(
            "A bridge at Weybridge was struck by a lorry.",
            "bridge_strike",
        );
        assert_states(
            "A bridge at Weybridge was struck by a vehicle.",
            "bridge_strike",
        );
    }

    /// "Not due to" can be about a timetable, and what is ruled out ends
    /// where the real cause starts.
    #[test]
    fn ruling_out_a_cause_keeps_the_real_one() {
        for (text, want) in [
            (
                "Trains are not due to run again until Monday because of a landslip.",
                "landslip",
            ),
            (
                "Not due to reopen until 18:00 following a signalling fault.",
                "signal_failure",
            ),
            (
                "Unrelated to this morning's fire and is due to a points failure.",
                "points_failure",
            ),
            (
                "This is not caused by the strike action because a tree is blocking the line.",
                "obstruction_on_line",
            ),
        ] {
            assert_states(text, want);
        }
    }

    #[test]
    fn a_cause_the_notice_rules_out_is_skipped() {
        for text in [
            "This is not due to industrial action.",
            "The delays are not caused by a signal failure.",
            "This is unrelated to the earlier fire.",
        ] {
            assert_states_none(text);
        }
        assert_states(
            "This is not due to a signal failure but a broken down train.",
            "train_fault",
        );
        assert_states(
            "Unrelated to the earlier fire, a points failure has closed the line.",
            "points_failure",
        );
        assert_states(
            "This is not due to strike action. A tree is blocking the line.",
            "obstruction_on_line",
        );
    }

    /// A warning to keep off the track says nothing about a power fault.
    #[test]
    fn standing_track_safety_advice_is_skipped() {
        for text in [
            "Never go onto the track: the conductor rail is always live.",
            "Please stay on the train. The electric third rail carries a lethal current.",
            "Do not step onto the railway, as the overhead lines are live.",
            "Even with no trains about, the third rail usually stays live and dangerous.",
            "The track has an electric third rail, and this usually stays live and dangerous.",
        ] {
            assert_states_none(text);
        }
        assert_states(
            "Stay off the tracks. A points failure has closed the line.",
            "points_failure",
        );
        for (text, want) in [
            (
                "The conductor rail is damaged, so lines are blocked.",
                "power_supply_failure",
            ),
            (
                "The overhead wires, which carry electricity to trains, have been damaged.",
                "power_supply_failure",
            ),
            (
                "A tree has fallen on the overhead lines, and the lines are live.",
                "obstruction_on_line",
            ),
        ] {
            assert_states(text, want);
        }
    }

    #[test]
    fn html_is_read_as_text_and_standing_advice_is_skipped() {
        assert_states(
            "<p>There is a <strong>fault with the&nbsp;signalling system</strong> at Ambridge.</p>",
            "signal_failure",
        );
        assert_states_none(
            "<p>Lines are blocked.</p><h3>Check before you travel:</h3><p>Engineering work may affect you.</p>",
        );
    }

    #[test]
    fn the_summary_is_read_when_the_description_names_nothing() {
        let got = stated("Points failure at Ambridge", "<p>Lines are blocked.</p>");
        assert_eq!(got.map(|s| s.category), Some("points_failure"));
    }

    fn read(text: &str) -> Option<Stated> {
        stated("", text)
    }

    #[test]
    fn a_closing_text_without_a_cause_keeps_the_last_one_stated() {
        let earlier = [
            "A points failure closed the line.",
            "A signal failure closed the line.",
        ];
        let got = last_stated(
            read("This has now ended."),
            earlier.into_iter().filter_map(read),
        );
        assert_eq!(got.map(|s| s.category), Some("points_failure"));
    }

    #[test]
    fn a_later_text_corrects_the_cause() {
        let earlier = [read("A signal failure closed the line.").unwrap()];
        let got = last_stated(
            read("Disruption caused by a points failure has ended."),
            earlier,
        );
        assert_eq!(got.map(|s| s.category), Some("points_failure"));
    }

    #[test]
    fn a_vague_text_yields_only_to_a_specific_one() {
        let vague = read("The emergency services have completed their work.");
        assert!(vague.unwrap().is_vague());
        let specific = read("A person has been hit by a train.").unwrap();
        assert_eq!(
            last_stated(vague, [vague.unwrap(), specific]),
            Some(specific)
        );
        assert_eq!(last_stated(vague, [vague.unwrap()]), vague);
        assert_eq!(last_stated(None, [vague.unwrap()]), vague);
        assert_eq!(last_stated(None, []), None);
    }
}
