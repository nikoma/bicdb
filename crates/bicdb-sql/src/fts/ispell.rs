//! The bundled PostgreSQL 18.4 ISpell dictionary and its legacy and
//! default-flag Hunspell affix files.
//! The bundled data is unchanged from PostgreSQL REL_18_4's tsearch/dicts.
//! Its PostgreSQL License ships with the assets.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::LazyLock;

use bicdb_core::parse_budget::{BudgetExceeded, ParseBudget};
use regex::Regex;

use super::{dictionary::stopwords, is_stopword};
use crate::{fts::authored::AuthoredDictionary, Result, SqlError};

const DICT: &str = include_str!("../../assets/postgresql-18-tsearch-data/ispell_sample.dict");
const AFFIXES: &str = include_str!("../../assets/postgresql-18-tsearch-data/ispell_sample.affix");
const HUNSPELL_AFFIXES: &str =
    include_str!("../../assets/postgresql-18-tsearch-data/hunspell_sample.affix");
const LEGACY_NAME: &str = "ispell_sample";
const HUNSPELL_NAME: &str = "hunspell_sample";
const MAX_STEM: usize = 256;
const MAX_LEXEMES: usize = 1023;
const MAX_COMPOUND_WORK: usize = 8192;
static SAMPLE: LazyLock<Option<Ispell>> = LazyLock::new(|| Ispell::parse(DICT, AFFIXES));
static HUNSPELL: LazyLock<Option<Ispell>> =
    LazyLock::new(|| Ispell::parse_hunspell(DICT, HUNSPELL_AFFIXES));

pub(super) fn uses_default_hunspell(object: &AuthoredDictionary) -> bool {
    object.template == super::dictionary::ISPELL_TEMPLATE
        && object.option("afffile") == Some(HUNSPELL_NAME)
}

pub(super) struct CompiledIspell {
    dictionary: &'static Ispell,
    stopwords: &'static str,
}

pub(super) fn compile(object: &AuthoredDictionary) -> Result<CompiledIspell> {
    for (option, _) in &object.options {
        if !matches!(option.as_str(), "dictfile" | "afffile" | "stopwords") {
            return Err(SqlError::invalid_parameter_value(format!(
                "unrecognized Ispell parameter: \"{option}\""
            )));
        }
    }
    let affix = object
        .option("afffile")
        .ok_or_else(|| SqlError::invalid_parameter_value("missing AffFile parameter"))?;
    let dict = object
        .option("dictfile")
        .ok_or_else(|| SqlError::invalid_parameter_value("missing DictFile parameter"))?;
    for (name, extension, kind) in [(dict, "dict", "dictionary"), (affix, "affix", "affix")] {
        if name.is_empty() || !name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_') {
            return Err(SqlError::invalid_parameter_value(format!(
                "invalid text search configuration file name \"{name}\""
            )));
        }
        if name != LEGACY_NAME && !(kind == "affix" && name == HUNSPELL_NAME) {
            return Err(SqlError::data_exception_public(
                "F0000",
                format!(
                    "could not open {kind} file \"{name}.{extension}\": No such file or directory"
                ),
                None,
            ));
        }
    }
    let rules = if affix == HUNSPELL_NAME {
        &HUNSPELL
    } else {
        &SAMPLE
    };
    let dictionary = rules.as_ref().ok_or_else(|| {
        SqlError::data_exception_public(
            "F0000",
            format!("invalid bundled Ispell rules in \"{affix}.affix\""),
            None,
        )
    })?;
    Ok(CompiledIspell {
        dictionary,
        stopwords: stopwords(object)?,
    })
}

pub(super) fn lexize(token: &str, compiled: &CompiledIspell) -> Result<Option<Vec<String>>> {
    let word = token.to_lowercase();
    // Every literal, flag and condition in the bundled rules is ASCII.
    if word.is_empty() || !word.is_ascii() {
        return Ok(None);
    }
    let dictionary = compiled.dictionary;
    let mut forms = dictionary.normal_forms(&word, Position::Standalone);
    if dictionary.compound_flag.is_some() {
        let mut budget = ParseBudget::with_limits(
            "Ispell compound search",
            ParseBudget::DEFAULT_MAX_DEPTH,
            MAX_COMPOUND_WORK,
        );
        dictionary.split(
            &word,
            CompoundBranch {
                start: 0,
                minimum: 0,
                stems: Vec::new(),
            },
            &mut forms,
            &mut budget,
        )?;
    }
    if forms.is_empty() {
        return Ok(None);
    }
    Ok(Some(
        forms
            .into_iter()
            .filter(|form| !is_stopword(compiled.stopwords, form))
            .map(str::to_owned)
            .collect(),
    ))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Position {
    Standalone,
    Middle,
    Last,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Direction {
    Prefix,
    Suffix,
}

struct Affix {
    flag: u8,
    cross: bool,
    compound_only: bool,
    condition: Option<Regex>,
    remove: String,
    add: String,
}

impl Affix {
    fn new(
        flag: u8,
        cross: bool,
        compound_only: bool,
        direction: Direction,
        condition: &str,
        remove: &str,
        add: &str,
    ) -> Option<Self> {
        let condition = condition.to_ascii_lowercase();
        let condition = if condition == "." {
            None
        } else {
            let condition = match direction {
                Direction::Prefix => format!("^(?:{condition})"),
                Direction::Suffix => format!("(?:{condition})$"),
            };
            Some(Regex::new(&condition).ok()?)
        };
        let remove = remove.to_ascii_lowercase();
        let add = add.to_ascii_lowercase();
        if ![&remove, &add]
            .into_iter()
            .all(|part| part.bytes().all(|c| c.is_ascii_lowercase() || c == b'\''))
        {
            return None;
        }
        Some(Self {
            flag,
            cross,
            compound_only,
            condition,
            remove,
            add,
        })
    }

    fn reverse(
        &self,
        word: &str,
        direction: Direction,
        position: Position,
    ) -> Option<(String, usize)> {
        if (position == Position::Standalone && self.compound_only)
            || (position == Position::Middle && !self.compound_only)
            || (position == Position::Last && direction == Direction::Prefix && !self.compound_only)
        {
            return None;
        }
        let (stem, kept) = match direction {
            Direction::Prefix => {
                let kept = word.strip_prefix(&self.add)?;
                (format!("{}{kept}", self.remove), kept.len())
            }
            Direction::Suffix => {
                let kept = word.strip_suffix(&self.add)?;
                (format!("{kept}{}", self.remove), kept.len())
            }
        };
        self.condition
            .as_ref()
            .is_none_or(|condition| condition.is_match(&stem))
            .then_some((stem, kept))
    }
}

struct Ispell {
    words: BTreeMap<String, BTreeSet<u8>>,
    compound_flag: Option<u8>,
    prefixes: Vec<Affix>,
    suffixes: Vec<Affix>,
}

struct CompoundBranch<'a> {
    start: usize,
    minimum: usize,
    stems: Vec<&'a str>,
}

struct CompoundAlternative<'a> {
    start: usize,
    minimum: usize,
    shared_stems: usize,
    linked_stems: Vec<&'a str>,
}

impl Ispell {
    fn dictionary(dict: &str) -> Option<Self> {
        let mut result = Self {
            words: BTreeMap::new(),
            compound_flag: None,
            prefixes: Vec::new(),
            suffixes: Vec::new(),
        };
        for line in input_lines(dict) {
            let (word, flags) = line.split_once('/').unwrap_or((line, ""));
            if !word.bytes().all(|c| c.is_ascii_alphabetic()) || !flags.is_ascii() {
                return None;
            }
            result
                .words
                .entry(word.to_ascii_lowercase())
                .or_default()
                .extend(flags.bytes());
        }
        Some(result)
    }

    fn parse(dict: &str, affixes: &str) -> Option<Self> {
        let mut result = Self::dictionary(dict)?;
        let mut direction = None;
        let mut flag = None;
        for line in input_lines(affixes) {
            if let Some(compound) = line.strip_prefix("compoundwords controlled ") {
                result.compound_flag = Some(single_flag(compound)?);
            } else if line == "prefixes" || line == "suffixes" {
                direction = Some(if line == "prefixes" {
                    Direction::Prefix
                } else {
                    Direction::Suffix
                });
                flag = None;
            } else if let Some(header) = line.strip_prefix("flag ") {
                let header = header.strip_suffix(':')?;
                let compound_only = header.starts_with('~');
                let cross = header.starts_with('*');
                let letter = header.trim_start_matches(['~', '*']);
                let letter = letter.strip_prefix('\\').unwrap_or(letter);
                flag = Some((single_flag(letter)?, cross, compound_only));
            } else {
                let (flag, cross, compound_only) = flag?;
                let direction = direction?;
                let (condition, replacement) = line.split_once('>')?;
                let replacement = replacement.trim();
                let (remove, add) = match replacement.strip_prefix('-') {
                    Some(replacement) => {
                        let (remove, add) = replacement.split_once(',')?;
                        (remove.trim(), add.trim())
                    }
                    None => ("", replacement),
                };
                let add = if add == "-" { "" } else { add };
                result.affixes_mut(direction).push(Affix::new(
                    flag,
                    cross,
                    compound_only,
                    direction,
                    condition.trim(),
                    remove,
                    add,
                )?);
            }
        }
        result.sort_affixes();
        Some(result)
    }

    fn parse_hunspell(dict: &str, affixes: &str) -> Option<Self> {
        let mut result = Self::dictionary(dict)?;
        let mut only_in_compound = None;
        let mut default_flags = false;
        let mut groups_started = false;
        let mut lines = input_lines(affixes);
        while let Some(line) = lines.next() {
            let fields = line.split_ascii_whitespace().collect::<Vec<_>>();
            match fields.as_slice() {
                ["FLAG", "default"] if !groups_started && !default_flags => {
                    default_flags = true;
                }
                ["COMPOUNDFLAG", flag] if !groups_started && result.compound_flag.is_none() => {
                    result.compound_flag = Some(single_flag(flag)?);
                }
                ["ONLYINCOMPOUND", flag] if !groups_started && only_in_compound.is_none() => {
                    only_in_compound = Some(single_flag(flag)?);
                }
                [kind @ ("PFX" | "SFX"), flag, cross @ ("Y" | "N"), count] => {
                    groups_started = true;
                    let direction = if *kind == "PFX" {
                        Direction::Prefix
                    } else {
                        Direction::Suffix
                    };
                    let flag_byte = single_flag(flag)?;
                    let count = count.parse::<usize>().ok().filter(|&count| count > 0)?;
                    for _ in 0..count {
                        let row = lines.next()?.split_ascii_whitespace().collect::<Vec<_>>();
                        let [row_kind, row_flag, remove, add, condition] = row.as_slice() else {
                            return None;
                        };
                        if row_kind != kind || row_flag != flag {
                            return None;
                        }
                        let (add, compound_only) = match add.split_once('/') {
                            Some((text, continuation))
                                if direction == Direction::Suffix
                                    && Some(single_flag(continuation)?) == only_in_compound =>
                            {
                                (text, true)
                            }
                            Some(_) => return None,
                            None => (*add, false),
                        };
                        result.affixes_mut(direction).push(Affix::new(
                            flag_byte,
                            *cross == "Y",
                            compound_only,
                            direction,
                            condition,
                            if *remove == "0" { "" } else { *remove },
                            if add == "0" { "" } else { add },
                        )?);
                    }
                }
                _ => return None,
            }
        }
        // This grammar supports ONLYINCOMPOUND on linking affixes. A
        // dictionary flag on a whole word requires different matching.
        if only_in_compound.is_some_and(|flag| {
            Some(flag) == result.compound_flag
                || result.compound_flag.is_none()
                || result.words.values().any(|flags| flags.contains(&flag))
        }) {
            return None;
        }
        result.sort_affixes();
        Some(result)
    }

    fn affixes_mut(&mut self, direction: Direction) -> &mut Vec<Affix> {
        match direction {
            Direction::Prefix => &mut self.prefixes,
            Direction::Suffix => &mut self.suffixes,
        }
    }

    fn sort_affixes(&mut self) {
        // A matching shorter prefix/suffix is visited before a longer one.
        self.prefixes.sort_by(|a, b| a.add.cmp(&b.add));
        self.suffixes
            .sort_by(|a, b| a.add.bytes().rev().cmp(b.add.bytes().rev()));
    }

    fn find(&self, word: &str, flag: Option<u8>, position: Position) -> Option<&str> {
        let (stem, flags) = self.words.get_key_value(word)?;
        if flag.is_some_and(|flag| !flags.contains(&flag))
            || (position != Position::Standalone && !self.allows_compound(flags))
        {
            return None;
        }
        Some(stem)
    }

    fn allows_compound(&self, flags: &BTreeSet<u8>) -> bool {
        self.compound_flag.is_some_and(|flag| flags.contains(&flag))
    }

    fn normal_forms(&self, word: &str, position: Position) -> Vec<&str> {
        let mut forms = Vec::new();
        if word.len() > MAX_STEM {
            return forms;
        }
        let mut add = |stem: &str, flag| {
            if let Some(form) = self.find(stem, flag, position) {
                if forms.last() != Some(&form) {
                    forms.push(form);
                }
            }
        };
        add(word, None);
        for prefix in &self.prefixes {
            if let Some((stem, _)) = prefix.reverse(word, Direction::Prefix, position) {
                add(&stem, Some(prefix.flag));
            }
        }
        for suffix in &self.suffixes {
            if let Some((stem, kept)) = suffix.reverse(word, Direction::Suffix, position) {
                add(&stem, Some(suffix.flag));
                for prefix in &self.prefixes {
                    if kept + prefix.remove.len() <= prefix.add.len() {
                        continue;
                    }
                    if let Some((stem, _)) = prefix.reverse(&stem, Direction::Prefix, position) {
                        let flag = (!(prefix.cross && suffix.cross)).then_some(prefix.flag);
                        add(&stem, flag);
                    }
                }
            }
        }
        forms
    }

    fn split<'a>(
        &'a self,
        word: &str,
        mut primary: CompoundBranch<'a>,
        forms: &mut Vec<&'a str>,
        budget: &mut ParseBudget,
    ) -> Result<()> {
        bicdb_core::query_budget::check()?;
        if forms.len() == MAX_LEXEMES {
            return Ok(());
        }
        budget.enter().map_err(compound_limit)?;
        // Follow the first plain split in place, enqueueing alternatives in
        // the order seen. Complete that path before visiting the alternatives.
        let mut alternatives = Vec::new();
        let mut linked = BTreeSet::new();
        let mut level = primary.minimum.max(primary.start);
        while level < word.len() && level - primary.start < MAX_STEM {
            budget.charge_node().map_err(compound_limit)?;
            if level % MAX_STEM == 0 {
                bicdb_core::query_budget::check()?;
            }
            let part = &word[primary.start..level];
            let in_dictionary = self
                .words
                .keys()
                .any(|stem| stem.starts_with(part) && stem.len() > part.len());
            if level > primary.start {
                for affix in self
                    .suffixes
                    .iter()
                    .filter(|affix| affix.compound_only && !affix.add.is_empty())
                {
                    let tail = &word[level..word.len().min(primary.start + MAX_STEM)];
                    let position = if in_dictionary {
                        tail.starts_with(&affix.add).then_some(0)
                    } else {
                        tail.find(&affix.add)
                    };
                    let Some(position) = position else { continue };
                    let end = level + position + affix.add.len();
                    if end >= word.len() || end - primary.start >= MAX_STEM || linked.contains(&end)
                    {
                        continue;
                    }
                    let stems = self.normal_forms(&word[primary.start..end], Position::Middle);
                    if !stems.is_empty() {
                        linked.insert(end);
                        alternatives.push(CompoundAlternative {
                            start: end,
                            minimum: end,
                            shared_stems: primary.stems.len(),
                            linked_stems: stems,
                        });
                    }
                }
            }

            let end = level + 1;
            if end < word.len() && end > primary.minimum && !linked.contains(&end) {
                if let Some(stem) = self.find(&word[primary.start..end], None, Position::Middle) {
                    // Explore a longer dictionary match at the same position
                    // after the shorter path, as the PostgreSQL trie does.
                    alternatives.push(CompoundAlternative {
                        start: primary.start,
                        minimum: end,
                        shared_stems: primary.stems.len(),
                        linked_stems: Vec::new(),
                    });
                    primary.stems.push(stem);
                    primary.start = end;
                }
            }
            level += 1;
        }
        if !primary.stems.is_empty() {
            for last in self.normal_forms(&word[primary.start..], Position::Last) {
                let remaining = MAX_LEXEMES - forms.len();
                forms.extend(primary.stems.iter().copied().chain([last]).take(remaining));
            }
        }
        for alternative in alternatives {
            if forms.len() == MAX_LEXEMES {
                break;
            }
            let mut stems = primary.stems[..alternative.shared_stems].to_vec();
            stems.extend(alternative.linked_stems);
            self.split(
                word,
                CompoundBranch {
                    start: alternative.start,
                    minimum: alternative.minimum,
                    stems,
                },
                forms,
                budget,
            )?;
        }
        budget.leave();
        Ok(())
    }
}

fn input_lines(input: &str) -> impl Iterator<Item = &str> {
    input.lines().filter_map(|line| {
        let line = line.split_once('#').map_or(line, |(line, _)| line).trim();
        (!line.is_empty()).then_some(line)
    })
}

fn single_flag(flag: &str) -> Option<u8> {
    match flag.as_bytes() {
        [flag] if flag.is_ascii() => Some(*flag),
        _ => None,
    }
}

fn compound_limit(error: BudgetExceeded) -> SqlError {
    SqlError::data_exception_public("54001", error.message(), None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognized_stop_lexemes_are_removed_after_normalization() {
        for rules in [&SAMPLE, &HUNSPELL] {
            let dictionary = rules.as_ref().unwrap();
            let compiled = CompiledIspell {
                dictionary,
                stopwords: "book\nbooking\nklubber\n",
            };
            assert_eq!(lexize("bookings", &compiled).unwrap(), Some(vec![]));
            assert_eq!(lexize("rebook", &compiled).unwrap(), None);
            assert_eq!(
                lexize("footballklubber", &compiled).unwrap().unwrap(),
                ["footballklubber", "foot", "ball", "football"]
            );
        }
    }

    #[test]
    fn default_hunspell_parser_rejects_unsupported_or_inconsistent_groups() {
        for affixes in [
            "FLAG long",
            "FLAG num",
            "COMPOUNDBEGIN B",
            "AF 1\nAF A",
            "SFX A Y 2\nSFX A 0 S .",
            "SFX A Y 1\nSFX B 0 S .",
            "SFX A Y 1\nSFX A 0 S/Z .",
        ] {
            assert!(Ispell::parse_hunspell(DICT, affixes).is_none(), "{affixes}");
        }
    }
}
