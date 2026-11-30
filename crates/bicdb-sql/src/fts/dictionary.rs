//! Runtime options for authored dictionaries using the installed templates.
use super::{is_stopword, TextSearchConfig};
use crate::fts::authored::AuthoredDictionary;
use crate::{Result, SqlError};

pub(crate) const SIMPLE_TEMPLATE: u32 = 3727;
pub(crate) const SYNONYM_TEMPLATE: u32 = 3730;
pub(crate) const ISPELL_TEMPLATE: u32 = 3733;
pub(crate) const SNOWBALL_TEMPLATE: u32 = 13234;

pub(crate) fn template_oid(name: &str) -> Option<u32> {
    match name.strip_prefix("pg_catalog.").unwrap_or(name) {
        "simple" => Some(SIMPLE_TEMPLATE),
        "synonym" => Some(SYNONYM_TEMPLATE),
        "ispell" => Some(ISPELL_TEMPLATE),
        "snowball" => Some(SNOWBALL_TEMPLATE),
        _ => None,
    }
}

pub(super) fn stopwords(dictionary: &AuthoredDictionary) -> Result<&'static str> {
    let Some(name) = dictionary.option("stopwords") else {
        return Ok("");
    };
    match TextSearchConfig::parse_builtin(name) {
        Ok(TextSearchConfig::Snowball { stopwords, .. }) if !stopwords.is_empty() => Ok(stopwords),
        _ => Err(SqlError::data_exception_public(
            "58P01",
            format!("could not open stop-word file \"{name}.stop\""),
            None,
        )),
    }
}

fn boolean_option(dictionary: &AuthoredDictionary, name: &str, default: bool) -> Result<bool> {
    let Some(value) = dictionary.option(name) else {
        return Ok(default);
    };
    match value.to_ascii_lowercase().as_str() {
        "true" | "on" | "1" => Ok(true),
        "false" | "off" | "0" => Ok(false),
        _ => Err(SqlError::data_exception_public(
            "42601",
            format!("{name} requires a Boolean value"),
            None,
        )),
    }
}

pub(super) struct Lexeme {
    pub(super) text: String,
    pub(super) prefix: bool,
}

impl Lexeme {
    pub(super) fn plain(text: String) -> Self {
        Self {
            text,
            prefix: false,
        }
    }
}

pub(super) enum Dictionary {
    Simple {
        stopwords: &'static str,
        accept: bool,
    },
    Snowball(TextSearchConfig),
    Synonym {
        entries: &'static str,
        case_sensitive: bool,
    },
}

impl Dictionary {
    pub(super) fn compile(object: &AuthoredDictionary) -> Result<Self> {
        let template = match object.template {
            SIMPLE_TEMPLATE => "simple",
            SNOWBALL_TEMPLATE => "snowball",
            SYNONYM_TEMPLATE => return Self::compile_synonym(object),
            _ => {
                return Err(SqlError::data_exception_public(
                    "0A000",
                    "unsupported text search dictionary template",
                    None,
                ))
            }
        };
        for (option, _) in &object.options {
            if !(option == "stopwords"
                || (template == "simple" && option == "accept")
                || (template == "snowball" && option == "language"))
            {
                return Err(SqlError::invalid_parameter_value(format!(
                    "unrecognized {template} dictionary parameter: \"{option}\""
                )));
            }
        }
        let stopwords = stopwords(object)?;
        if object.template == SIMPLE_TEMPLATE {
            return Ok(Self::Simple {
                stopwords,
                accept: boolean_option(object, "accept", true)?,
            });
        }
        let language = object
            .option("language")
            .ok_or_else(|| SqlError::invalid_parameter_value("missing language parameter"))?;
        let algorithm = match TextSearchConfig::parse_builtin(&language.to_ascii_lowercase()) {
            Ok(TextSearchConfig::Snowball { algorithm, .. }) => algorithm,
            _ => {
                return Err(SqlError::invalid_parameter_value(format!(
                "no Snowball stemmer available for language \"{language}\" and encoding \"UTF8\""
            )))
            }
        };
        Ok(Self::Snowball(TextSearchConfig::Snowball {
            algorithm,
            stopwords,
        }))
    }

    fn compile_synonym(object: &AuthoredDictionary) -> Result<Self> {
        for (option, _) in &object.options {
            if !matches!(option.as_str(), "synonyms" | "casesensitive") {
                return Err(SqlError::invalid_parameter_value(format!(
                    "unrecognized synonym parameter: \"{option}\""
                )));
            }
        }
        let file = object
            .option("synonyms")
            .ok_or_else(|| SqlError::invalid_parameter_value("missing Synonyms parameter"))?;
        if file.is_empty()
            || !file
                .bytes()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == b'_')
        {
            return Err(SqlError::invalid_parameter_value(format!(
                "invalid text search configuration file name \"{file}\""
            )));
        }
        let entries = match file {
            "synonym_sample" => {
                include_str!("../../assets/postgresql-18-tsearch-data/synonym_sample.syn")
            }
            _ => {
                return Err(SqlError::data_exception_public(
                    "F0000",
                    format!(
                        "could not open synonym file \"{file}.syn\": No such file or directory"
                    ),
                    None,
                ))
            }
        };
        Ok(Self::Synonym {
            entries,
            case_sensitive: boolean_option(object, "casesensitive", false)?,
        })
    }

    // None is unrecognized; a recognized stop word has no lexeme.
    pub(super) fn lexize(&self, token: &str) -> Option<Option<Lexeme>> {
        match self {
            Self::Simple { stopwords, accept } => {
                if !bicdb_core::full_text_term_is_indexable(token) {
                    return Some(None);
                }
                let normalized = token.to_lowercase();
                if is_stopword(stopwords, &normalized) {
                    Some(None)
                } else if *accept {
                    Some(
                        TextSearchConfig::Simple
                            .normalize_builtin(token)
                            .map(Lexeme::plain),
                    )
                } else {
                    None
                }
            }
            Self::Snowball(config) => Some(config.normalize_builtin(token).map(Lexeme::plain)),
            Self::Synonym {
                entries,
                case_sensitive,
            } => {
                if !bicdb_core::full_text_term_is_indexable(token) {
                    return Some(None);
                }
                let lexeme = entries.lines().find_map(|line| {
                    let (source, replacement) = line.split_once('\t')?;
                    let matches = if *case_sensitive {
                        source == token
                    } else {
                        source.eq_ignore_ascii_case(token)
                    };
                    if !matches {
                        return None;
                    }
                    let stem = replacement.strip_suffix('*');
                    Some(Lexeme {
                        text: stem.unwrap_or(replacement).to_owned(),
                        prefix: stem.is_some(),
                    })
                });
                lexeme.map(Some)
            }
        }
    }
}

pub(crate) fn validate(object: &AuthoredDictionary) -> Result<()> {
    if object.template == ISPELL_TEMPLATE {
        return super::ispell::compile(object).map(|_| ());
    }
    Dictionary::compile(object).map(|_| ())
}

pub(super) fn lexize_direct(
    object: &AuthoredDictionary,
    token: &str,
) -> Result<Option<Vec<String>>> {
    if object.template == ISPELL_TEMPLATE {
        return super::ispell::lexize(token, &super::ispell::compile(object)?);
    }
    Ok(Dictionary::compile(object)?
        .lexize(token)
        .map(|result| result.into_iter().map(|lexeme| lexeme.text).collect()))
}
