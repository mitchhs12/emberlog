use std::{collections::BTreeMap, str::FromStr};

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::model::StoredRecord;

/// Equality matchers extracted from a Loki-style selector.
pub type LabelSelector = BTreeMap<String, String>;

/// The order in which matching records should be returned.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Direction {
    #[default]
    Forward,
    Backward,
}

impl Direction {
    pub fn is_forward(self) -> bool {
        matches!(self, Self::Forward)
    }
}

impl FromStr for Direction {
    type Err = ParseDirectionError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.eq_ignore_ascii_case("forward") {
            Ok(Self::Forward)
        } else if value.eq_ignore_ascii_case("backward") {
            Ok(Self::Backward)
        } else {
            Err(ParseDirectionError)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error("direction must be `forward` or `backward`")]
pub struct ParseDirectionError;

/// A validated query that can be applied to records from every partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuerySpec {
    pub selector: LabelSelector,
    pub contains: Option<String>,
    pub start_ns: i64,
    pub end_ns: i64,
    pub direction: Direction,
    pub limit: usize,
}

impl QuerySpec {
    pub fn new(
        selector: LabelSelector,
        contains: Option<String>,
        direction: Direction,
        limit: usize,
    ) -> Self {
        Self {
            selector,
            contains,
            start_ns: i64::MIN,
            end_ns: i64::MAX,
            direction,
            limit,
        }
    }

    #[must_use]
    pub fn with_time_range(mut self, start_ns: i64, end_ns: i64) -> Self {
        self.start_ns = start_ns;
        self.end_ns = end_ns;
        self
    }

    /// Returns true when every equality matcher and the optional line filter match.
    pub fn matches(&self, record: &StoredRecord) -> bool {
        record.timestamp_ns >= self.start_ns
            && record.timestamp_ns <= self.end_ns
            && self
                .selector
                .iter()
                .all(|(key, value)| record.labels.get(key) == Some(value))
            && self
                .contains
                .as_deref()
                .is_none_or(|needle| record.line.contains(needle))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("invalid label selector at byte {position}: {message}")]
pub struct SelectorParseError {
    pub position: usize,
    pub message: String,
}

impl SelectorParseError {
    fn new(position: usize, message: impl Into<String>) -> Self {
        Self {
            position,
            message: message.into(),
        }
    }
}

/// Parses an equality-only Loki-style selector such as `{app="api",env="prod"}`.
///
/// Empty selectors are valid. Regex and negative match operators are intentionally
/// rejected so query behavior remains predictable and can use a simple label index
/// in a future storage format.
///
/// # Errors
///
/// Returns [`SelectorParseError`] for malformed selectors, unsupported matcher
/// operators, duplicate labels, or invalid quoted values.
pub fn parse_selector(input: &str) -> Result<LabelSelector, SelectorParseError> {
    SelectorParser::new(input).parse()
}

struct SelectorParser<'a> {
    input: &'a str,
    position: usize,
}

impl<'a> SelectorParser<'a> {
    fn new(input: &'a str) -> Self {
        Self { input, position: 0 }
    }

    fn parse(mut self) -> Result<LabelSelector, SelectorParseError> {
        self.skip_whitespace();
        self.expect(b'{', "expected `{` to start the selector")?;
        self.skip_whitespace();

        let mut labels = BTreeMap::new();
        if self.consume(b'}') {
            self.finish()?;
            return Ok(labels);
        }

        loop {
            let key_position = self.position;
            let key = self.parse_label_name()?.to_owned();
            self.skip_whitespace();
            self.expect(b'=', "only equality matchers (`=`) are supported")?;
            self.skip_whitespace();
            let value = self.parse_quoted_value()?;

            if labels.insert(key.clone(), value).is_some() {
                return Err(SelectorParseError::new(
                    key_position,
                    format!("duplicate label matcher `{key}`"),
                ));
            }

            self.skip_whitespace();
            if self.consume(b'}') {
                self.finish()?;
                return Ok(labels);
            }

            self.expect(b',', "expected `,` or `}` after the label matcher")?;
            self.skip_whitespace();
            if self.peek() == Some(b'}') {
                return Err(SelectorParseError::new(
                    self.position,
                    "trailing commas are not supported",
                ));
            }
        }
    }

    fn parse_label_name(&mut self) -> Result<&'a str, SelectorParseError> {
        let start = self.position;
        let Some(first) = self.peek() else {
            return Err(SelectorParseError::new(
                self.position,
                "expected a label name",
            ));
        };

        if !is_label_name_start(first) {
            return Err(SelectorParseError::new(
                self.position,
                "label names must start with an ASCII letter or underscore",
            ));
        }
        self.position += 1;

        while self.peek().is_some_and(is_label_name_continue) {
            self.position += 1;
        }

        Ok(&self.input[start..self.position])
    }

    fn parse_quoted_value(&mut self) -> Result<String, SelectorParseError> {
        let start = self.position;
        if !self.consume(b'"') {
            return Err(SelectorParseError::new(
                self.position,
                "expected a double-quoted label value",
            ));
        }

        while let Some(byte) = self.peek() {
            match byte {
                b'"' => {
                    self.position += 1;
                    let encoded = &self.input[start..self.position];
                    return serde_json::from_str(encoded).map_err(|error| {
                        SelectorParseError::new(
                            start,
                            format!("invalid quoted label value: {error}"),
                        )
                    });
                }
                b'\\' => {
                    self.position += 1;
                    if self.peek().is_none() {
                        break;
                    }
                    self.position += 1;
                }
                _ => self.position += 1,
            }
        }

        Err(SelectorParseError::new(
            start,
            "unterminated quoted label value",
        ))
    }

    fn finish(&mut self) -> Result<(), SelectorParseError> {
        self.skip_whitespace();
        if self.position == self.input.len() {
            Ok(())
        } else {
            Err(SelectorParseError::new(
                self.position,
                "unexpected content after the selector",
            ))
        }
    }

    fn expect(&mut self, expected: u8, message: &'static str) -> Result<(), SelectorParseError> {
        if self.consume(expected) {
            Ok(())
        } else {
            Err(SelectorParseError::new(self.position, message))
        }
    }

    fn consume(&mut self, expected: u8) -> bool {
        if self.peek() == Some(expected) {
            self.position += 1;
            true
        } else {
            false
        }
    }

    fn peek(&self) -> Option<u8> {
        self.input.as_bytes().get(self.position).copied()
    }

    fn skip_whitespace(&mut self) {
        while self.peek().is_some_and(|byte| byte.is_ascii_whitespace()) {
            self.position += 1;
        }
    }
}

fn is_label_name_start(byte: u8) -> bool {
    byte.is_ascii_alphabetic() || byte == b'_'
}

fn is_label_name_continue(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn record(labels: &[(&str, &str)], line: &str) -> StoredRecord {
        StoredRecord {
            version: 1,
            partition: 0,
            offset: 7,
            timestamp_ns: 1,
            ingested_at_ns: 2,
            labels: labels
                .iter()
                .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                .collect(),
            line: line.to_owned(),
        }
    }

    #[test]
    fn parses_empty_and_multiple_matchers() {
        assert_eq!(parse_selector("{}").unwrap(), BTreeMap::new());
        assert_eq!(parse_selector("  {  }  ").unwrap(), BTreeMap::new());

        let parsed = parse_selector(r#"{app="api", env = "production"}"#).unwrap();
        assert_eq!(parsed.get("app").map(String::as_str), Some("api"));
        assert_eq!(parsed.get("env").map(String::as_str), Some("production"));
    }

    #[test]
    fn parses_escaped_values_without_splitting_on_punctuation() {
        let parsed = parse_selector(r#"{message="a, b = \"quoted\"",path="c:\\tmp"}"#).unwrap();
        assert_eq!(
            parsed.get("message").map(String::as_str),
            Some("a, b = \"quoted\"")
        );
        assert_eq!(parsed.get("path").map(String::as_str), Some(r"c:\tmp"));
    }

    #[test]
    fn rejects_non_equality_and_malformed_selectors() {
        for selector in [
            r#"{app=~"api.*"}"#,
            r#"{app!="api"}"#,
            r#"{app="api",}"#,
            r"{app=api}",
            r#"{9app="api"}"#,
            r#"{app="api",app="worker"}"#,
            r#"{app="unterminated}"#,
            r#"{app="api"} trailing"#,
        ] {
            assert!(
                parse_selector(selector).is_err(),
                "selector should have failed: {selector}"
            );
        }
    }

    #[test]
    fn query_matches_all_labels_and_optional_line_filter() {
        let candidate = record(
            &[("app", "api"), ("env", "production"), ("region", "us-east")],
            "request failed with timeout",
        );
        let spec = QuerySpec::new(
            parse_selector(r#"{app="api",env="production"}"#).unwrap(),
            Some("timeout".to_owned()),
            Direction::Backward,
            100,
        );

        assert!(spec.matches(&candidate));

        let wrong_label = QuerySpec::new(
            parse_selector(r#"{app="worker"}"#).unwrap(),
            None,
            Direction::Forward,
            100,
        );
        assert!(!wrong_label.matches(&candidate));

        let wrong_line = QuerySpec::new(
            BTreeMap::new(),
            Some("database".to_owned()),
            Direction::Forward,
            100,
        );
        assert!(!wrong_line.matches(&candidate));

        let outside_time_range =
            QuerySpec::new(BTreeMap::new(), None, Direction::Forward, 100).with_time_range(2, 10);
        assert!(!outside_time_range.matches(&candidate));
    }

    #[test]
    fn parses_directions_case_insensitively() {
        assert_eq!(Direction::from_str("forward").unwrap(), Direction::Forward);
        assert!(Direction::Forward.is_forward());
        assert!(!Direction::Backward.is_forward());
        assert_eq!(
            Direction::from_str("BACKWARD").unwrap(),
            Direction::Backward
        );
        assert!(Direction::from_str("newest").is_err());
    }
}
