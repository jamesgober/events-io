//! Pipeline and deployment files: a strict subset of TOML (PLAN 6.10,
//! `docs/PIPELINE-FILES.md`).
//!
//! Two passes. [`parse`] reads the text into sections of keys and values,
//! each with its line and column, and refuses anything outside the subset.
//! [`read`] maps the sections onto the [`Pipeline`] and [`Step`] builders and
//! refuses unknown keys and values of the wrong type, so every error in the
//! text points at it. What the builders check when a pipeline is defined
//! (cycles, unknown steps and handlers, policy ranges) is checked there, once,
//! for files and code alike.

use std::{collections::HashMap, collections::HashSet, io::Read, path::Path, time::Duration};

use super::{
    CatchUp, Condition, Effect, MAX_ATTEMPTS, MAX_REPLACEMENTS, NAME_MAX, Pipeline, Policy, Retry,
    Step, StepWait, name_ok,
};
use crate::error::FileError;

/// The largest file, in bytes: 1 MiB.
pub(crate) const FILE_MAX: usize = 1 << 20;
/// The most keys in one file, table headers included.
pub(crate) const KEYS_MAX: usize = 4096;
/// The most values in one array.
const ARRAY_MAX: usize = 256;
/// The most parts in one table header (`[a.b.c]` has three).
const PATH_MAX: usize = 8;

const NAME_RULE: &str =
    "is not a valid name: use 1 to 128 bytes of ASCII letters, digits and _ . - : * #";
const DURATION_RULE: &str =
    "is not a duration: write a whole number and a unit (ms, s, m, h or d), such as \"30s\"";

/// A line and column, both from 1; columns count characters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Pos {
    line: u32,
    column: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Value {
    Str(String),
    Int(i64),
    Bool(bool),
    Array(Vec<Item>),
}

/// An array element and where it starts.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Item {
    at: Pos,
    value: Value,
}

/// `key = value`, with where each starts.
#[derive(Debug)]
struct Pair {
    key: String,
    at: Pos,
    value: Value,
    value_at: Pos,
}

/// A table header and the keys under it. The first section, with an empty
/// path, holds the keys before any header.
#[derive(Debug)]
struct Section {
    path: Vec<String>,
    at: Pos,
    array: bool,
    pairs: Vec<Pair>,
}

fn syntax(at: Pos, reason: &'static str) -> FileError {
    FileError::Syntax {
        line: at.line,
        column: at.column,
        reason,
    }
}

/// A control character other than tab, which the format refuses outside
/// line ends.
fn is_control(c: char) -> bool {
    (c < ' ' && c != '\t') || c == '\u{7f}'
}

fn is_bare(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_' || c == '-'
}

struct Cursor<'a> {
    text: &'a str,
    i: usize,
    line: u32,
    column: u32,
}

impl<'a> Cursor<'a> {
    fn new(text: &'a str) -> Self {
        Self {
            text,
            i: 0,
            line: 1,
            column: 1,
        }
    }

    fn rest(&self) -> &'a str {
        &self.text[self.i..]
    }

    fn peek(&self) -> Option<char> {
        self.rest().chars().next()
    }

    fn peek2(&self) -> Option<char> {
        self.rest().chars().nth(1)
    }

    fn pos(&self) -> Pos {
        Pos {
            line: self.line,
            column: self.column,
        }
    }

    fn err(&self, reason: &'static str) -> FileError {
        syntax(self.pos(), reason)
    }

    fn bump(&mut self) -> Option<char> {
        let c = self.peek()?;
        self.i += c.len_utf8();
        if c == '\n' {
            self.line = self.line.saturating_add(1);
            self.column = 1;
        } else {
            self.column = self.column.saturating_add(1);
        }
        Some(c)
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(' ' | '\t')) {
            self.bump();
        }
    }

    /// Spaces, an optional comment, then the end of the line or the file.
    fn end_line(&mut self) -> Result<(), FileError> {
        self.skip_ws();
        if self.peek() == Some('#') {
            self.bump();
            while let Some(c) = self.peek() {
                if c == '\n' || c == '\r' {
                    break;
                }
                if is_control(c) {
                    return Err(self.err("a control character in a comment"));
                }
                self.bump();
            }
        }
        match self.peek() {
            None => Ok(()),
            Some('\n') => {
                self.bump();
                Ok(())
            }
            Some('\r') if self.peek2() == Some('\n') => {
                self.bump();
                self.bump();
                Ok(())
            }
            Some('\r') => Err(self.err("a carriage return must be followed by a line feed")),
            Some(_) => Err(self.err("expected the end of the line")),
        }
    }

    /// `[a.b]` or `[[a.b]]`; returns the path and whether it is an array of
    /// tables.
    fn header(&mut self) -> Result<(Vec<String>, bool), FileError> {
        self.bump();
        let array = self.peek() == Some('[');
        if array {
            self.bump();
        }
        let mut path = Vec::new();
        loop {
            self.skip_ws();
            if path.len() == PATH_MAX {
                return Err(self.err("a table header has more than 8 parts"));
            }
            path.push(self.key()?);
            self.skip_ws();
            match self.peek() {
                Some('.') => {
                    self.bump();
                }
                Some(']') => {
                    self.bump();
                    break;
                }
                _ => return Err(self.err("expected . or ] in the table header")),
            }
        }
        if array {
            if self.peek() == Some(']') {
                self.bump();
            } else {
                return Err(self.err("an array of tables header ends with ]]"));
            }
        }
        Ok((path, array))
    }

    /// A bare key (`[A-Za-z0-9_-]`) or a quoted one.
    fn key(&mut self) -> Result<String, FileError> {
        let at = self.pos();
        let key = match self.peek() {
            Some('"' | '\'') => self.string()?,
            Some(c) if is_bare(c) => {
                let start = self.i;
                while self.peek().is_some_and(is_bare) {
                    self.bump();
                }
                self.text[start..self.i].to_owned()
            }
            _ => return Err(self.err("expected a key")),
        };
        if key.is_empty() {
            return Err(syntax(at, "a key may not be empty"));
        }
        if key.len() > NAME_MAX {
            return Err(syntax(at, "a key is longer than 128 bytes"));
        }
        Ok(key)
    }

    /// A basic (`"..."`) or literal (`'...'`) string on one line.
    fn string(&mut self) -> Result<String, FileError> {
        if self.rest().starts_with("\"\"\"") || self.rest().starts_with("'''") {
            return Err(self.err("multi-line strings are not supported"));
        }
        let quote = self.bump();
        let mut out = String::new();
        loop {
            let at = self.pos();
            match self.bump() {
                None | Some('\n' | '\r') => {
                    return Err(syntax(at, "the string is not closed on its line"));
                }
                Some(c) if Some(c) == quote => return Ok(out),
                Some('\\') if quote == Some('"') => out.push(self.escape(at)?),
                Some(c) if is_control(c) => {
                    return Err(syntax(
                        at,
                        "a control character in a string; in a basic string write it as an escape",
                    ));
                }
                Some(c) => out.push(c),
            }
        }
    }

    fn escape(&mut self, at: Pos) -> Result<char, FileError> {
        let c = match self.bump() {
            Some('b') => '\u{8}',
            Some('t') => '\t',
            Some('n') => '\n',
            Some('f') => '\u{c}',
            Some('r') => '\r',
            Some('"') => '"',
            Some('\\') => '\\',
            Some('u') => return self.unicode(4, at),
            Some('U') => return self.unicode(8, at),
            _ => {
                return Err(syntax(
                    at,
                    "unknown escape: use \\b \\t \\n \\f \\r \\\" \\\\ \\uXXXX or \\UXXXXXXXX",
                ));
            }
        };
        Ok(c)
    }

    fn unicode(&mut self, digits: usize, at: Pos) -> Result<char, FileError> {
        let mut v: u32 = 0;
        for _ in 0..digits {
            let d = self
                .peek()
                .and_then(|c| c.to_digit(16))
                .ok_or_else(|| syntax(at, "\\u needs 4 hexadecimal digits and \\U needs 8"))?;
            self.bump();
            v = v * 16 + d;
        }
        char::from_u32(v).ok_or_else(|| syntax(at, "the escape is not a Unicode scalar value"))
    }

    fn value(&mut self, in_array: bool) -> Result<Value, FileError> {
        match self.peek() {
            Some('"' | '\'') => Ok(Value::Str(self.string()?)),
            Some('[') if in_array => Err(self.err("arrays inside arrays are not supported")),
            Some('[') => self.array(),
            Some('{') => Err(self.err("inline tables are not supported: use a table header")),
            Some(c) if c == '+' || c == '-' || c.is_ascii_digit() => self.integer(),
            _ => {
                for (word, v) in [("true", true), ("false", false)] {
                    let rest = self.rest();
                    if rest.starts_with(word)
                        && !rest[word.len()..].chars().next().is_some_and(is_bare)
                    {
                        for _ in 0..word.len() {
                            self.bump();
                        }
                        return Ok(Value::Bool(v));
                    }
                }
                Err(self.err("expected a value: a string, an integer, true, false or an array"))
            }
        }
    }

    fn integer(&mut self) -> Result<Value, FileError> {
        let at = self.pos();
        let start = self.i;
        while self
            .peek()
            .is_some_and(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | ':' | '+' | '-'))
        {
            self.bump();
        }
        let token = &self.text[start..self.i];
        let (sign, body) = match token.as_bytes().first() {
            Some(b'+' | b'-') => token.split_at(1),
            _ => ("", token),
        };
        if ["0x", "0o", "0b"].iter().any(|p| body.starts_with(p)) {
            return Err(syntax(at, "only decimal integers are supported"));
        }
        if body.contains(['.', 'e', 'E']) || body == "inf" || body == "nan" {
            return Err(syntax(at, "floats are not supported"));
        }
        if body.contains([':', '-', '+']) {
            return Err(syntax(at, "dates and times are not supported"));
        }
        let b = body.as_bytes();
        let digits_ok = !b.is_empty()
            && b.iter().all(|c| c.is_ascii_digit() || *c == b'_')
            && b[0].is_ascii_digit()
            && b[b.len() - 1].is_ascii_digit()
            && !body.contains("__");
        if !digits_ok {
            return Err(syntax(at, "not a valid integer"));
        }
        if b.len() > 1 && b[0] == b'0' {
            return Err(syntax(at, "leading zeros are not allowed"));
        }
        let mut plain = String::with_capacity(token.len());
        plain.push_str(sign);
        plain.extend(body.chars().filter(|c| *c != '_'));
        plain
            .parse::<i64>()
            .map(Value::Int)
            .map_err(|_| syntax(at, "the integer is out of range"))
    }

    /// A one-line array of strings, integers or booleans.
    fn array(&mut self) -> Result<Value, FileError> {
        self.bump();
        let mut items = Vec::new();
        loop {
            self.skip_ws();
            match self.peek() {
                Some(']') => {
                    self.bump();
                    return Ok(Value::Array(items));
                }
                None | Some('\n' | '\r' | '#') => {
                    return Err(self.err("an array must close on its line"));
                }
                _ => {}
            }
            if items.len() == ARRAY_MAX {
                return Err(FileError::Limit {
                    what: "an array",
                    limit: ARRAY_MAX,
                });
            }
            let at = self.pos();
            let value = self.value(true)?;
            items.push(Item { at, value });
            self.skip_ws();
            match self.peek() {
                Some(',') => {
                    self.bump();
                }
                Some(']') => {
                    self.bump();
                    return Ok(Value::Array(items));
                }
                None | Some('\n' | '\r' | '#') => {
                    return Err(self.err("an array must close on its line"));
                }
                _ => return Err(self.err("expected , or ] in the array")),
            }
        }
    }
}

/// Reads `text` into sections, refusing anything outside the subset.
fn parse(text: &str) -> Result<Vec<Section>, FileError> {
    if text.len() > FILE_MAX {
        return Err(FileError::Limit {
            what: "the file",
            limit: FILE_MAX,
        });
    }
    let mut c = Cursor::new(text.strip_prefix('\u{feff}').unwrap_or(text));
    let mut sections = vec![Section {
        path: Vec::new(),
        at: Pos { line: 1, column: 1 },
        array: false,
        pairs: Vec::new(),
    }];
    let mut tables: HashSet<Vec<String>> = HashSet::new();
    let mut arrays: HashSet<Vec<String>> = HashSet::new();
    let mut keys = 0usize;
    loop {
        c.skip_ws();
        let at = c.pos();
        match c.peek() {
            None => break,
            Some('#' | '\n' | '\r') => {}
            Some('[') => {
                let (path, array) = c.header()?;
                let mixed = if array {
                    tables.contains(&path)
                } else {
                    arrays.contains(&path)
                };
                if mixed {
                    return Err(FileError::Invalid {
                        line: at.line,
                        column: at.column,
                        key: path.join("."),
                        reason: "is used both as a table and as an array of tables".into(),
                    });
                }
                if array {
                    arrays.insert(path.clone());
                } else if !tables.insert(path.clone()) {
                    return Err(FileError::Duplicate {
                        line: at.line,
                        column: at.column,
                        key: path.join("."),
                    });
                }
                sections.push(Section {
                    path,
                    at,
                    array,
                    pairs: Vec::new(),
                });
                keys += 1;
            }
            Some(_) => {
                let key = c.key()?;
                c.skip_ws();
                match c.peek() {
                    Some('=') => {
                        c.bump();
                    }
                    Some('.') => {
                        return Err(c.err("dotted keys are not supported: use a table header"));
                    }
                    _ => return Err(c.err("expected = after the key")),
                }
                c.skip_ws();
                let value_at = c.pos();
                let value = c.value(false)?;
                let Some(section) = sections.last_mut() else {
                    break;
                };
                if section.pairs.iter().any(|p| p.key == key) {
                    return Err(FileError::Duplicate {
                        line: at.line,
                        column: at.column,
                        key,
                    });
                }
                section.pairs.push(Pair {
                    key,
                    at,
                    value,
                    value_at,
                });
                keys += 1;
            }
        }
        if keys > KEYS_MAX {
            return Err(FileError::Limit {
                what: "the number of keys",
                limit: KEYS_MAX,
            });
        }
        c.end_line()?;
    }
    Ok(sections)
}

// ------------------------------------------------------------ the schema

fn invalid(p: &Pair, reason: impl Into<String>) -> FileError {
    FileError::Invalid {
        line: p.value_at.line,
        column: p.value_at.column,
        key: p.key.clone(),
        reason: reason.into(),
    }
}

fn unknown(p: &Pair) -> FileError {
    FileError::UnknownKey {
        line: p.at.line,
        column: p.at.column,
        key: p.key.clone(),
    }
}

fn string(p: &Pair) -> Result<&str, FileError> {
    match &p.value {
        Value::Str(s) => Ok(s),
        _ => Err(invalid(p, "must be a string")),
    }
}

/// A string, or an array of strings.
fn strings(p: &Pair) -> Result<Vec<String>, FileError> {
    match &p.value {
        Value::Str(s) => Ok(vec![s.clone()]),
        Value::Array(items) => items
            .iter()
            .map(|i| match &i.value {
                Value::Str(s) => Ok(s.clone()),
                _ => Err(FileError::Invalid {
                    line: i.at.line,
                    column: i.at.column,
                    key: p.key.clone(),
                    reason: "must be a string or an array of strings".into(),
                }),
            })
            .collect(),
        _ => Err(invalid(p, "must be a string or an array of strings")),
    }
}

fn boolean(p: &Pair) -> Result<bool, FileError> {
    match p.value {
        Value::Bool(b) => Ok(b),
        _ => Err(invalid(p, "must be true or false")),
    }
}

fn integer(p: &Pair, min: i64, max: i64) -> Result<i64, FileError> {
    match p.value {
        Value::Int(n) if (min..=max).contains(&n) => Ok(n),
        Value::Int(_) => Err(invalid(p, format!("must be between {min} and {max}"))),
        _ => Err(invalid(p, "must be an integer")),
    }
}

/// `30s`: a whole number and one unit.
fn parse_duration(s: &str) -> Option<Duration> {
    let split = s.find(|c: char| !c.is_ascii_digit())?;
    if split == 0 {
        return None;
    }
    let (n, unit) = s.split_at(split);
    let n: u64 = n.parse().ok()?;
    let per: u64 = match unit {
        "ms" => 1,
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => return None,
    };
    Some(Duration::from_millis(n.checked_mul(per)?))
}

fn duration(p: &Pair) -> Result<Duration, FileError> {
    parse_duration(string(p)?).ok_or_else(|| invalid(p, DURATION_RULE))
}

/// A cron expression, checked here so a bad one names its line.
fn cron(p: &Pair) -> Result<String, FileError> {
    let text = string(p)?;
    super::cron::Cron::parse(text)
        .map_err(|reason| invalid(p, format!("is not valid: {reason}")))?;
    Ok(text.to_owned())
}

/// The policy keys a pipeline or a step may set, gathered before the
/// `Policy` is built: `attempts` and `backoff` make one retry setting.
#[derive(Default)]
struct PolicyKeys {
    attempts: Option<u32>,
    backoff: Option<(Duration, Duration)>,
    policy: Policy,
}

impl PolicyKeys {
    /// Takes `p` if it is a policy key; `Ok(false)` if it is not one.
    fn take(&mut self, p: &Pair) -> Result<bool, FileError> {
        match p.key.as_str() {
            "attempts" => {
                let n = integer(p, 1, i64::from(MAX_ATTEMPTS))?;
                self.attempts = u32::try_from(n).ok();
            }
            "backoff" => {
                let bad = || {
                    invalid(
                        p,
                        "is not a backoff: write two durations, such as \"1s..10m\"",
                    )
                };
                let (min, max) = string(p)?.split_once("..").ok_or_else(bad)?;
                let min = parse_duration(min).ok_or_else(bad)?;
                let max = parse_duration(max).ok_or_else(bad)?;
                self.backoff = Some((min, max));
            }
            "timeout" => self.policy.timeout = Some(duration(p)?),
            "heartbeat_timeout" => self.policy.heartbeat = Some(duration(p)?),
            "stall_timeout" => self.policy.stall = Some(duration(p)?),
            "max_replacements" => {
                let n = integer(p, 0, i64::from(MAX_REPLACEMENTS))?;
                self.policy.replacements = u32::try_from(n).ok();
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    fn build(self) -> Policy {
        let mut policy = self.policy;
        if self.attempts.is_some() || self.backoff.is_some() {
            let mut r = self.attempts.map_or_else(Retry::default, Retry::attempts);
            if let Some((min, max)) = self.backoff {
                r = r.backoff(min, max);
            }
            policy.retries = Some(r);
        }
        policy
    }
}

/// What a file defines, in the order the file names it.
#[derive(Debug, Default)]
pub(crate) struct Loaded {
    pub(crate) pipelines: Vec<Pipeline>,
    /// What its `[node]` table says it is for, and where that is written.
    mode: Option<(Mode, Pos)>,
}

/// How an engine is built, which a file's `[node] mode` must match (D-077).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Mode {
    /// Owns its ledger and does not listen.
    Single,
    /// Owns its ledger and listens (`Builder::listen`).
    Engine,
    /// Built with `Builder::connect`.
    Connect,
}

impl Mode {
    fn name(self) -> &'static str {
        match self {
            Self::Single => "single",
            Self::Engine => "engine",
            Self::Connect => "connect",
        }
    }

    /// How to build an engine this way.
    fn build(self) -> &'static str {
        match self {
            Self::Single => "with Builder::dir or memory and without Builder::listen",
            Self::Engine => "with Builder::dir and Builder::listen",
            Self::Connect => "with Builder::connect",
        }
    }
}

impl Loaded {
    /// Checks the file's `[node] mode`, if it has one, against how the
    /// engine loading it was built.
    pub(crate) fn check_mode(&self, is: Mode) -> Result<(), FileError> {
        match self.mode {
            Some((want, at)) if want != is => Err(FileError::Invalid {
                line: at.line,
                column: at.column,
                key: "mode".into(),
                reason: format!(
                    "the file is for mode \"{}\", and this engine runs as \"{}\": build it {}, or set mode = \"{}\"",
                    want.name(),
                    is.name(),
                    want.build(),
                    is.name()
                ),
            }),
            _ => Ok(()),
        }
    }
}

fn check_name(name: &str, at: Pos) -> Result<(), FileError> {
    if name_ok(name) {
        Ok(())
    } else {
        Err(FileError::Invalid {
            line: at.line,
            column: at.column,
            key: name.to_owned(),
            reason: NAME_RULE.into(),
        })
    }
}

/// Reads a pipeline or deployment file.
pub(crate) fn read(text: &str) -> Result<Loaded, FileError> {
    let sections = parse(text)?;
    let mut pipelines: Vec<Pipeline> = Vec::new();
    let mut index: HashMap<String, usize> = HashMap::new();
    let mut slot = |name: &str| -> usize {
        *index.entry(name.to_owned()).or_insert_with(|| {
            pipelines.push(Pipeline::new(name));
            pipelines.len() - 1
        })
    };
    let mut steps: Vec<(usize, Step)> = Vec::new();
    let mut tables: Vec<(usize, Table)> = Vec::new();
    let mut mode = None;
    for s in &sections {
        let path: Vec<&str> = s.path.iter().map(String::as_str).collect();
        match (path.as_slice(), s.array) {
            ([] | ["pipeline"], false) => {
                if let Some(p) = s.pairs.first() {
                    return Err(unknown(p));
                }
            }
            (["pipeline", name], false) => {
                check_name(name, s.at)?;
                let at = slot(name);
                let mut t = Table::default();
                let mut keys = PolicyKeys::default();
                for p in &s.pairs {
                    match p.key.as_str() {
                        "on" => t.triggers = strings(p)?,
                        "compensate_on_cancel" => t.on_cancel = boolean(p)?,
                        "sealed" => t.sealed = boolean(p)?,
                        "cron" => t.cron = Some(cron(p)?),
                        "catch_up" => {
                            t.catch_up = match string(p)? {
                                "one" => CatchUp::One,
                                "none" => CatchUp::None,
                                _ => return Err(invalid(p, "must be \"one\" or \"none\"")),
                            }
                        }
                        _ if keys.take(p)? => {}
                        _ => return Err(unknown(p)),
                    }
                }
                t.policy = keys.build();
                tables.push((at, t));
            }
            (["pipeline", name, "step"], true) => {
                check_name(name, s.at)?;
                let at = slot(name);
                steps.push((at, step(s)?));
            }
            (["pipeline", _, "step"], false) => {
                return Err(FileError::Invalid {
                    line: s.at.line,
                    column: s.at.column,
                    key: "step".into(),
                    reason: "must be an array of tables: write [[pipeline.NAME.step]]".into(),
                });
            }
            (["node"], false) => mode = node(s)?.or(mode),
            (["service", _], false) => return Err(service(s)),
            _ => {
                return Err(FileError::UnknownKey {
                    line: s.at.line,
                    column: s.at.column,
                    key: s.path.join("."),
                });
            }
        }
    }
    for (at, t) in tables {
        let p = &mut pipelines[at];
        p.triggers = t.triggers;
        p.policy = t.policy;
        p.compensate_on_cancel = t.on_cancel;
        p.cron = t.cron;
        p.catch_up = t.catch_up;
        p.sealed = t.sealed;
    }
    for (at, step) in steps {
        pipelines[at].steps.push(step);
    }
    Ok(Loaded { pipelines, mode })
}

/// The keys of one `[pipeline.NAME]` table.
#[derive(Default)]
struct Table {
    triggers: Vec<String>,
    policy: Policy,
    on_cancel: bool,
    cron: Option<String>,
    catch_up: CatchUp,
    sealed: bool,
}

/// One `[[pipeline.NAME.step]]`.
fn step(s: &Section) -> Result<Step, FileError> {
    let mut name = None;
    let mut handler = None;
    let mut after = Vec::new();
    let mut input = None;
    let mut compensate = None;
    let mut wait: Option<(&Pair, StepWait)> = None;
    let mut effect: Option<(&Pair, Effect)> = None;
    let mut kind: Option<(&Pair, &str)> = None;
    // An HTTP step's request: method, url and headers.
    let mut method: Option<(&Pair, crate::steps::http::Method)> = None;
    let mut url: Option<&Pair> = None;
    let mut headers: Option<(&Pair, Vec<String>)> = None;
    let mut keys = PolicyKeys::default();
    // The condition: `when` names a predicate; `when_header` or
    // `when_output` names what to test, with `equals` or `not_equals` (or
    // neither, for exists).
    let mut subject: Option<(&Pair, bool)> = None;
    let mut named: Option<&Pair> = None;
    let mut test: Option<&Pair> = None;
    for p in &s.pairs {
        let one_condition = || {
            invalid(
                p,
                "a step has one condition: use one of when, when_header and when_output",
            )
        };
        match p.key.as_str() {
            "when" => {
                if subject.is_some() {
                    return Err(one_condition());
                }
                string(p)?;
                named = Some(p);
            }
            k @ ("when_header" | "when_output") => {
                if subject.is_some() || named.is_some() {
                    return Err(one_condition());
                }
                string(p)?;
                subject = Some((p, k == "when_header"));
            }
            "equals" | "not_equals" => {
                if test.is_some() {
                    return Err(invalid(
                        p,
                        "a condition has one test: use equals or not_equals",
                    ));
                }
                string(p)?;
                test = Some(p);
            }
            "name" => {
                let n = string(p)?;
                if !name_ok(n) {
                    return Err(invalid(p, NAME_RULE));
                }
                name = Some(n.to_owned());
            }
            "run" => handler = Some(string(p)?.to_owned()),
            "after" => after = strings(p)?,
            "input" => input = Some(string(p)?.to_owned()),
            "compensate" => compensate = Some(string(p)?.to_owned()),
            "kind" => {
                let builtin = match string(p)? {
                    "db_write" => crate::steps::DB_WRITE,
                    "notify" => crate::steps::NOTIFY,
                    "email" => crate::steps::EMAIL,
                    "http" => crate::steps::HTTP,
                    _ => {
                        return Err(invalid(
                            p,
                            "must be \"db_write\", \"notify\", \"email\" or \"http\"",
                        ));
                    }
                };
                kind = Some((p, builtin));
            }
            "method" => {
                let m = crate::steps::http::Method::parse(string(p)?).ok_or_else(|| {
                    invalid(
                        p,
                        "must be \"GET\", \"POST\", \"PUT\", \"PATCH\" or \"DELETE\"",
                    )
                })?;
                method = Some((p, m));
            }
            "url" => {
                string(p)?;
                url = Some(p);
            }
            "headers" => headers = Some((p, strings(p)?)),
            "effect" => {
                let e = match string(p)? {
                    "at_least_once" => Effect::AtLeastOnce,
                    "at_most_once" => Effect::AtMostOnce,
                    _ => return Err(invalid(p, "must be \"at_least_once\" or \"at_most_once\"")),
                };
                effect = Some((p, e));
            }
            k @ ("delay" | "wait_cron") => {
                if wait.is_some() {
                    return Err(invalid(p, "a step waits once: use delay or wait_cron"));
                }
                let w = if k == "delay" {
                    StepWait::Delay(duration(p)?)
                } else {
                    StepWait::Cron(cron(p)?)
                };
                wait = Some((p, w));
            }
            _ if keys.take(p)? => {}
            _ => return Err(unknown(p)),
        }
    }
    let Some(name) = name else {
        return Err(FileError::Invalid {
            line: s.at.line,
            column: s.at.column,
            key: "name".into(),
            reason: "is required in every step".into(),
        });
    };
    let when = match (named, subject, test) {
        (Some(p), None, None) => Some(Condition::named(string(p)?)),
        (None, Some((p, header)), test) => {
            let on = string(p)?;
            let subject = if header {
                Condition::header(on)
            } else {
                Condition::output(on)
            };
            Some(match test {
                None => subject.exists(),
                Some(t) if t.key == "equals" => subject.equals(string(t)?),
                Some(t) => subject.not_equals(string(t)?),
            })
        }
        (_, _, Some(t)) => {
            return Err(invalid(
                t,
                "needs when_header or when_output to say what it tests",
            ));
        }
        (None, None, None) => None,
        (Some(_), Some(_), None) => None,
    };
    if let Some((p, _)) = &wait
        && (handler.is_some() || when.is_some() || compensate.is_some())
    {
        return Err(invalid(
            p,
            "a delay or wait_cron step runs no handler: drop run, when and compensate",
        ));
    }
    if let Some((p, builtin)) = kind {
        if handler.is_some() || wait.is_some() {
            return Err(invalid(
                p,
                "a built-in step runs no handler and waits for nothing: drop run, delay and wait_cron",
            ));
        }
        handler = Some(builtin.to_owned());
    }
    let http = http_request(s, kind.map(|(_, k)| k), method, url, headers)?;
    if let (Some(_), Some((p, Effect::AtMostOnce))) = (&wait, &effect) {
        return Err(invalid(
            p,
            "a delay or wait_cron step has no effect: drop effect",
        ));
    }
    let mut step = Step::new(&name);
    step.wait = wait.map(|(_, w)| w);
    step.when = when;
    step.handler = handler;
    step.after = after;
    step.input = input;
    step.compensate = compensate;
    step.effect = effect.map_or(Effect::AtLeastOnce, |(_, e)| e);
    step.policy = keys.build();
    step.http = http;
    Ok(step)
}

/// An HTTP step's request from its `method`, `url` and `headers` keys,
/// which only a `kind = "http"` step has. Each header is `"name: value"`.
/// The request itself is checked when the pipeline is defined.
fn http_request(
    s: &Section,
    kind: Option<&str>,
    method: Option<(&Pair, crate::steps::http::Method)>,
    url: Option<&Pair>,
    headers: Option<(&Pair, Vec<String>)>,
) -> Result<Option<crate::steps::http::Http>, FileError> {
    if kind != Some(crate::steps::HTTP) {
        let stray = method
            .map(|(p, _)| p)
            .or(url)
            .or(headers.as_ref().map(|(p, _)| *p));
        return match stray {
            Some(p) => Err(invalid(
                p,
                "only a kind = \"http\" step has method, url and headers",
            )),
            None => Ok(None),
        };
    }
    let required = |key: &str| FileError::Invalid {
        line: s.at.line,
        column: s.at.column,
        key: key.into(),
        reason: "is required in a kind = \"http\" step".into(),
    };
    let (_, method) = method.ok_or_else(|| required("method"))?;
    let url = url.ok_or_else(|| required("url"))?;
    use crate::steps::http::{Http, Method};
    let url = string(url)?;
    let mut h = match method {
        Method::Get => Http::get(url),
        Method::Post => Http::post(url),
        Method::Put => Http::put(url),
        Method::Patch => Http::patch(url),
        Method::Delete => Http::delete(url),
    };
    if let Some((p, list)) = headers {
        for line in &list {
            let Some((name, value)) = line.split_once(':') else {
                return Err(invalid(p, "each header is \"name: value\""));
            };
            h = h.header(name.trim(), value.trim());
        }
    }
    Ok(Some(h))
}

/// `[node]`: what the file is for. A file cannot choose how an engine is
/// built (it is loaded into one already built, and keys never go in files),
/// so `mode` is a check that the engine loading it was built that way
/// (D-077).
fn node(s: &Section) -> Result<Option<(Mode, Pos)>, FileError> {
    let mut mode = None;
    for p in &s.pairs {
        match p.key.as_str() {
            "mode" => {
                let m = match string(p)? {
                    "single" => Mode::Single,
                    "engine" => Mode::Engine,
                    "connect" => Mode::Connect,
                    "remote" => {
                        return Err(invalid(
                            p,
                            "write \"engine\" for an engine that listens, or \"connect\" for a process built with Builder::connect",
                        ));
                    }
                    _ => {
                        return Err(invalid(p, "must be \"single\", \"engine\" or \"connect\""));
                    }
                };
                mode = Some((m, p.value_at));
            }
            _ => return Err(unknown(p)),
        }
    }
    Ok(mode)
}

/// `[service."NAME"]` is refused: a handler runs wherever a process built
/// with `Builder::connect` registers it, so there is no route to configure
/// (D-077).
fn service(s: &Section) -> FileError {
    FileError::Invalid {
        line: s.at.line,
        column: s.at.column,
        key: s.path.join("."),
        reason: "handlers are not routed in a file: register the handler with Engine::handler in a process built with Builder::connect, and remove this table".into(),
    }
}

/// Reads the file at `path`: at most [`FILE_MAX`] bytes of UTF-8.
pub(crate) fn read_path(path: &Path) -> Result<String, FileError> {
    let fail = |source| FileError::Read {
        path: path.to_owned(),
        source,
    };
    let file = std::fs::File::open(path).map_err(fail)?;
    let mut bytes = Vec::new();
    let limit = u64::try_from(FILE_MAX).unwrap_or(u64::MAX) + 1;
    file.take(limit).read_to_end(&mut bytes).map_err(fail)?;
    if bytes.len() > FILE_MAX {
        return Err(FileError::Limit {
            what: "the file",
            limit: FILE_MAX,
        });
    }
    String::from_utf8(bytes).map_err(|e| {
        let good = &e.as_bytes()[..e.utf8_error().valid_up_to()];
        let good = std::str::from_utf8(good).unwrap_or_default();
        let line = good.matches('\n').count() + 1;
        let column = good.rsplit('\n').next().map_or(0, |l| l.chars().count()) + 1;
        FileError::Syntax {
            line: u32::try_from(line).unwrap_or(u32::MAX),
            column: u32::try_from(column).unwrap_or(u32::MAX),
            reason: "the file is not valid UTF-8",
        }
    })
}

/// The fuzz check: reading never panics, an error points inside the text,
/// and whatever reads resolves (or is refused) without a panic.
#[cfg(any(test, fuzzing))]
pub(crate) fn fuzz_check(data: &[u8]) -> Result<(), String> {
    let Ok(text) = std::str::from_utf8(data) else {
        return Ok(());
    };
    match read(text) {
        Ok(loaded) => {
            for p in &loaded.pipelines {
                let _ = p.resolve(&Policy::new(), &|_| true, &|_| true);
            }
            Ok(())
        }
        Err(e) => {
            let lines = u32::try_from(text.split('\n').count()).unwrap_or(u32::MAX);
            let at = match &e {
                FileError::Syntax { line, column, .. }
                | FileError::UnknownKey { line, column, .. }
                | FileError::Duplicate { line, column, .. }
                | FileError::Invalid { line, column, .. } => Some((*line, *column)),
                _ => None,
            };
            match at {
                Some((line, column)) if line == 0 || column == 0 || line > lines => {
                    Err(format!("{e} points outside a text of {lines} lines"))
                }
                _ => Ok(()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn err(text: &str) -> String {
        match read(text) {
            Ok(l) => panic!("read {text:?} as {:?}", l.pipelines),
            Err(e) => e.to_string(),
        }
    }

    fn one(text: &str) -> Pipeline {
        let mut l = read(text).unwrap_or_else(|e| panic!("{e}"));
        assert_eq!(l.pipelines.len(), 1);
        l.pipelines.remove(0)
    }

    const LISTING: &str = r#"
# Thumbnails, then the search index, then mail.
[pipeline.listing_published]
on = "listing.published"
timeout = "10m"
compensate_on_cancel = true
sealed = true

[[pipeline.listing_published.step]]
name = "thumbnails"
run = "media.thumbnails"
compensate = "media.delete_thumbnails"
timeout = "2m"
attempts = 5
backoff = "1s..10m"

[[pipeline.listing_published.step]]
name = "index"            # comment after a value
run = 'search.index'
after = ["thumbnails",]
heartbeat_timeout = "30s"
stall_timeout = "90s"
max_replacements = 2
"#;

    #[test]
    fn test_a_file_reads_into_the_same_pipeline_as_the_builder() {
        let built = Pipeline::new("listing_published")
            .on("listing.published")
            .policy(Policy::new().timeout(Duration::from_secs(600)))
            .compensate_on_cancel(true)
            .sealed(true)
            .step(
                Step::new("thumbnails")
                    .run("media.thumbnails")
                    .compensate("media.delete_thumbnails")
                    .timeout(Duration::from_secs(120))
                    .retries(
                        Retry::attempts(5)
                            .backoff(Duration::from_secs(1), Duration::from_secs(600)),
                    ),
            )
            .step(
                Step::new("index")
                    .run("search.index")
                    .after(["thumbnails"])
                    .heartbeat_timeout(Duration::from_secs(30))
                    .stall_timeout(Duration::from_secs(90))
                    .max_replacements(2),
            );
        assert_eq!(one(LISTING), built);
    }

    #[test]
    fn test_steps_may_come_before_their_pipeline_table_and_crlf_and_a_bom_read() {
        let text = "\u{feff}[[pipeline.p.step]]\r\nname = \"a\"\r\n[pipeline.p]\r\non = [\"x.y\", \"z.#\"]\r\n";
        let p = one(text);
        assert_eq!(p.triggers, ["x.y", "z.#"]);
        assert_eq!(p.steps.len(), 1);
        assert_eq!(p.steps[0].name, "a");
    }

    #[test]
    fn test_attempts_alone_keeps_the_default_backoff() {
        let p = one("[pipeline.p]\nattempts = 3\n");
        assert_eq!(p.policy.retries, Some(Retry::attempts(3)));
        let p = one("[pipeline.p]\nbackoff = \"0ms..0ms\"\n");
        assert_eq!(
            p.policy.retries,
            Some(Retry::default().backoff(Duration::ZERO, Duration::ZERO))
        );
    }

    #[test]
    fn test_strings_decode_their_escapes() {
        let p = one(r#"[pipeline."q.r"]
on = "a\u0062\U00000063\t\"\\"
"#);
        assert_eq!(p.name(), "q.r");
        assert_eq!(p.triggers, ["abc\t\"\\"]);
        let p = one("[pipeline.p]\non = 'C:\\no\\escapes'\n");
        assert_eq!(p.triggers, ["C:\\no\\escapes"]);
    }

    #[test]
    fn test_errors_name_the_line_and_column() {
        assert_eq!(
            err("[pipeline.p]\n  tmeout = \"1s\"\n"),
            "line 2, column 3: unknown key \"tmeout\""
        );
        assert_eq!(
            err("[pipeline.p]\non = \"a\"\non = \"b\"\n"),
            "line 3, column 1: \"on\" is given twice"
        );
        assert_eq!(
            err("[pipeline.p]\n[pipeline.p]\n"),
            "line 2, column 1: \"pipeline.p\" is given twice"
        );
        assert_eq!(
            err("[pipeline.p]\ntimeout = \"5 minutes\"\n"),
            format!("line 2, column 11: \"timeout\" {DURATION_RULE}")
        );
        assert_eq!(
            err("[[pipeline.p.step]]\nrun = \"x\"\n"),
            "line 1, column 1: \"name\" is required in every step"
        );
        assert_eq!(
            err("[pipeline.p]\nattempts = 0\n"),
            "line 2, column 12: \"attempts\" must be between 1 and 100"
        );
        assert_eq!(
            err("[pipeline.p]\nattempts = \"3\"\n"),
            "line 2, column 12: \"attempts\" must be an integer"
        );
        assert_eq!(
            err("[pipeline.p]\non = [\"a\", 1]\n"),
            "line 2, column 12: \"on\" must be a string or an array of strings"
        );
        assert_eq!(
            err("[pipeline.p]\non = \"é\" x\n"),
            "line 2, column 10: expected the end of the line"
        );
    }

    #[test]
    fn test_what_the_subset_leaves_out_is_refused_with_a_reason() {
        for (text, reason) in [
            ("[pipeline.p]\nattempts = 1.5\n", "floats are not supported"),
            ("[pipeline.p]\nattempts = 1e3\n", "floats are not supported"),
            ("[pipeline.p]\nattempts = 0x10\n", "only decimal integers"),
            ("[pipeline.p]\nattempts = 2026-12-15\n", "dates and times"),
            ("[pipeline.p]\nattempts = 007\n", "leading zeros"),
            ("[pipeline.p]\nattempts = 1__0\n", "not a valid integer"),
            (
                "[pipeline.p]\nattempts = 99999999999999999999\n",
                "out of range",
            ),
            ("[pipeline.p]\non = \"\"\"x\"\"\"\n", "multi-line strings"),
            ("[pipeline.p]\non = {a = 1}\n", "inline tables"),
            ("[pipeline.p]\non = [[\"a\"]]\n", "arrays inside arrays"),
            ("[pipeline.p]\non = [\"a\",\n\"b\"]\n", "close on its line"),
            ("[pipeline.p]\non = \"a\n", "not closed on its line"),
            ("[pipeline.p]\non = \"\\q\"\n", "unknown escape"),
            ("[pipeline.p]\non = \"\\uD800\"\n", "not a Unicode scalar"),
            ("[pipeline.p]\non = \"a\u{1}\"\n", "control character"),
            (
                "[pipeline.p]\n# bell \u{7}\n",
                "control character in a comment",
            ),
            ("[pipeline.p]\non = \"a\"\r", "carriage return"),
            ("pipeline.p.on = \"a\"\n", "dotted keys"),
            ("[pipeline.p\n", "expected . or ]"),
            ("[[pipeline.p.step]\n", "ends with ]]"),
            ("[pipeline.\"\"]\n", "may not be empty"),
            ("[pipeline.p]\non = yes\n", "expected a value"),
            ("[pipeline.p]\non\n", "expected = after the key"),
            ("[a.b.c.d.e.f.g.h.i]\n", "more than 8 parts"),
        ] {
            let e = err(text);
            assert!(e.contains(reason), "{text:?} gave {e:?}, not {reason:?}");
        }
    }

    #[test]
    fn test_the_schema_refuses_what_it_does_not_know() {
        for (text, reason) in [
            ("on = \"a\"\n", "unknown key \"on\""),
            ("[pipelines.p]\n", "unknown key \"pipelines.p\""),
            (
                "[pipeline.p.step]\nname = \"a\"\n",
                "must be an array of tables",
            ),
            (
                "[[pipeline.p.step]]\nname = \"a\"\n[pipeline.p.step]\n",
                "both as a table and as an array",
            ),
            (
                "[[pipeline.p.step]]\nname = \"a\"\nkind = \"grpc\"\n",
                "must be \"db_write\", \"notify\", \"email\" or \"http\"",
            ),
            ("[[pipeline.p.step]]\nname = \"a b\"\n", "not a valid name"),
            ("[pipeline.\"a b\"]\n", "not a valid name"),
            ("[pipeline.p]\nbackoff = \"1s-10m\"\n", "not a backoff"),
            (
                "[pipeline.p]\nmax_replacements = 101\n",
                "between 0 and 100",
            ),
            (
                "[pipeline.p]\ntimeout = \"99999999999999999999d\"\n",
                "not a duration",
            ),
            ("[pipeline.p]\ntimeout = \"10 s\"\n", "not a duration"),
            (
                "[pipeline.p]\ncompensate_on_cancel = \"yes\"\n",
                "must be true or false",
            ),
            (
                "[[pipeline.p.step]]\nname = \"a\"\ncompensate = 1\n",
                "must be a string",
            ),
            (
                "[pipeline.p]\ncron = \"0 0 30 2 *\"\n",
                "is not valid: it never fires",
            ),
            ("[pipeline.p]\ncron = 5\n", "must be a string"),
            ("[pipeline.p]\ncatch_up = \"all\"\n", "\"one\" or \"none\""),
            (
                "[[pipeline.p.step]]\nname = \"a\"\ndelay = \"1h\"\nwait_cron = \"* * * * *\"\n",
                "waits once",
            ),
            (
                "[[pipeline.p.step]]\nname = \"a\"\nwait_cron = \"* * *\"\n",
                "five fields",
            ),
            (
                "[[pipeline.p.step]]\nname = \"a\"\ndelay = \"soon\"\n",
                "not a duration",
            ),
            (
                "[[pipeline.p.step]]\nname = \"a\"\ndelay = \"1h\"\nrun = \"h\"\n",
                "runs no handler",
            ),
            ("[node]\nmode = \"remote\"\n", "Builder::connect"),
            (
                "[node]\nmode = \"cluster\"\n",
                "\"single\", \"engine\" or \"connect\"",
            ),
            (
                "[service.\"media.thumbs\"]\nremote = \"media\"\n",
                "register the handler with Engine::handler",
            ),
            ("[service.\"media.thumbs\"]\n", "remove this table"),
        ] {
            let e = err(text);
            assert!(e.contains(reason), "{text:?} gave {e:?}, not {reason:?}");
        }
        assert!(read("[node]\nmode = \"single\"\n").is_ok_and(|l| l.pipelines.is_empty()));
        assert!(read("").is_ok_and(|l| l.pipelines.is_empty()));
    }

    #[test]
    fn test_node_mode_must_match_how_the_engine_was_built() {
        let all = [Mode::Single, Mode::Engine, Mode::Connect];
        for want in all {
            let text = format!("[node]\nmode = \"{}\"\n", want.name());
            let loaded = read(&text).map_err(|e| e.to_string());
            let Ok(loaded) = loaded else {
                panic!("{text:?} did not read: {loaded:?}");
            };
            for is in all {
                let r = loaded.check_mode(is);
                if want == is {
                    assert!(r.is_ok(), "{want:?} on {is:?}: {r:?}");
                } else {
                    let e = r.map_or_else(|e| e.to_string(), |()| String::new());
                    assert!(e.contains(want.build()), "{want:?} on {is:?}: {e}");
                    assert!(
                        e.contains(&format!("set mode = \"{}\"", is.name())),
                        "{want:?} on {is:?}: {e}"
                    );
                    assert!(e.contains("line 2, column 8"), "{e}");
                }
            }
        }
        // A file without `[node]` loads anywhere.
        let any = read("").map_err(|e| e.to_string());
        assert!(any.is_ok_and(|l| all.iter().all(|m| l.check_mode(*m).is_ok())));
    }

    #[test]
    fn test_timer_keys_read_into_the_builder_timers() {
        let text = r#"
[pipeline.nightly]
cron = "0 3 * * *"
catch_up = "none"

[[pipeline.nightly.step]]
name = "cool"
delay = "2h"

[[pipeline.nightly.step]]
name = "monday"
wait_cron = "0 9 * * mon"
after = ["cool"]

[[pipeline.nightly.step]]
name = "send"
after = ["monday"]
"#;
        let built = Pipeline::new("nightly")
            .cron("0 3 * * *")
            .catch_up(CatchUp::None)
            .step(Step::delay("cool", Duration::from_secs(7200)))
            .step(Step::wait_cron("monday", "0 9 * * mon").after(["cool"]))
            .step(Step::new("send").after(["monday"]));
        assert_eq!(one(text), built);
        let p = one("[pipeline.p]\ncron = \"* * * * *\"\ncatch_up = \"one\"\n");
        assert_eq!(p.catch_up, CatchUp::One);
    }

    #[test]
    fn test_the_effect_key_reads_into_the_builder_effect() {
        let step = |keys: &str| one(&format!("[[pipeline.p.step]]\nname = \"s\"\n{keys}"));
        assert_eq!(
            step("effect = \"at_most_once\"\n"),
            Pipeline::new("p").step(Step::new("s").effect(Effect::AtMostOnce))
        );
        assert_eq!(
            step("effect = \"at_least_once\"\n"),
            Pipeline::new("p").step(Step::new("s"))
        );
        let e = err("[[pipeline.p.step]]\nname = \"s\"\neffect = \"once\"\n");
        assert!(e.contains("line 3") && e.contains("at_most_once"), "{e}");
        let e =
            err("[[pipeline.p.step]]\nname = \"s\"\ndelay = \"1s\"\neffect = \"at_most_once\"\n");
        assert!(e.contains("line 4") && e.contains("no effect"), "{e}");
        // At least once on a timer step says what a timer step does anyway.
        let p = step("delay = \"1s\"\neffect = \"at_least_once\"\n");
        assert_eq!(
            p,
            Pipeline::new("p").step(Step::delay("s", Duration::from_secs(1)))
        );
    }

    #[test]
    fn test_the_kind_key_reads_into_the_builder_built_in_steps() {
        let text = "[pipeline.p]\non = \"x\"\n\n[[pipeline.p.step]]\nname = \"build\"\n\n\
                    [[pipeline.p.step]]\nname = \"save\"\nkind = \"db_write\"\ninput = \"build\"\n";
        let built = Pipeline::new("p")
            .on("x")
            .step(Step::new("build"))
            .step(Step::db_write("save").input("build"));
        assert_eq!(one(text), built);
        let p = one("[[pipeline.p.step]]\nname = \"tell\"\nkind = \"notify\"\n");
        assert_eq!(p, Pipeline::new("p").step(Step::notify("tell")));
        let p = one("[[pipeline.p.step]]\nname = \"mail\"\nkind = \"email\"\n");
        assert_eq!(p, Pipeline::new("p").step(Step::email("mail")));
        for (keys, line, want) in [
            ("kind = \"sms\"\n", 3, "db_write"),
            ("run = \"h\"\nkind = \"db_write\"\n", 4, "runs no handler"),
            (
                "kind = \"db_write\"\ndelay = \"1s\"\n",
                3,
                "runs no handler",
            ),
        ] {
            let e = err(&format!("[[pipeline.p.step]]\nname = \"s\"\n{keys}"));
            assert!(
                e.contains(&format!("line {line}")) && e.contains(want),
                "{e}"
            );
        }
    }

    #[test]
    fn test_http_keys_read_into_the_builder_request() {
        use crate::Http;
        let text = "[[pipeline.p.step]]\nname = \"submit\"\nkind = \"http\"\nmethod = \"POST\"\n\
                    url = \"https://api.example.com/v1/orders\"\n\
                    headers = [\"Content-Type: application/json\", \"x-trace:  t1 \"]\n";
        let built = Pipeline::new("p").step(Step::http(
            "submit",
            Http::post("https://api.example.com/v1/orders")
                .header("Content-Type", "application/json")
                .header("x-trace", "t1"),
        ));
        assert_eq!(one(text), built);
        let p = one(
            "[[pipeline.p.step]]\nname = \"s\"\nkind = \"http\"\nmethod = \"DELETE\"\nurl = \"http://a.example/x\"\n",
        );
        assert_eq!(
            p,
            Pipeline::new("p").step(Step::http("s", Http::delete("http://a.example/x")))
        );
        for (keys, line, want) in [
            (
                "kind = \"http\"\nurl = \"https://a.example/\"\n",
                1,
                "\"method\" is required",
            ),
            (
                "kind = \"http\"\nmethod = \"GET\"\n",
                1,
                "\"url\" is required",
            ),
            (
                "kind = \"http\"\nmethod = \"HEAD\"\nurl = \"https://a.example/\"\n",
                4,
                "must be \"GET\"",
            ),
            (
                "kind = \"http\"\nmethod = \"GET\"\nurl = \"https://a.example/\"\nheaders = [\"no-colon\"]\n",
                6,
                "name: value",
            ),
            ("method = \"GET\"\n", 3, "only a kind = \"http\" step"),
            (
                "run = \"h\"\nurl = \"https://a.example/\"\n",
                4,
                "only a kind = \"http\" step",
            ),
            (
                "kind = \"email\"\nheaders = [\"a: b\"]\n",
                4,
                "only a kind = \"http\" step",
            ),
        ] {
            let e = err(&format!("[[pipeline.p.step]]\nname = \"s\"\n{keys}"));
            assert!(
                e.contains(&format!("line {line}")) && e.contains(want),
                "{keys:?}: {e}"
            );
        }
    }

    #[test]
    fn test_condition_keys_read_into_the_builder_conditions() {
        let step = |keys: &str| {
            let p = one(&format!("[[pipeline.p.step]]\nname = \"s\"\n{keys}"));
            p.steps[0].when.clone()
        };
        assert_eq!(
            step("when = \"is_premium\"\n"),
            Some(Condition::named("is_premium"))
        );
        assert_eq!(
            step("when_header = \"tier\"\n"),
            Some(Condition::header("tier").exists())
        );
        assert_eq!(
            step("when_header = \"tier\"\nequals = \"gold\"\n"),
            Some(Condition::header("tier").equals("gold"))
        );
        assert_eq!(
            step("not_equals = \"ok\"\nwhen_output = \"check\"\n"),
            Some(Condition::output("check").not_equals("ok"))
        );
        assert_eq!(step(""), None);
        for (keys, reason) in [
            ("when = \"a\"\nwhen_header = \"h\"\n", "one condition"),
            (
                "when_header = \"h\"\nwhen_output = \"o\"\n",
                "one condition",
            ),
            (
                "when_output = \"o\"\nequals = \"a\"\nnot_equals = \"b\"\n",
                "one test",
            ),
            ("equals = \"a\"\n", "needs when_header or when_output"),
            (
                "when = \"a\"\nequals = \"b\"\n",
                "needs when_header or when_output",
            ),
            ("when = 1\n", "must be a string"),
        ] {
            let e = err(&format!("[[pipeline.p.step]]\nname = \"s\"\n{keys}"));
            assert!(e.contains(reason), "{keys:?} gave {e:?}, not {reason:?}");
        }
    }

    #[test]
    fn test_the_limits_hold() {
        let big = format!("# {}\n", "x".repeat(FILE_MAX));
        assert!(err(&big).contains("the file is over its limit"));
        let mut many = String::from("[pipeline.p]\n");
        for i in 0..KEYS_MAX {
            many.push_str(&format!("[[pipeline.p.step]]\nname = \"s{i}\"\n"));
        }
        assert!(err(&many).contains("number of keys is over its limit of 4096"));
        let array = format!(
            "[pipeline.p]\non = [{}]\n",
            vec!["\"a\""; ARRAY_MAX + 1].join(",")
        );
        assert!(err(&array).contains("an array is over its limit of 256"));
        let long = format!("[pipeline.{}]\n", "k".repeat(NAME_MAX + 1));
        assert!(err(&long).contains("longer than 128 bytes"));
    }

    #[test]
    fn test_read_path_refuses_bad_utf8_with_its_position() {
        let dir = std::env::temp_dir().join(format!("events-io-file-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap_or_else(|e| panic!("{e}"));
        let path = dir.join("bad.toml");
        std::fs::write(&path, b"[pipeline.p]\non = \"ab\xff\"\n").unwrap_or_else(|e| panic!("{e}"));
        let e = read_path(&path).map(|_| ()).unwrap_err().to_string();
        assert_eq!(e, "line 2, column 9: the file is not valid UTF-8");
        let missing = read_path(&dir.join("missing.toml"))
            .map(|_| ())
            .unwrap_err();
        assert!(matches!(missing, FileError::Read { .. }));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_the_fuzz_check_accepts_its_seeds() {
        for seed in [
            LISTING,
            "",
            "[",
            "[[",
            "a=",
            "a=[",
            "a=\"\\U0010FFFF\"",
            "[pipeline.p]\non=-0\n",
            "[[pipeline.p.step]]\nname = \"s\"\neffect = \"at_most_once\"\n",
        ] {
            assert_eq!(fuzz_check(seed.as_bytes()), Ok(()), "{seed:?}");
        }
    }
}
