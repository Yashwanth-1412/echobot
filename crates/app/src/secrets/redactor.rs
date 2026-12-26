//! Scrubs secret material from logs, errors, audit records and transcripts.
//!
//! Two layers: exact matching of registered runtime secrets, and conservative
//! patterns for credential shapes (credential fields in headers, env files or
//! JSON, `Bearer` tokens, well-known key prefixes and JWTs).
//!
//! All matches are found on the original input and overlapping ones merged, so
//! no secret's tail survives because another match covered its start. Matching
//! is byte-based and linear in the input, so partial or invalid UTF-8 is safe.
//! [`SecretRedactor::redact`] expects complete messages: a secret split across
//! two separately redacted chunks is not detected. [`RedactionStream`] redacts
//! text that arrives in fragments. Each matcher also reports whether more input
//! could change its result, so the stream and whole-message redaction share one
//! definition of every credential shape.

use super::{REDACTED, SecretValue};
use serde_json::{Map, Value};
use std::fmt;
use std::ops::Range;
use std::sync::{PoisonError, RwLock};
use zeroize::Zeroizing;

const MIN_REGISTERED_BYTES: usize = 4;
const MIN_TOKEN_BYTES: usize = 8;
/// Released bytes a [`RedactionStream`] keeps behind its cut: far more than any
/// lookbehind needs, and enough to hide the rest of a secret registered after
/// part of it was released.
const HISTORY_BYTES: usize = 256;
/// Largest unresolved span retained before failing closed instead of buffering
/// without bound. Must exceed the escaped form of a maximum-size registered
/// secret.
const MAX_HELD_BYTES: usize = 32 * 1024;

/// Credential field names as `(head, tail)`, matched ignoring case with an
/// optional `_` or `-` between the two.
const CREDENTIAL_FIELDS: [(&str, &str); 10] = [
    ("access", "token"),
    ("api", "key"),
    ("auth", "token"),
    ("authorization", ""),
    ("client", "secret"),
    ("id", "token"),
    ("passphrase", ""),
    ("password", ""),
    ("refresh", "token"),
    ("secret", "key"),
];

const AUTH_SCHEMES: [&str; 4] = ["apikey", "basic", "bearer", "token"];

const KEY_PREFIXES: [&str; 9] = [
    "AIza",
    "gho_",
    "ghp_",
    "ghs_",
    "github_pat_",
    "gsk_",
    "sk-",
    "xoxb-",
    "xoxp-",
];

/// A registered secret with its Knuth-Morris-Pratt failure table.
struct Needle {
    bytes: Zeroizing<Vec<u8>>,
    failure: Zeroizing<Vec<usize>>,
}

impl Needle {
    fn new(bytes: &[u8]) -> Self {
        let mut failure = Zeroizing::new(vec![0; bytes.len()]);
        let mut matched = 0;
        for (index, &byte) in bytes.iter().enumerate().skip(1) {
            while matched > 0 && byte != bytes[matched] {
                matched = failure[matched - 1];
            }
            if byte == bytes[matched] {
                matched += 1;
            }
            failure[index] = matched;
        }
        Self {
            bytes: Zeroizing::new(bytes.to_vec()),
            failure,
        }
    }

    /// Reports every occurrence, including overlapping ones, and returns how
    /// many trailing bytes could still begin another.
    fn find_all(&self, haystack: &[u8], spans: &mut Vec<Range<usize>>) -> usize {
        let mut matched = 0;
        for (index, &byte) in haystack.iter().enumerate() {
            while matched > 0 && byte != self.bytes[matched] {
                matched = self.failure[matched - 1];
            }
            if byte == self.bytes[matched] {
                matched += 1;
            }
            if matched == self.bytes.len() {
                let span = index + 1 - matched..index + 1;
                if !inside_placeholder(haystack, &span) {
                    push_span(spans, span);
                }
                matched = self.failure[matched - 1];
            }
        }
        matched
    }
}

/// Removes registered secrets and credential-shaped strings from text.
#[derive(Default)]
pub struct SecretRedactor {
    needles: RwLock<Vec<Needle>>,
}

impl fmt::Debug for SecretRedactor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecretRedactor").finish_non_exhaustive()
    }
}

impl SecretRedactor {
    /// A redactor with pattern rules only.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a secret for exact matching, along with its trimmed and
    /// JSON-escaped forms. Returns `false` for secrets with fewer than four
    /// non-blank bytes, which would redact ordinary text.
    pub fn register(&self, secret: &SecretValue) -> bool {
        let raw = secret.expose_secret();
        let trimmed = raw.trim();
        if trimmed.len() < MIN_REGISTERED_BYTES {
            return false;
        }
        for form in [raw, trimmed] {
            self.add(form.as_bytes());
            if let Ok(quoted) = serde_json::to_string(form).map(Zeroizing::new) {
                self.add(&quoted.as_bytes()[1..quoted.len() - 1]);
            }
        }
        true
    }

    fn add(&self, bytes: &[u8]) {
        let mut needles = self.needles.write().unwrap_or_else(PoisonError::into_inner);
        if needles
            .iter()
            .all(|needle| needle.bytes.as_slice() != bytes)
        {
            needles.push(Needle::new(bytes));
        }
    }

    /// Returns `input` with every secret replaced by `[REDACTED]`.
    #[must_use]
    pub fn redact(&self, input: &str) -> String {
        String::from_utf8(self.redact_bytes(input.as_bytes()))
            .unwrap_or_else(|error| String::from_utf8_lossy(error.as_bytes()).into_owned())
    }

    /// Byte form of [`SecretRedactor::redact`] for buffers that may hold partial
    /// or invalid UTF-8.
    #[must_use]
    pub fn redact_bytes(&self, input: &[u8]) -> Vec<u8> {
        splice(input, &self.scan(input, 0).spans)
    }

    /// Finds every registered secret, and every credential shape starting at or
    /// after `from`; earlier bytes are lookbehind for the shapes.
    fn scan(&self, input: &[u8], from: usize) -> Findings {
        let mut findings = Findings {
            spans: Vec::new(),
            extents: Vec::new(),
            open: input.len(),
            longest_secret: 0,
        };
        for needle in self
            .needles
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
        {
            let partial = needle.find_all(input, &mut findings.spans);
            findings.open = findings.open.min(input.len() - partial);
            findings.longest_secret = findings.longest_secret.max(needle.bytes.len());
        }
        let placeholder = REDACTED.as_bytes();
        if let Some(partial) = (1..placeholder.len())
            .rev()
            .find(|&length| input[from..].ends_with(&placeholder[..length]))
        {
            findings.open = findings.open.min(input.len() - partial);
        }
        let registered = union(std::mem::take(&mut findings.spans));
        findings.spans.clone_from(&registered);
        findings.extents.clone_from(&registered);
        find_field_values(input, from, &registered, &mut findings);
        let redacted = union(std::mem::take(&mut findings.spans));
        findings.spans.clone_from(&redacted);
        find_bearer_tokens(input, from, &redacted, &mut findings);
        find_prefixed_keys(input, from, &redacted, &mut findings);
        findings.spans = union(std::mem::take(&mut findings.spans));
        findings.extents = union(std::mem::take(&mut findings.extents));
        findings
    }

    /// Redacts a JSON document in place. Values of credential-named keys are
    /// replaced outright; all other strings, including keys, are scanned.
    pub fn redact_json(&self, value: &mut Value) {
        match value {
            Value::String(text) => *text = self.redact(text),
            Value::Array(items) => items.iter_mut().for_each(|item| self.redact_json(item)),
            Value::Object(fields) => self.redact_fields(fields),
            Value::Null | Value::Bool(_) | Value::Number(_) => {}
        }
    }

    fn redact_fields(&self, fields: &mut Map<String, Value>) {
        for (name, mut value) in std::mem::take(fields) {
            if is_credential_name(&name) && !value.is_null() {
                value = Value::String(REDACTED.to_owned());
            } else {
                self.redact_json(&mut value);
            }
            let redacted = self.redact(&name);
            let mut unique = redacted.clone();
            let mut copy = 1;
            while fields.contains_key(&unique) {
                copy += 1;
                unique = format!("{redacted}#{copy}");
            }
            fields.insert(unique, value);
        }
    }
}

/// Error returned by [`RedactionStream`] when input cannot be settled within
/// its bounded holdback window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RedactionError {
    /// An unresolved credential-shaped span exceeded the holdback bound.
    HoldbackLimitExceeded,
}

impl fmt::Display for RedactionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::HoldbackLimitExceeded => f.write_str("redaction holdback limit exceeded"),
        }
    }
}

impl std::error::Error for RedactionError {}

/// Redacts text arriving in fragments, releasing only what no later fragment
/// can change, so the concatenated releases equal [`SecretRedactor::redact`] of
/// the concatenated fragments. Only unsettled text and a bounded history are
/// retained; unresolved holdback past the bound fails closed.
#[derive(Default)]
pub struct RedactionStream {
    /// Released history followed by the text still needed to find matches.
    buffer: Zeroizing<String>,
    /// Where credential shapes start being scanned; the bytes before it are
    /// lookbehind for them.
    scan_from: usize,
    released: usize,
    /// Whether the released output ends inside a redaction.
    redacting: bool,
}

impl fmt::Debug for RedactionStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RedactionStream").finish_non_exhaustive()
    }
}

impl RedactionStream {
    /// Adds a fragment without releasing it.
    pub fn push(&mut self, fragment: &str) {
        self.buffer.push_str(fragment);
    }

    /// Returns the redacted text that has settled since the last release.
    ///
    /// # Errors
    ///
    /// Returns [`RedactionError::HoldbackLimitExceeded`] when an unresolved
    /// span cannot be bounded safely.
    pub fn release(&mut self, redactor: &SecretRedactor) -> Result<String, RedactionError> {
        self.advance(redactor, false)
    }

    /// Returns all held text, redacted, for when the stream ends.
    ///
    /// # Errors
    ///
    /// Returns [`RedactionError::HoldbackLimitExceeded`] when an unresolved
    /// span could not be bounded safely.
    pub fn finish(&mut self, redactor: &SecretRedactor) -> Result<String, RedactionError> {
        self.advance(redactor, true)
    }

    /// Bytes currently held in memory.
    #[must_use]
    pub fn buffered_len(&self) -> usize {
        self.buffer.len()
    }

    fn advance(
        &mut self,
        redactor: &SecretRedactor,
        ended: bool,
    ) -> Result<String, RedactionError> {
        let findings = redactor.scan(self.buffer.as_bytes(), self.scan_from);
        let mut to = if ended {
            self.buffer.len()
        } else {
            findings.open.max(self.released)
        };
        while !self.buffer.is_char_boundary(to) {
            to -= 1;
        }
        if !ended && self.buffer.len().saturating_sub(to) > MAX_HELD_BYTES {
            return Err(RedactionError::HoldbackLimitExceeded);
        }
        let output = self.render(&findings.spans, to);
        let limit = findings.open.min(self.released);
        self.compact(&findings, limit);
        Ok(output)
    }

    /// Redacts `released..to` from spans found on the whole buffer, so output
    /// is never cut out of an already redacted string.
    fn render(&mut self, spans: &[Range<usize>], to: usize) -> String {
        if to <= self.released {
            return String::new();
        }
        let input = self.buffer.as_bytes();
        let mut output = Vec::new();
        let mut at = self.released;
        for span in spans
            .iter()
            .filter(|span| span.end > self.released && span.start < to)
        {
            if span.start >= at {
                output.extend_from_slice(&input[at..span.start]);
                output.extend_from_slice(REDACTED.as_bytes());
            } else if !self.redacting {
                output.extend_from_slice(REDACTED.as_bytes());
            }
            at = span.end.min(to);
        }
        output.extend_from_slice(&input[at..to]);
        self.redacting = spans.iter().any(|span| span.start < to && span.end >= to);
        self.released = to;
        String::from_utf8_lossy(&output).into_owned()
    }

    /// Forgets released text before `limit` that no match depends on.
    fn compact(&mut self, findings: &Findings, limit: usize) {
        let cut = findings
            .extents
            .iter()
            .find(|extent| extent.start < limit && limit <= extent.end)
            .map_or(limit, |extent| extent.start);
        if cut <= self.scan_from || !self.buffer.is_char_boundary(cut) {
            return;
        }
        let mut keep = cut.saturating_sub(findings.longest_secret.max(HISTORY_BYTES));
        while !self.buffer.is_char_boundary(keep) {
            keep -= 1;
        }
        self.buffer.drain(..keep);
        self.scan_from = cut - keep;
        self.released -= keep;
    }
}

fn is_credential_name(name: &str) -> bool {
    let normalized: String = name
        .chars()
        .filter(|character| !matches!(character, '_' | '-'))
        .map(|character| character.to_ascii_lowercase())
        .collect();
    CREDENTIAL_FIELDS.iter().any(|(head, tail)| {
        normalized
            .strip_suffix(tail)
            .is_some_and(|rest| rest.ends_with(head))
    })
}

/// Adds a span, coalescing with the previous one when they touch.
fn push_span(spans: &mut Vec<Range<usize>>, span: Range<usize>) {
    match spans.last_mut() {
        Some(last) if span.start <= last.end && last.start <= span.end => {
            last.start = last.start.min(span.start);
            last.end = last.end.max(span.end);
        }
        _ => spans.push(span),
    }
}

/// Keeps redaction idempotent when a registered secret is part of the placeholder.
fn inside_placeholder(input: &[u8], span: &Range<usize>) -> bool {
    let placeholder = REDACTED.as_bytes();
    span.len() <= placeholder.len()
        && (span.end.saturating_sub(placeholder.len())..=span.start)
            .any(|start| input[start..].starts_with(placeholder))
}

/// Sorted, disjoint union of `spans`, merging those that touch.
fn union(mut spans: Vec<Range<usize>>) -> Vec<Range<usize>> {
    spans.sort_unstable_by_key(|span| span.start);
    let mut merged = Vec::with_capacity(spans.len());
    for span in spans {
        push_span(&mut merged, span);
    }
    merged
}

fn splice(input: &[u8], spans: &[Range<usize>]) -> Vec<u8> {
    let mut output = Vec::with_capacity(input.len());
    let mut copied = 0;
    for span in spans {
        output.extend_from_slice(&input[copied..span.start]);
        output.extend_from_slice(REDACTED.as_bytes());
        copied = span.end;
    }
    output.extend_from_slice(&input[copied..]);
    output
}

fn skip_while(input: &[u8], mut at: usize, accept: impl Fn(u8) -> bool) -> usize {
    while input.get(at).is_some_and(|&byte| accept(byte)) {
        at += 1;
    }
    at
}

fn is_blank(byte: u8) -> bool {
    byte == b' ' || byte == b'\t'
}

fn is_token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')
}

fn is_bearer_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'~' | b'+' | b'/' | b'=' | b'-')
}

fn ends_value(byte: u8) -> bool {
    byte.is_ascii_whitespace()
        || matches!(
            byte,
            b'"' | b'\''
                | b'`'
                | b'\\'
                | b','
                | b';'
                | b'&'
                | b'|'
                | b'}'
                | b']'
                | b')'
                | b'<'
                | b'>'
        )
}

fn starts_with_ignore_case(input: &[u8], prefix: &str) -> bool {
    input
        .get(..prefix.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(prefix.as_bytes()))
}

/// The span of a sorted, disjoint list that contains `index`.
fn span_at(spans: &[Range<usize>], index: usize) -> Option<&Range<usize>> {
    spans
        .get(spans.partition_point(|span| span.end <= index))
        .filter(|span| span.start <= index)
}

fn is_alphanumeric(byte: u8) -> bool {
    byte.is_ascii_alphanumeric()
}

/// Whether the byte before `at` continues a word. A byte that is being redacted
/// does not, and neither do escapes such as `\n`, `\u003d`, `%3D` or an ANSI
/// colour code, although they end in an alphanumeric.
fn continues_word(
    input: &[u8],
    redacted: &[Range<usize>],
    at: usize,
    is_word: fn(u8) -> bool,
) -> bool {
    if at > 0 && span_at(redacted, at - 1).is_some() {
        return false;
    }
    match &input[..at] {
        [.., b'\\', b'n' | b'r' | b't'] => false,
        [.., b'\\', b'u', a, b, c, d]
            if [a, b, c, d].iter().all(|digit| digit.is_ascii_hexdigit()) =>
        {
            false
        }
        [.., b'%', a, b] if a.is_ascii_hexdigit() && b.is_ascii_hexdigit() => false,
        [head @ .., b'm'] if ends_with_ansi_introducer(head) => false,
        [.., last] => is_word(*last),
        [] => false,
    }
}

fn ends_with_ansi_introducer(head: &[u8]) -> bool {
    let parameters = head
        .iter()
        .rev()
        .take_while(|&&byte| byte.is_ascii_digit() || byte == b';')
        .count();
    head[..head.len() - parameters].ends_with(b"[")
}

/// Skips whitespace, including the escaped newlines and tabs of serialized text.
fn skip_layout(input: &[u8], mut at: usize) -> usize {
    loop {
        match (input.get(at), input.get(at + 1)) {
            (Some(byte), _) if byte.is_ascii_whitespace() => at += 1,
            (Some(b'\\'), Some(b'n' | b'r' | b't')) => at += 2,
            _ => return at,
        }
    }
}

/// Length of a credential field name starting `input`, and whether it is an
/// authorization header.
fn field_name(input: &[u8]) -> Option<(usize, bool)> {
    let first = input.first()?.to_ascii_lowercase();
    CREDENTIAL_FIELDS
        .iter()
        .filter(|(head, _)| head.as_bytes()[0] == first)
        .find_map(|&(head, tail)| {
            if !starts_with_ignore_case(input, head) {
                return None;
            }
            let mut length = head.len();
            if !tail.is_empty() {
                if matches!(input.get(length), Some(b'_' | b'-')) {
                    length += 1;
                }
                if !starts_with_ignore_case(&input[length..], tail) {
                    return None;
                }
                length += tail.len();
            }
            Some((length, head == "authorization"))
        })
}

/// Whether more bytes could turn `input` into a credential field name.
fn is_partial_field_name(input: &[u8]) -> bool {
    CREDENTIAL_FIELDS.iter().any(|&(head, tail)| {
        is_partial_ignore_case(input, head)
            || (!tail.is_empty() && starts_with_ignore_case(input, head) && {
                let rest = &input[head.len()..];
                let rest = match rest {
                    [b'_' | b'-', more @ ..] => more,
                    _ => rest,
                };
                rest.len() < tail.len() && tail.as_bytes()[..rest.len()].eq_ignore_ascii_case(rest)
            })
    })
}

/// Whether `input` is a non-empty, unfinished start of `word`, ignoring case.
fn is_partial_ignore_case(input: &[u8], word: &str) -> bool {
    input.len() < word.len() && word.as_bytes()[..input.len()].eq_ignore_ascii_case(input)
}

/// Values assigned to credential fields, such as `Authorization: Bearer x`,
/// `OPENAI_API_KEY=x`, `"authToken":"x"`, escaped JSON and `Some("x")`.
fn find_field_values(
    input: &[u8],
    from: usize,
    redacted: &[Range<usize>],
    findings: &mut Findings,
) {
    let mut at = from;
    while at < input.len() {
        let found = match field_name(&input[at..]) {
            Some((length, header)) => assigned_value(input, redacted, at + length, header),
            None => Match {
                span: None,
                open: is_partial_field_name(&input[at..]),
            },
        };
        at = findings.record(at, found);
    }
}

/// Finds where a value ends. Text already being redacted is opaque, so a
/// delimiter inside a registered secret never cuts a value short.
fn value_end(
    input: &[u8],
    redacted: &[Range<usize>],
    mut at: usize,
    accept: impl Fn(u8) -> bool,
) -> usize {
    loop {
        if let Some(span) = span_at(redacted, at) {
            at = span.end;
        } else if input[at..].starts_with(REDACTED.as_bytes()) {
            at += REDACTED.len();
        } else if input.get(at).is_some_and(|&byte| accept(byte)) {
            at += 1;
        } else {
            return at;
        }
    }
}

#[derive(Clone, Copy)]
enum Quote {
    Double,
    Single,
    Escaped,
}

impl Quote {
    fn at(input: &[u8], at: usize) -> Option<Self> {
        match (input.get(at), input.get(at + 1)) {
            (Some(b'\\'), Some(b'"')) => Some(Self::Escaped),
            (Some(b'"'), _) => Some(Self::Double),
            (Some(b'\''), _) => Some(Self::Single),
            _ => None,
        }
    }

    fn width(self) -> usize {
        match self {
            Self::Escaped => 2,
            Self::Double | Self::Single => 1,
        }
    }

    /// Index of the closing quote, or the end of a truncated input.
    fn closing(self, input: &[u8], redacted: &[Range<usize>], mut at: usize) -> usize {
        while at < input.len() {
            if let Some(span) = span_at(redacted, at) {
                at = span.end;
                continue;
            }
            match (self, input[at], input.get(at + 1)) {
                (Self::Escaped, b'\\', Some(b'"'))
                | (Self::Double, b'"', _)
                | (Self::Single, b'\'', _) => return at,
                (_, b'\\', Some(_)) => at += 2,
                _ => at += 1,
            }
        }
        input.len()
    }
}

fn skip_scheme(input: &[u8], at: usize) -> usize {
    AUTH_SCHEMES
        .iter()
        .find_map(|scheme| {
            let after = at + scheme.len();
            let matches = starts_with_ignore_case(&input[at..], scheme)
                && input.get(after).is_some_and(|&byte| is_blank(byte));
            matches.then(|| skip_while(input, after, is_blank))
        })
        .unwrap_or(at)
}

/// What matching one credential shape at one position concluded.
#[derive(Default)]
struct Match {
    /// Bytes to redact in the input as it stands.
    span: Option<Range<usize>>,
    /// Whether more input could change this.
    open: bool,
}

impl Match {
    const UNDECIDED: Self = Self {
        span: None,
        open: true,
    };
}

/// Everything one redaction pass learned about its input.
struct Findings {
    /// Disjoint, sorted spans to redact.
    spans: Vec<Range<usize>>,
    /// Disjoint, sorted ranges from where a match begins, such as a field name,
    /// to the end of its span. Cutting the input inside one changes the result.
    extents: Vec<Range<usize>>,
    /// Earliest position whose redaction later input could still change.
    open: usize,
    longest_secret: usize,
}

impl Findings {
    /// Records a match beginning at `at` and returns where to scan next.
    fn record(&mut self, at: usize, found: Match) -> usize {
        if found.open {
            self.open = self.open.min(at);
        }
        let Some(span) = found.span else {
            return at + 1;
        };
        let end = span.end;
        self.extents.push(at..end);
        push_span(&mut self.spans, span);
        end
    }
}

/// The value following a field name, if a `:` or `=` assigns one.
fn assigned_value(input: &[u8], redacted: &[Range<usize>], mut at: usize, header: bool) -> Match {
    let lone_backslash = |at: usize| input.get(at..) == Some(b"\\".as_slice());
    if lone_backslash(at) {
        return Match::UNDECIDED;
    }
    at += Quote::at(input, at).map_or(0, Quote::width);
    at = skip_while(input, at, is_blank);
    match input.get(at) {
        Some(b':' | b'=') => at += 1,
        Some(_) => return Match::default(),
        None => return Match::UNDECIDED,
    }
    if input.get(at) == Some(&b'>') {
        at += 1;
    }
    let laid_out = skip_layout(input, at);
    let mut open = laid_out == input.len() || lone_backslash(laid_out);
    at = match Quote::at(input, laid_out) {
        Some(_) => laid_out,
        None => skip_while(input, at, is_blank),
    };
    if input[at..].starts_with(b"Some(") {
        at += b"Some(".len();
    }
    let quote = Quote::at(input, at);
    open |= lone_backslash(at);
    at += quote.map_or(0, Quote::width);
    let mut start = skip_scheme(input, at);
    let has_scheme = start != at;
    while input[start..].starts_with(REDACTED.as_bytes()) {
        start += REDACTED.len();
    }
    let end = match quote {
        Some(quote) => quote.closing(input, redacted, start),
        None if header && !has_scheme => value_end(input, redacted, start, |byte| {
            !matches!(byte, b'\r' | b'\n' | b'"' | b'\'')
        }),
        None => value_end(input, redacted, start, |byte| !ends_value(byte)),
    };
    Match {
        span: (end > start && !matches!(&input[start..end], b"null" | b"None"))
            .then_some(start..end),
        open: open || end == input.len(),
    }
}

fn bearer_token(input: &[u8], redacted: &[Range<usize>], at: usize) -> Match {
    let rest = &input[at..];
    let named = starts_with_ignore_case(rest, "bearer");
    if (!named && !is_partial_ignore_case(rest, "bearer"))
        || continues_word(input, redacted, at, is_alphanumeric)
    {
        return Match::default();
    }
    if !named {
        return Match::UNDECIDED;
    }
    let after = at + "bearer".len();
    let start = skip_while(input, after, is_blank);
    if start == after {
        return Match {
            span: None,
            open: after == input.len(),
        };
    }
    let end = skip_while(input, start, is_bearer_byte);
    Match {
        span: (end - start >= MIN_TOKEN_BYTES).then_some(start..end),
        open: end == input.len(),
    }
}

fn find_bearer_tokens(
    input: &[u8],
    from: usize,
    redacted: &[Range<usize>],
    findings: &mut Findings,
) {
    let mut at = from;
    while at < input.len() {
        at = findings.record(at, bearer_token(input, redacted, at));
    }
}

fn prefixed_key(input: &[u8], redacted: &[Range<usize>], at: usize) -> Match {
    let rest = &input[at..];
    let prefix = KEY_PREFIXES
        .iter()
        .find(|prefix| rest.starts_with(prefix.as_bytes()));
    let partial = KEY_PREFIXES
        .iter()
        .any(|prefix| rest.len() < prefix.len() && prefix.as_bytes().starts_with(rest));
    if (prefix.is_none() && !partial) || continues_word(input, redacted, at, is_alphanumeric) {
        return Match::default();
    }
    let Some(prefix) = prefix else {
        return Match::UNDECIDED;
    };
    let end = skip_while(input, at + prefix.len(), is_token_byte);
    Match {
        span: (end - at - prefix.len() >= MIN_TOKEN_BYTES).then_some(at..end),
        open: end == input.len(),
    }
}

fn jwt(input: &[u8], redacted: &[Range<usize>], at: usize) -> Match {
    let rest = &input[at..];
    let marked = rest.starts_with(b"eyJ");
    if (!marked && !b"eyJ".starts_with(rest)) || continues_word(input, redacted, at, is_token_byte)
    {
        return Match::default();
    }
    if !marked {
        return Match::UNDECIDED;
    }
    let header = skip_while(input, at, is_token_byte);
    match input.get(header) {
        Some(b'.') => {}
        Some(_) => return Match::default(),
        None => return Match::UNDECIDED,
    }
    let payload = skip_while(input, header + 1, is_token_byte);
    match input.get(payload) {
        Some(b'.') if payload - header > 4 => {}
        Some(_) => return Match::default(),
        None => return Match::UNDECIDED,
    }
    let end = skip_while(input, payload + 1, is_token_byte);
    Match {
        span: Some(at..end),
        open: end == input.len(),
    }
}

fn find_prefixed_keys(
    input: &[u8],
    from: usize,
    redacted: &[Range<usize>],
    findings: &mut Findings,
) {
    let mut at = from;
    while at < input.len() {
        let mut found = prefixed_key(input, redacted, at);
        if found.span.is_none() {
            let token = jwt(input, redacted, at);
            found = Match {
                span: token.span,
                open: found.open || token.open,
            };
        }
        at = findings.record(at, found);
    }
}
