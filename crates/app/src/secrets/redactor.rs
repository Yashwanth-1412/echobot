//! Scrubs secret material from logs, errors, audit records and transcripts.
//!
//! Two layers: exact matching of registered runtime secrets, and conservative
//! patterns for credential shapes (credential fields in headers, env files or
//! JSON, `Bearer` tokens, well-known key prefixes and JWTs).
//!
//! All matches are found on the original input and overlapping ones merged, so
//! no secret's tail survives because another match covered its start. Matching
//! is byte-based and linear in the input, so partial or invalid UTF-8 is safe.
//! Apply it to complete messages: a secret split across two separately redacted
//! chunks is not detected.

use super::{REDACTED, SecretValue};
use serde_json::{Map, Value};
use std::fmt;
use std::ops::Range;
use std::sync::{PoisonError, RwLock};
use zeroize::Zeroizing;

const MIN_REGISTERED_BYTES: usize = 4;
const MIN_TOKEN_BYTES: usize = 8;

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

    /// Reports every occurrence, including overlapping ones.
    fn find_all(&self, haystack: &[u8], spans: &mut Vec<Range<usize>>) {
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
        let mut spans = Vec::new();
        for needle in self
            .needles
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
        {
            needle.find_all(input, &mut spans);
        }
        let registered = union(spans);
        let mut spans = registered.clone();
        find_field_values(input, &registered, &mut spans);
        let redacted = union(spans);
        let mut spans = redacted.clone();
        find_bearer_tokens(input, &redacted, &mut spans);
        find_prefixed_keys(input, &redacted, &mut spans);
        splice(input, &union(spans))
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

/// Values assigned to credential fields, such as `Authorization: Bearer x`,
/// `OPENAI_API_KEY=x`, `"authToken":"x"`, escaped JSON and `Some("x")`.
fn find_field_values(input: &[u8], redacted: &[Range<usize>], spans: &mut Vec<Range<usize>>) {
    let mut at = 0;
    while at < input.len() {
        let value = field_name(&input[at..])
            .and_then(|(length, header)| assigned_value(input, redacted, at + length, header));
        match value {
            Some(value) => {
                at = value.end;
                push_span(spans, value);
            }
            None => at += 1,
        }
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

/// The value following a field name, if a `:` or `=` assigns one.
fn assigned_value(
    input: &[u8],
    redacted: &[Range<usize>],
    mut at: usize,
    header: bool,
) -> Option<Range<usize>> {
    at += Quote::at(input, at).map_or(0, Quote::width);
    at = skip_while(input, at, is_blank);
    if !matches!(input.get(at), Some(b':' | b'=')) {
        return None;
    }
    at += 1;
    if input.get(at) == Some(&b'>') {
        at += 1;
    }
    let laid_out = skip_layout(input, at);
    at = match Quote::at(input, laid_out) {
        Some(_) => laid_out,
        None => skip_while(input, at, is_blank),
    };
    if input[at..].starts_with(b"Some(") {
        at += b"Some(".len();
    }
    let quote = Quote::at(input, at);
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
    (end > start && !matches!(&input[start..end], b"null" | b"None")).then_some(start..end)
}

fn find_bearer_tokens(input: &[u8], redacted: &[Range<usize>], spans: &mut Vec<Range<usize>>) {
    let mut at = 0;
    while at < input.len() {
        if !starts_with_ignore_case(&input[at..], "bearer")
            || continues_word(input, redacted, at, is_alphanumeric)
        {
            at += 1;
            continue;
        }
        let after = at + "bearer".len();
        let start = skip_while(input, after, is_blank);
        at = after;
        if start > after {
            let end = skip_while(input, start, is_bearer_byte);
            if end - start >= MIN_TOKEN_BYTES {
                push_span(spans, start..end);
                at = end;
            }
        }
    }
}

fn prefixed_key_end(input: &[u8], redacted: &[Range<usize>], at: usize) -> Option<usize> {
    let prefix = KEY_PREFIXES
        .iter()
        .find(|prefix| input[at..].starts_with(prefix.as_bytes()))?;
    if continues_word(input, redacted, at, is_alphanumeric) {
        return None;
    }
    let start = at + prefix.len();
    let end = skip_while(input, start, is_token_byte);
    (end - start >= MIN_TOKEN_BYTES).then_some(end)
}

fn jwt_end(input: &[u8], redacted: &[Range<usize>], at: usize) -> Option<usize> {
    if !input[at..].starts_with(b"eyJ") || continues_word(input, redacted, at, is_token_byte) {
        return None;
    }
    let header = skip_while(input, at, is_token_byte);
    if input.get(header) != Some(&b'.') {
        return None;
    }
    let payload = skip_while(input, header + 1, is_token_byte);
    if input.get(payload) != Some(&b'.') || payload - header <= 4 {
        return None;
    }
    Some(skip_while(input, payload + 1, is_token_byte))
}

fn find_prefixed_keys(input: &[u8], redacted: &[Range<usize>], spans: &mut Vec<Range<usize>>) {
    let mut at = 0;
    while at < input.len() {
        match prefixed_key_end(input, redacted, at).or_else(|| jwt_end(input, redacted, at)) {
            Some(end) => {
                push_span(spans, at..end);
                at = end;
            }
            None => at += 1,
        }
    }
}
