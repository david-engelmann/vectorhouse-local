//! Metadata filter AST, SQL-like `filter_string` parser, Databricks `filters_json` parser, and evaluator.

use std::cmp::Ordering;

use serde_json::{Map, Value};

use crate::error::IndexError;

const MAX_TOKENS: usize = 4096;
const MAX_DEPTH: usize = 64;
const MAX_FILTER_BYTES: usize = 64 * 1024;

/// Typed scalar value used in metadata filter comparisons.
#[derive(Debug, Clone, PartialEq)]
pub enum FilterValue {
    /// SQL `NULL` / JSON `null`.
    Null,
    /// Boolean value.
    Bool(bool),
    /// 64-bit signed integer value.
    Int(i64),
    /// 64-bit floating-point value.
    Float(f64),
    /// UTF-8 string value.
    String(String),
}

impl FilterValue {
    fn from_json(value: &Value) -> Result<Self, IndexError> {
        match value {
            Value::Null => Ok(Self::Null),
            Value::Bool(b) => Ok(Self::Bool(*b)),
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(Self::Int(i))
                } else if let Some(f) = n.as_f64() {
                    if f.is_finite() {
                        Ok(Self::Float(f))
                    } else {
                        Err(IndexError::InvalidFilter(
                            "filter number must be finite".into(),
                        ))
                    }
                } else {
                    Err(IndexError::InvalidFilter(
                        "unsupported numeric literal".into(),
                    ))
                }
            }
            Value::String(s) => Ok(Self::String(s.clone())),
            _ => Err(IndexError::InvalidFilter(
                "filter scalar cannot be an object or nested array".into(),
            )),
        }
    }
}

/// Comparison operator for a single metadata column predicate.
#[derive(Debug, Clone, PartialEq)]
pub enum ComparisonOp {
    /// Equal (`=`).
    Eq(FilterValue),
    /// Not equal (`!=` or `<>`).
    Ne(FilterValue),
    /// Less than (`<`).
    Lt(FilterValue),
    /// Less than or equal (`<=`).
    Le(FilterValue),
    /// Greater than (`>`).
    Gt(FilterValue),
    /// Greater than or equal (`>=`).
    Ge(FilterValue),
    /// Membership (`IN (...)`).
    In(Vec<FilterValue>),
    /// Negated membership (`NOT IN (...)`).
    NotIn(Vec<FilterValue>),
    /// SQL wildcard match (`LIKE`).
    Like(String),
    /// Null check (`IS NULL`).
    IsNull,
    /// Non-null check (`IS NOT NULL`).
    IsNotNull,
}

/// Parsed boolean filter expression evaluated against a document's metadata map.
#[derive(Debug, Clone, PartialEq)]
pub enum FilterExpr {
    /// Column predicate.
    Compare {
        /// Metadata column name.
        column: String,
        /// Comparison operator and operand(s).
        op: ComparisonOp,
    },
    /// Logical conjunction (`AND`).
    And(Vec<FilterExpr>),
    /// Logical disjunction (`OR`).
    Or(Vec<FilterExpr>),
    /// Logical negation (`NOT`).
    Not(Box<FilterExpr>),
}

impl FilterExpr {
    /// Parses a SQL-like Databricks `filter_string` (e.g. `category = 'docs' AND year >= 2024`).
    pub fn parse_sql(input: &str) -> Result<Self, IndexError> {
        if input.len() > MAX_FILTER_BYTES {
            return Err(IndexError::InvalidFilter(format!(
                "filter exceeds maximum length of {MAX_FILTER_BYTES} bytes"
            )));
        }
        let tokens = tokenize(input)?;
        if tokens.is_empty() {
            return Err(IndexError::InvalidFilter("filter string is empty".into()));
        }
        let mut parser = Parser {
            tokens,
            pos: 0,
            depth: 0,
        };
        let expr = parser.parse_or()?;
        if parser.pos < parser.tokens.len() {
            return Err(IndexError::InvalidFilter(format!(
                "unexpected token at position {}",
                parser.pos
            )));
        }
        Ok(expr)
    }

    /// Parses Databricks `filters_json` (a JSON-encoded object mapping `"col [op]"` to value or list).
    pub fn parse_json(filters_json: &str) -> Result<Self, IndexError> {
        if filters_json.len() > MAX_FILTER_BYTES {
            return Err(IndexError::InvalidFilter(format!(
                "filters_json exceeds maximum length of {MAX_FILTER_BYTES} bytes"
            )));
        }
        let value: Value = serde_json::from_str(filters_json)
            .map_err(|e| IndexError::InvalidFilter(format!("invalid filters_json: {e}")))?;
        let obj = value.as_object().ok_or_else(|| {
            IndexError::InvalidFilter("filters_json must encode a JSON object".into())
        })?;
        if obj.is_empty() {
            return Err(IndexError::InvalidFilter(
                "filters_json object cannot be empty".into(),
            ));
        }

        let mut clauses = Vec::with_capacity(obj.len());
        for (raw_key, raw_val) in obj {
            let trimmed = raw_key.trim();
            if trimmed.is_empty() {
                return Err(IndexError::InvalidFilter(
                    "filters_json key cannot be empty".into(),
                ));
            }
            let (col, suffix) = split_key_operator(trimmed);
            if col.is_empty() {
                return Err(IndexError::InvalidFilter(format!(
                    "missing column name in filters_json key `{raw_key}`"
                )));
            }
            let op = match (suffix, raw_val) {
                (None, Value::Array(items)) => ComparisonOp::In(parse_json_array(items)?),
                (None, Value::Null) => ComparisonOp::IsNull,
                (None, scalar) => ComparisonOp::Eq(FilterValue::from_json(scalar)?),
                (Some("!=" | "<>"), Value::Null) => ComparisonOp::IsNotNull,
                (Some("!=" | "<>"), scalar) => ComparisonOp::Ne(FilterValue::from_json(scalar)?),
                (Some("NOT"), Value::Array(items)) => ComparisonOp::NotIn(parse_json_array(items)?),
                (Some("NOT"), Value::Null) => ComparisonOp::IsNotNull,
                (Some("NOT"), scalar) => ComparisonOp::Ne(FilterValue::from_json(scalar)?),
                (Some("="), Value::Null) => ComparisonOp::IsNull,
                (Some("="), scalar) => ComparisonOp::Eq(FilterValue::from_json(scalar)?),
                (Some("<"), scalar) => ComparisonOp::Lt(FilterValue::from_json(scalar)?),
                (Some("<="), scalar) => ComparisonOp::Le(FilterValue::from_json(scalar)?),
                (Some(">"), scalar) => ComparisonOp::Gt(FilterValue::from_json(scalar)?),
                (Some(">="), scalar) => ComparisonOp::Ge(FilterValue::from_json(scalar)?),
                (Some("LIKE"), Value::String(pat)) => ComparisonOp::Like(pat.clone()),
                (Some(other), _) => {
                    return Err(IndexError::InvalidFilter(format!(
                        "unsupported operator `{other}` in filters_json key `{raw_key}`"
                    )));
                }
            };
            clauses.push(FilterExpr::Compare {
                column: col.to_string(),
                op,
            });
        }
        if clauses.len() == 1 {
            match clauses.into_iter().next() {
                Some(single) => Ok(single),
                None => Err(IndexError::InvalidFilter("empty filter clauses".into())),
            }
        } else {
            Ok(FilterExpr::And(clauses))
        }
    }

    /// Combines optional `filters_json` and `filter_string` with logical `AND`.
    pub fn parse_combined(
        filters_json: Option<&str>,
        filter_string: Option<&str>,
    ) -> Result<Option<Self>, IndexError> {
        let mut parts = Vec::new();
        if let Some(fj) = filters_json
            .map(str::trim)
            .filter(|s| !s.is_empty() && *s != "{}")
        {
            parts.push(Self::parse_json(fj)?);
        }
        if let Some(fs) = filter_string.map(str::trim).filter(|s| !s.is_empty()) {
            parts.push(Self::parse_sql(fs)?);
        }
        match parts.len() {
            0 => Ok(None),
            1 => Ok(parts.into_iter().next()),
            _ => Ok(Some(Self::And(parts))),
        }
    }

    /// Evaluates this filter expression against a metadata document row.
    pub fn matches(&self, row: &Map<String, Value>) -> bool {
        match self {
            FilterExpr::Compare { column, op } => eval_compare(row.get(column), op),
            FilterExpr::And(items) => items.iter().all(|e| e.matches(row)),
            FilterExpr::Or(items) => items.iter().any(|e| e.matches(row)),
            FilterExpr::Not(inner) => !inner.matches(row),
        }
    }
}

fn parse_json_array(items: &[Value]) -> Result<Vec<FilterValue>, IndexError> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        out.push(FilterValue::from_json(item)?);
    }
    Ok(out)
}

fn split_key_operator(key: &str) -> (&str, Option<&str>) {
    for suffix in ["!=", "<>", "<=", ">=", "NOT", "LIKE", "=", "<", ">"] {
        if let Some(prefix) = key.strip_suffix(suffix) {
            let trimmed = prefix.trim_end();
            // Require whitespace boundary for word operators and allow optional space for symbols.
            let is_word = suffix.chars().all(|c| c.is_ascii_alphabetic());
            if !trimmed.is_empty() && (!is_word || prefix.len() > trimmed.len()) {
                return (trimmed, Some(suffix));
            }
        }
    }
    (key, None)
}

fn eval_compare(actual: Option<&Value>, op: &ComparisonOp) -> bool {
    match op {
        ComparisonOp::IsNull => matches!(actual, None | Some(Value::Null)),
        ComparisonOp::IsNotNull => matches!(actual, Some(v) if !v.is_null()),
        ComparisonOp::Eq(target) => match actual {
            Some(Value::Array(items)) => items.iter().any(|item| values_equal(item, target)),
            Some(val) => values_equal(val, target),
            None => false,
        },
        ComparisonOp::Ne(target) => match actual {
            None | Some(Value::Null) => false,
            Some(Value::Array(items)) => !items.iter().any(|item| values_equal(item, target)),
            Some(val) => !values_equal(val, target),
        },
        ComparisonOp::Lt(target) => compare_opt(actual, target) == Some(Ordering::Less),
        ComparisonOp::Le(target) => {
            matches!(
                compare_opt(actual, target),
                Some(Ordering::Less | Ordering::Equal)
            )
        }
        ComparisonOp::Gt(target) => compare_opt(actual, target) == Some(Ordering::Greater),
        ComparisonOp::Ge(target) => matches!(
            compare_opt(actual, target),
            Some(Ordering::Greater | Ordering::Equal)
        ),
        ComparisonOp::In(targets) => match actual {
            Some(Value::Array(items)) => items
                .iter()
                .any(|item| targets.iter().any(|t| values_equal(item, t))),
            Some(val) => targets.iter().any(|t| values_equal(val, t)),
            None => false,
        },
        ComparisonOp::NotIn(targets) => match actual {
            None | Some(Value::Null) => false,
            Some(Value::Array(items)) => !items
                .iter()
                .any(|item| targets.iter().any(|t| values_equal(item, t))),
            Some(val) => !targets.iter().any(|t| values_equal(val, t)),
        },
        ComparisonOp::Like(pattern) => match actual {
            Some(Value::String(s)) => sql_like_match(s, pattern),
            _ => false,
        },
    }
}

fn values_equal(actual: &Value, target: &FilterValue) -> bool {
    match (actual, target) {
        (Value::Null, FilterValue::Null) => true,
        (Value::Bool(a), FilterValue::Bool(b)) => a == b,
        (Value::String(a), FilterValue::String(b)) => a == b,
        (Value::Number(n), FilterValue::Int(b)) => {
            if let Some(a) = n.as_i64() {
                a == *b
            } else {
                n.as_f64().is_some_and(|a| a == (*b as f64))
            }
        }
        (Value::Number(n), FilterValue::Float(b)) => {
            n.as_f64().is_some_and(|a| (a - b).abs() == 0.0)
        }
        _ => false,
    }
}

fn compare_opt(actual: Option<&Value>, target: &FilterValue) -> Option<Ordering> {
    let val = actual?;
    match (val, target) {
        (Value::Number(n), FilterValue::Int(b)) => {
            if let Some(a) = n.as_i64() {
                Some(a.cmp(b))
            } else {
                n.as_f64().and_then(|a| a.partial_cmp(&(*b as f64)))
            }
        }
        (Value::Number(n), FilterValue::Float(b)) => n.as_f64().and_then(|a| a.partial_cmp(b)),
        (Value::String(a), FilterValue::String(b)) => Some(a.cmp(b)),
        (Value::Bool(a), FilterValue::Bool(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

/// Iterative SQL LIKE matcher supporting `%` (any sequence) and `_` (single char).
fn sql_like_match(text: &str, pattern: &str) -> bool {
    let t: Vec<char> = text.chars().collect();
    let p: Vec<char> = pattern.chars().collect();
    let (mut ti, mut pi) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;

    while ti < t.len() {
        if pi < p.len() && (p[pi] == '_' || p[pi] == t[ti]) {
            ti += 1;
            pi += 1;
        } else if pi < p.len() && p[pi] == '%' {
            star_pi = Some(pi);
            star_ti = ti;
            pi += 1;
        } else if let Some(sp) = star_pi {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == '%' {
        pi += 1;
    }
    pi == p.len()
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
    Ident(String),
    StringLit(String),
    IntLit(i64),
    FloatLit(f64),
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    LParen,
    RParen,
    Comma,
    And,
    Or,
    Not,
    In,
    Like,
    Is,
    Null,
    Bool(bool),
}

fn tokenize(input: &str) -> Result<Vec<Token>, IndexError> {
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0usize;
    let mut tokens = Vec::new();

    while i < chars.len() {
        if tokens.len() >= MAX_TOKENS {
            return Err(IndexError::InvalidFilter(
                "filter exceeds maximum token count".into(),
            ));
        }
        let ch = chars[i];
        if ch.is_whitespace() {
            i += 1;
            continue;
        }
        match ch {
            '(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            ')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            ',' => {
                tokens.push(Token::Comma);
                i += 1;
            }
            '=' => {
                tokens.push(Token::Eq);
                i += 1;
            }
            '!' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Ne);
                    i += 2;
                } else {
                    return Err(IndexError::InvalidFilter("expected `=` after `!`".into()));
                }
            }
            '<' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Le);
                    i += 2;
                } else if i + 1 < chars.len() && chars[i + 1] == '>' {
                    tokens.push(Token::Ne);
                    i += 2;
                } else {
                    tokens.push(Token::Lt);
                    i += 1;
                }
            }
            '>' => {
                if i + 1 < chars.len() && chars[i + 1] == '=' {
                    tokens.push(Token::Ge);
                    i += 2;
                } else {
                    tokens.push(Token::Gt);
                    i += 1;
                }
            }
            '\'' | '"' => {
                let quote = ch;
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == '\\' && i + 1 < chars.len() {
                        s.push(chars[i + 1]);
                        i += 2;
                    } else if chars[i] == quote {
                        if i + 1 < chars.len() && chars[i + 1] == quote {
                            s.push(quote);
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        s.push(chars[i]);
                        i += 1;
                    }
                }
                if !closed {
                    return Err(IndexError::InvalidFilter(
                        "unterminated string literal".into(),
                    ));
                }
                tokens.push(Token::StringLit(s));
            }
            '`' => {
                i += 1;
                let mut ident = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == '`' {
                        i += 1;
                        closed = true;
                        break;
                    }
                    ident.push(chars[i]);
                    i += 1;
                }
                if !closed || ident.is_empty() {
                    return Err(IndexError::InvalidFilter(
                        "invalid backtick-quoted identifier".into(),
                    ));
                }
                tokens.push(Token::Ident(ident));
            }
            c if c.is_ascii_digit()
                || (c == '-' && i + 1 < chars.len() && chars[i + 1].is_ascii_digit()) =>
            {
                let start = i;
                if c == '-' {
                    i += 1;
                }
                let mut is_float = false;
                while i < chars.len() && chars[i].is_ascii_digit() {
                    i += 1;
                }
                if i < chars.len() && chars[i] == '.' {
                    is_float = true;
                    i += 1;
                    while i < chars.len() && chars[i].is_ascii_digit() {
                        i += 1;
                    }
                }
                if i < chars.len() && (chars[i] == 'e' || chars[i] == 'E') {
                    is_float = true;
                    i += 1;
                    if i < chars.len() && (chars[i] == '+' || chars[i] == '-') {
                        i += 1;
                    }
                    while i < chars.len() && chars[i].is_ascii_digit() {
                        i += 1;
                    }
                }
                let raw: String = chars[start..i].iter().collect();
                if is_float {
                    let val: f64 = raw.parse().map_err(|_| {
                        IndexError::InvalidFilter(format!("invalid float literal `{raw}`"))
                    })?;
                    if !val.is_finite() {
                        return Err(IndexError::InvalidFilter(format!(
                            "non-finite float literal `{raw}`"
                        )));
                    }
                    tokens.push(Token::FloatLit(val));
                } else {
                    let val: i64 = raw.parse().map_err(|_| {
                        IndexError::InvalidFilter(format!("invalid integer literal `{raw}`"))
                    })?;
                    tokens.push(Token::IntLit(val));
                }
            }
            c if c.is_ascii_alphabetic() || c == '_' => {
                let start = i;
                while i < chars.len()
                    && (chars[i].is_ascii_alphanumeric() || chars[i] == '_' || chars[i] == '.')
                {
                    i += 1;
                }
                let raw: String = chars[start..i].iter().collect();
                let upper = raw.to_ascii_uppercase();
                let tok = match upper.as_str() {
                    "AND" => Token::And,
                    "OR" => Token::Or,
                    "NOT" => Token::Not,
                    "IN" => Token::In,
                    "LIKE" => Token::Like,
                    "IS" => Token::Is,
                    "NULL" => Token::Null,
                    "TRUE" => Token::Bool(true),
                    "FALSE" => Token::Bool(false),
                    _ => Token::Ident(raw),
                };
                tokens.push(tok);
            }
            other => {
                return Err(IndexError::InvalidFilter(format!(
                    "unexpected character `{other}` in filter"
                )));
            }
        }
    }

    Ok(tokens)
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
    depth: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Token> {
        let tok = self.tokens.get(self.pos).cloned();
        if tok.is_some() {
            self.pos += 1;
        }
        tok
    }

    fn enter(&mut self) -> Result<(), IndexError> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(IndexError::InvalidFilter(
                "filter nesting exceeds maximum depth".into(),
            ));
        }
        Ok(())
    }

    fn leave(&mut self) {
        self.depth = self.depth.saturating_sub(1);
    }

    fn parse_or(&mut self) -> Result<FilterExpr, IndexError> {
        self.enter()?;
        let mut items = vec![self.parse_and()?];
        while matches!(self.peek(), Some(Token::Or)) {
            self.next();
            items.push(self.parse_and()?);
        }
        self.leave();
        if items.len() == 1 {
            items
                .into_iter()
                .next()
                .ok_or_else(|| IndexError::InvalidFilter("empty OR clause".into()))
        } else {
            Ok(FilterExpr::Or(items))
        }
    }

    fn parse_and(&mut self) -> Result<FilterExpr, IndexError> {
        self.enter()?;
        let mut items = vec![self.parse_not()?];
        while matches!(self.peek(), Some(Token::And)) {
            self.next();
            items.push(self.parse_not()?);
        }
        self.leave();
        if items.len() == 1 {
            items
                .into_iter()
                .next()
                .ok_or_else(|| IndexError::InvalidFilter("empty AND clause".into()))
        } else {
            Ok(FilterExpr::And(items))
        }
    }

    fn parse_not(&mut self) -> Result<FilterExpr, IndexError> {
        if matches!(self.peek(), Some(Token::Not)) {
            self.enter()?;
            self.next();
            let inner = self.parse_not()?;
            self.leave();
            return Ok(FilterExpr::Not(Box::new(inner)));
        }
        self.parse_primary()
    }

    fn parse_primary(&mut self) -> Result<FilterExpr, IndexError> {
        if matches!(self.peek(), Some(Token::LParen)) {
            self.next();
            let expr = self.parse_or()?;
            if !matches!(self.next(), Some(Token::RParen)) {
                return Err(IndexError::InvalidFilter("missing closing `)`".into()));
            }
            return Ok(expr);
        }

        let column = match self.next() {
            Some(Token::Ident(col)) => col,
            _ => {
                return Err(IndexError::InvalidFilter(
                    "expected column name or `(`".into(),
                ));
            }
        };

        let op = match self.next() {
            Some(Token::Eq) => ComparisonOp::Eq(self.parse_value()?),
            Some(Token::Ne) => ComparisonOp::Ne(self.parse_value()?),
            Some(Token::Lt) => ComparisonOp::Lt(self.parse_value()?),
            Some(Token::Le) => ComparisonOp::Le(self.parse_value()?),
            Some(Token::Gt) => ComparisonOp::Gt(self.parse_value()?),
            Some(Token::Ge) => ComparisonOp::Ge(self.parse_value()?),
            Some(Token::Like) => match self.parse_value()? {
                FilterValue::String(pat) => ComparisonOp::Like(pat),
                _ => {
                    return Err(IndexError::InvalidFilter(
                        "LIKE operand must be a string literal".into(),
                    ));
                }
            },
            Some(Token::In) => ComparisonOp::In(self.parse_value_list()?),
            Some(Token::Not) => match self.next() {
                Some(Token::In) => ComparisonOp::NotIn(self.parse_value_list()?),
                _ => {
                    return Err(IndexError::InvalidFilter(
                        "expected `IN` after `NOT`".into(),
                    ));
                }
            },
            Some(Token::Is) => {
                if matches!(self.peek(), Some(Token::Not)) {
                    self.next();
                    if !matches!(self.next(), Some(Token::Null)) {
                        return Err(IndexError::InvalidFilter(
                            "expected `NULL` after `IS NOT`".into(),
                        ));
                    }
                    ComparisonOp::IsNotNull
                } else {
                    if !matches!(self.next(), Some(Token::Null)) {
                        return Err(IndexError::InvalidFilter(
                            "expected `NULL` after `IS`".into(),
                        ));
                    }
                    ComparisonOp::IsNull
                }
            }
            _ => {
                return Err(IndexError::InvalidFilter(format!(
                    "expected comparison operator after column `{column}`"
                )));
            }
        };

        Ok(FilterExpr::Compare { column, op })
    }

    fn parse_value(&mut self) -> Result<FilterValue, IndexError> {
        match self.next() {
            Some(Token::Null) => Ok(FilterValue::Null),
            Some(Token::Bool(b)) => Ok(FilterValue::Bool(b)),
            Some(Token::IntLit(i)) => Ok(FilterValue::Int(i)),
            Some(Token::FloatLit(f)) => Ok(FilterValue::Float(f)),
            Some(Token::StringLit(s)) => Ok(FilterValue::String(s)),
            _ => Err(IndexError::InvalidFilter("expected literal value".into())),
        }
    }

    fn parse_value_list(&mut self) -> Result<Vec<FilterValue>, IndexError> {
        if !matches!(self.next(), Some(Token::LParen)) {
            return Err(IndexError::InvalidFilter(
                "expected `(` to start IN list".into(),
            ));
        }
        let mut values = Vec::new();
        if matches!(self.peek(), Some(Token::RParen)) {
            self.next();
            return Ok(values);
        }
        loop {
            values.push(self.parse_value()?);
            match self.next() {
                Some(Token::Comma) => continue,
                Some(Token::RParen) => break,
                _ => {
                    return Err(IndexError::InvalidFilter(
                        "expected `,` or `)` in IN list".into(),
                    ));
                }
            }
        }
        Ok(values)
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use proptest::prelude::*;
    use serde_json::json;

    use super::*;

    fn sample_row() -> Map<String, Value> {
        json!({
            "id": "doc-1",
            "category": "docs",
            "year": 2025,
            "rating": 4.5,
            "active": true,
            "tags": ["rust", "delta"],
            "note": null
        })
        .as_object()
        .unwrap()
        .clone()
    }

    #[test]
    fn sql_filters_evaluate_accurately() {
        let row = sample_row();
        assert!(FilterExpr::parse_sql("category = 'docs' AND year >= 2024")
            .unwrap()
            .matches(&row));
        assert!(!FilterExpr::parse_sql("category = 'api' OR year < 2020")
            .unwrap()
            .matches(&row));
        assert!(
            FilterExpr::parse_sql("(category = 'api' OR rating > 4.0) AND active = true")
                .unwrap()
                .matches(&row)
        );
        assert!(FilterExpr::parse_sql("category IN ('docs', 'guide')")
            .unwrap()
            .matches(&row));
        assert!(FilterExpr::parse_sql("category NOT IN ('spam', 'bot')")
            .unwrap()
            .matches(&row));
        assert!(FilterExpr::parse_sql("tags = 'rust'")
            .unwrap()
            .matches(&row));
        assert!(FilterExpr::parse_sql("note IS NULL AND id LIKE 'doc-%'")
            .unwrap()
            .matches(&row));
        assert!(FilterExpr::parse_sql("NOT (year != 2025)")
            .unwrap()
            .matches(&row));
    }

    #[test]
    fn json_filters_evaluate_accurately() {
        let row = sample_row();
        let f = FilterExpr::parse_json(
            r#"{"category": ["docs", "spec"], "year >=": 2024, "category NOT": "spam", "id LIKE": "doc-_"}"#,
        )
        .unwrap();
        assert!(f.matches(&row));
        assert!(!FilterExpr::parse_json(r#"{"year <": 2025}"#)
            .unwrap()
            .matches(&row));
    }

    #[test]
    fn rejects_malformed_filters() {
        assert!(FilterExpr::parse_sql("").is_err());
        assert!(FilterExpr::parse_sql("category = 'unterminated").is_err());
        assert!(FilterExpr::parse_sql("(category = 'docs'").is_err());
        assert!(FilterExpr::parse_json("[]").is_err());
        assert!(FilterExpr::parse_json("{}").is_err());
    }

    proptest! {
        #[test]
        fn sql_filter_parser_never_panics_on_arbitrary_input(s in "\\PC{0,256}") {
            let _ = FilterExpr::parse_sql(&s);
        }

        #[test]
        fn json_filter_parser_never_panics_on_arbitrary_input(s in "\\PC{0,256}") {
            let _ = FilterExpr::parse_json(&s);
        }
    }
}
