//! S3 Select: SelectObjectContent runs a SQL query over a CSV or JSON object, plain or gzip, or a
//! Parquet object, and streams the results back in the AWS event stream format, as the object is
//! read.
//!
//! The SQL is the common subset: `SELECT` of `*`, expressions or aggregates (COUNT, SUM, AVG,
//! MIN, MAX), `FROM S3Object [AS] alias`, `WHERE` with comparisons, AND/OR/NOT, LIKE, IN,
//! BETWEEN, IS [NOT] NULL, arithmetic, `||`, CAST and a few string functions, and `LIMIT`.

use std::{
    cmp::Ordering,
    io::{self, Write},
};

use bytes::Bytes;
use crc_fast::CrcAlgorithm;
use http_body_util::BodyExt;
use hyper::StatusCode;
use serde_json::Value;
use tokio::sync::mpsc;

use crate::s3::{Body, S3Error, xml_tags, xml_unescape};

pub struct Request {
    query: Query,
    input: Input,
    /// The object is gzip-compressed.
    gzip: bool,
    output: Output,
}

enum Input {
    Csv { header: Header, delim: u8, quote: u8, comment: Option<u8> },
    /// DOCUMENT or LINES: both are read as a sequence of JSON values.
    Json,
    /// Rows come decoded, from [`run_rows`].
    Parquet,
}

#[derive(Clone, Copy, PartialEq)]
enum Header {
    Use,
    Ignore,
    None,
}

enum Output {
    Csv { delim: String, record: String, quote: char, always: bool },
    Json { record: String },
}

fn bad(code: &'static str, m: impl Into<String>) -> S3Error {
    S3Error::new(StatusCode::BAD_REQUEST, code, m)
}

fn parse_error(m: impl Into<String>) -> S3Error {
    bad("ParseUnexpectedToken", m)
}

/// The content of the first `name` element, which may be an empty `<name/>` or `<name />`.
fn element<'a>(xml: &'a str, name: &str) -> Option<&'a str> {
    xml_tags(xml, name).first().copied().or_else(|| (xml.contains(&format!("<{name}/>")) || xml.contains(&format!("<{name} />"))).then_some(""))
}

pub fn parse_request(xml: &str) -> Result<Request, S3Error> {
    let field = |x: &str, name| xml_tags(x, name).first().map(|v| xml_unescape(v)).transpose();
    let single = |s: Option<String>, default: u8| -> Result<u8, S3Error> {
        match s.as_deref().map(str::as_bytes) {
            None => Ok(default),
            Some([b]) => Ok(*b),
            _ => Err(S3Error::not_implemented()),
        }
    };
    if field(xml, "ExpressionType")?.is_some_and(|t| t.trim() != "SQL") || !xml_tags(xml, "ScanRange").is_empty() {
        return Err(S3Error::not_implemented());
    }
    let query = parse_sql(&field(xml, "Expression")?.ok_or_else(S3Error::malformed_xml)?)?;
    let input_xml = element(xml, "InputSerialization").ok_or_else(S3Error::malformed_xml)?;
    let gzip = match field(input_xml, "CompressionType")?.as_deref().map(str::trim) {
        None | Some("NONE") => false,
        Some("GZIP") => true,
        _ => return Err(S3Error::not_implemented()),
    };
    let input = if let Some(c) = element(input_xml, "CSV") {
        if !matches!(field(c, "RecordDelimiter")?.as_deref(), None | Some("\n" | "\r\n")) {
            return Err(S3Error::not_implemented());
        }
        let header = match field(c, "FileHeaderInfo")?.as_deref().map(str::trim) {
            Some("USE") => Header::Use,
            Some("IGNORE") => Header::Ignore,
            None | Some("NONE") => Header::None,
            _ => return Err(S3Error::malformed_xml()),
        };
        let comment = field(c, "Comments")?.map(|s| single(Some(s), b'#')).transpose()?;
        Input::Csv { header, delim: single(field(c, "FieldDelimiter")?, b',')?, quote: single(field(c, "QuoteCharacter")?, b'"')?, comment }
    } else if element(input_xml, "JSON").is_some() {
        Input::Json
    } else if element(input_xml, "Parquet").is_some() {
        if gzip {
            return Err(bad("InvalidCompressionFormat", "Parquet objects are compressed by column, not as a whole"));
        }
        Input::Parquet
    } else {
        return Err(S3Error::not_implemented());
    };
    let output_xml = element(xml, "OutputSerialization").ok_or_else(S3Error::malformed_xml)?;
    let output = if let Some(c) = element(output_xml, "CSV") {
        Output::Csv {
            delim: field(c, "FieldDelimiter")?.unwrap_or_else(|| ",".into()),
            record: field(c, "RecordDelimiter")?.unwrap_or_else(|| "\n".into()),
            quote: field(c, "QuoteCharacter")?.and_then(|q| q.chars().next()).unwrap_or('"'),
            always: field(c, "QuoteFields")?.is_some_and(|q| q.trim() == "ALWAYS"),
        }
    } else if let Some(j) = element(output_xml, "JSON") {
        Output::Json { record: field(j, "RecordDelimiter")?.unwrap_or_else(|| "\n".into()) }
    } else {
        return Err(S3Error::malformed_xml());
    };
    Ok(Request { query, input, gzip, output })
}

impl Request {
    /// Whether the object is Parquet: its rows go to [`run_rows`], not [`run`].
    pub fn parquet(&self) -> bool {
        matches!(self.input, Input::Parquet)
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    Word(String),
    /// A "double-quoted" identifier: matched case-sensitively.
    Quoted(String),
    Str(String),
    Num(String),
    Sym(&'static str),
}

fn lex(s: &str) -> Result<Vec<Tok>, S3Error> {
    const SYMS: [&str; 19] = ["<=", ">=", "<>", "!=", "||", "=", "<", ">", "+", "-", "*", "/", "%", "(", ")", ",", ".", "[", "]"];
    let mut out = Vec::new();
    let mut rest = s;
    while let Some(c) = rest.chars().next() {
        if c.is_whitespace() {
            rest = &rest[c.len_utf8()..];
        } else if c == '\'' || c == '"' {
            // A doubled quote inside the literal stands for one.
            let mut text = String::new();
            let mut it = rest[1..].char_indices();
            let end = loop {
                match it.next() {
                    Some((i, q)) if q == c => {
                        if rest[1 + i + 1..].starts_with(c) {
                            text.push(c);
                            it.next();
                        } else {
                            break 1 + i + 1;
                        }
                    }
                    Some((_, ch)) => text.push(ch),
                    None => return Err(parse_error("Unterminated quoted text")),
                }
            };
            out.push(if c == '\'' { Tok::Str(text) } else { Tok::Quoted(text) });
            rest = &rest[end..];
        } else if c.is_ascii_digit() {
            let n = rest.find(|ch: char| !(ch.is_ascii_digit() || ch == '.' || ch == 'e' || ch == 'E')).unwrap_or(rest.len());
            out.push(Tok::Num(rest[..n].to_owned()));
            rest = &rest[n..];
        } else if c.is_alphabetic() || c == '_' {
            let n = rest.find(|ch: char| !(ch.is_alphanumeric() || ch == '_')).unwrap_or(rest.len());
            out.push(Tok::Word(rest[..n].to_owned()));
            rest = &rest[n..];
        } else {
            let sym = SYMS.iter().find(|s| rest.starts_with(**s)).ok_or_else(|| parse_error(format!("Unexpected character {c}")))?;
            out.push(Tok::Sym(sym));
            rest = &rest[sym.len()..];
        }
    }
    Ok(out)
}

#[derive(Clone, Debug, PartialEq)]
enum Seg {
    Key(String, bool),
    Index(usize),
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Op {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Concat,
    And,
    Or,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Ty {
    Int,
    Float,
    Str,
    Bool,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum AggKind {
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

#[derive(Clone, Debug, PartialEq)]
enum Expr {
    Lit(Value),
    Path(Vec<Seg>),
    Neg(Box<Expr>),
    Not(Box<Expr>),
    Bin(Op, Box<Expr>, Box<Expr>),
    Like { e: Box<Expr>, pattern: Box<Expr>, escape: Option<Box<Expr>>, neg: bool },
    In { e: Box<Expr>, list: Vec<Expr>, neg: bool },
    Between { e: Box<Expr>, lo: Box<Expr>, hi: Box<Expr>, neg: bool },
    IsNull { e: Box<Expr>, neg: bool },
    Cast(Box<Expr>, Ty),
    Func(String, Vec<Expr>),
    /// The aggregate with this index in [`Query::aggs`].
    Agg(usize),
}

#[derive(Debug, PartialEq)]
enum Proj {
    Star,
    Expr(Expr, String),
}

#[derive(Debug)]
pub(crate) struct Query {
    projs: Vec<Proj>,
    /// Each aggregate's kind and argument; COUNT(*) has none.
    aggs: Vec<(AggKind, Option<Expr>)>,
    alias: Option<String>,
    /// FROM S3Object[*]: the records are the elements of top-level JSON arrays.
    elements: bool,
    filter: Option<Expr>,
    limit: Option<u64>,
}

struct Parser {
    toks: Vec<Tok>,
    i: usize,
    aggs: Vec<(AggKind, Option<Expr>)>,
    /// Parentheses, calls, NOTs and minus signs open now, and operators so far: see
    /// [`MAX_NEST`] and [`MAX_OPS`].
    nest: usize,
    ops: usize,
}

/// How deep an expression may nest, and how many operators it may hold. Parsing nested
/// expressions recurses, and evaluating or dropping one recurses as deep as its tree, which an
/// operator chain deepens too: past these, a request could overflow a thread's stack, and that
/// aborts the server.
const MAX_NEST: usize = 64;
const MAX_OPS: usize = 1000;

const RESERVED: [&str; 16] = ["select", "from", "where", "as", "and", "or", "not", "like", "in", "between", "is", "null", "limit", "escape", "true", "false"];

impl Parser {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.i)
    }

    fn next(&mut self) -> Option<Tok> {
        let t = self.toks.get(self.i).cloned();
        self.i += 1;
        t
    }

    fn kw(&mut self, k: &str) -> bool {
        let hit = matches!(self.peek(), Some(Tok::Word(w)) if w.eq_ignore_ascii_case(k));
        self.i += usize::from(hit);
        hit
    }

    fn sym(&mut self, s: &str) -> bool {
        let hit = matches!(self.peek(), Some(Tok::Sym(x)) if *x == s);
        self.i += usize::from(hit);
        hit
    }

    fn expect_kw(&mut self, k: &str) -> Result<(), S3Error> {
        if self.kw(k) { Ok(()) } else { Err(parse_error(format!("Expected {k}"))) }
    }

    fn expect_sym(&mut self, s: &str) -> Result<(), S3Error> {
        if self.sym(s) { Ok(()) } else { Err(parse_error(format!("Expected {s}"))) }
    }

    /// An identifier that isn't a reserved word.
    fn ident(&mut self) -> Option<(String, bool)> {
        match self.peek() {
            Some(Tok::Word(w)) if !RESERVED.contains(&w.to_ascii_lowercase().as_str()) => {
                let w = w.clone();
                self.i += 1;
                Some((w, false))
            }
            Some(Tok::Quoted(q)) => {
                let q = q.clone();
                self.i += 1;
                Some((q, true))
            }
            _ => None,
        }
    }

    /// Runs `f` one level deeper.
    fn nested<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T, S3Error>) -> Result<T, S3Error> {
        if self.nest == MAX_NEST {
            return Err(parse_error(format!("The expression nests deeper than {MAX_NEST} levels")));
        }
        self.nest += 1;
        let out = f(self);
        self.nest -= 1;
        out
    }

    /// Counts an operator.
    fn op(&mut self) -> Result<(), S3Error> {
        self.ops += 1;
        if self.ops > MAX_OPS {
            return Err(parse_error(format!("The expression has more than {MAX_OPS} operators")));
        }
        Ok(())
    }

    fn expr(&mut self) -> Result<Expr, S3Error> {
        self.nested(|p| {
            let mut e = p.and()?;
            while p.kw("or") {
                p.op()?;
                e = Expr::Bin(Op::Or, Box::new(e), Box::new(p.and()?));
            }
            Ok(e)
        })
    }

    fn and(&mut self) -> Result<Expr, S3Error> {
        let mut e = self.not()?;
        while self.kw("and") {
            self.op()?;
            e = Expr::Bin(Op::And, Box::new(e), Box::new(self.not()?));
        }
        Ok(e)
    }

    fn not(&mut self) -> Result<Expr, S3Error> {
        if self.kw("not") {
            self.op()?;
            Ok(Expr::Not(Box::new(self.nested(Self::not)?)))
        } else {
            self.cmp()
        }
    }

    fn cmp(&mut self) -> Result<Expr, S3Error> {
        let e = self.add()?;
        for (s, op) in [("=", Op::Eq), ("!=", Op::Ne), ("<>", Op::Ne), ("<=", Op::Le), (">=", Op::Ge), ("<", Op::Lt), (">", Op::Gt)] {
            if self.sym(s) {
                self.op()?;
                return Ok(Expr::Bin(op, Box::new(e), Box::new(self.add()?)));
            }
        }
        if self.kw("is") {
            self.op()?;
            let neg = self.kw("not");
            if !self.kw("null") && !self.kw("missing") {
                return Err(parse_error("Expected NULL or MISSING after IS"));
            }
            return Ok(Expr::IsNull { e: Box::new(e), neg });
        }
        let neg = self.kw("not");
        let e = Box::new(e);
        if self.kw("like") {
            self.op()?;
            let pattern = Box::new(self.add()?);
            let escape = if self.kw("escape") { Some(Box::new(self.add()?)) } else { None };
            Ok(Expr::Like { e, pattern, escape, neg })
        } else if self.kw("in") {
            self.op()?;
            self.expect_sym("(")?;
            let list = self.list()?;
            Ok(Expr::In { e, list, neg })
        } else if self.kw("between") {
            self.op()?;
            let lo = Box::new(self.add()?);
            self.expect_kw("and")?;
            Ok(Expr::Between { e, lo, hi: Box::new(self.add()?), neg })
        } else if neg {
            Err(parse_error("Expected LIKE, IN or BETWEEN after NOT"))
        } else {
            Ok(*e)
        }
    }

    /// Comma-separated expressions up to a closing parenthesis.
    fn list(&mut self) -> Result<Vec<Expr>, S3Error> {
        let mut out = Vec::new();
        if self.sym(")") {
            return Ok(out);
        }
        loop {
            out.push(self.expr()?);
            if self.sym(")") {
                return Ok(out);
            }
            self.expect_sym(",")?;
        }
    }

    fn add(&mut self) -> Result<Expr, S3Error> {
        let mut e = self.mul()?;
        loop {
            let op = if self.sym("+") {
                Op::Add
            } else if self.sym("-") {
                Op::Sub
            } else if self.sym("||") {
                Op::Concat
            } else {
                return Ok(e);
            };
            self.op()?;
            e = Expr::Bin(op, Box::new(e), Box::new(self.mul()?));
        }
    }

    fn mul(&mut self) -> Result<Expr, S3Error> {
        let mut e = self.unary()?;
        loop {
            let op = if self.sym("*") {
                Op::Mul
            } else if self.sym("/") {
                Op::Div
            } else if self.sym("%") {
                Op::Mod
            } else {
                return Ok(e);
            };
            self.op()?;
            e = Expr::Bin(op, Box::new(e), Box::new(self.unary()?));
        }
    }

    fn unary(&mut self) -> Result<Expr, S3Error> {
        if self.sym("-") {
            self.op()?;
            Ok(Expr::Neg(Box::new(self.nested(Self::unary)?)))
        } else {
            self.primary()
        }
    }

    fn primary(&mut self) -> Result<Expr, S3Error> {
        if self.sym("(") {
            let e = self.expr()?;
            self.expect_sym(")")?;
            return Ok(e);
        }
        for (k, v) in [("null", Value::Null), ("true", Value::Bool(true)), ("false", Value::Bool(false))] {
            if self.kw(k) {
                return Ok(Expr::Lit(v));
            }
        }
        match self.peek().cloned() {
            Some(Tok::Str(s)) => {
                self.i += 1;
                return Ok(Expr::Lit(Value::String(s)));
            }
            Some(Tok::Num(n)) => {
                self.i += 1;
                let v = match n.parse::<i64>() {
                    Ok(i) => Value::from(i),
                    Err(_) => Value::from(n.parse::<f64>().map_err(|_| parse_error(format!("Invalid number {n}")))?),
                };
                return Ok(Expr::Lit(v));
            }
            Some(Tok::Word(w)) if self.toks.get(self.i + 1) == Some(&Tok::Sym("(")) => {
                self.i += 2;
                return self.call(&w.to_ascii_lowercase());
            }
            _ => {}
        }
        let (first, quoted) = self.ident().ok_or_else(|| parse_error(format!("Unexpected {:?}", self.peek())))?;
        let mut path = vec![Seg::Key(first, quoted)];
        loop {
            if self.sym(".") {
                let (k, q) = self.ident().ok_or_else(|| parse_error("Expected a name after ."))?;
                path.push(Seg::Key(k, q));
            } else if self.sym("[") {
                let Some(Tok::Num(n)) = self.next() else { return Err(parse_error("Expected an index")) };
                path.push(Seg::Index(n.parse().map_err(|_| parse_error("Invalid index"))?));
                self.expect_sym("]")?;
            } else {
                return Ok(Expr::Path(path));
            }
        }
    }

    /// A function call; the opening parenthesis is consumed.
    fn call(&mut self, name: &str) -> Result<Expr, S3Error> {
        let agg = match name {
            "count" => Some(AggKind::Count),
            "sum" => Some(AggKind::Sum),
            "avg" => Some(AggKind::Avg),
            "min" => Some(AggKind::Min),
            "max" => Some(AggKind::Max),
            _ => None,
        };
        if let Some(kind) = agg {
            let arg = if kind == AggKind::Count && self.sym("*") {
                self.expect_sym(")")?;
                None
            } else {
                let e = self.expr()?;
                self.expect_sym(")")?;
                Some(e)
            };
            self.aggs.push((kind, arg));
            return Ok(Expr::Agg(self.aggs.len() - 1));
        }
        match name {
            "cast" => {
                let e = self.expr()?;
                self.expect_kw("as")?;
                let Some(Tok::Word(t)) = self.next() else { return Err(parse_error("Expected a type")) };
                let ty = match t.to_ascii_lowercase().as_str() {
                    "int" | "integer" | "bigint" | "smallint" => Ty::Int,
                    "float" | "double" | "real" | "decimal" | "numeric" => Ty::Float,
                    "string" | "varchar" | "char" => Ty::Str,
                    "bool" | "boolean" => Ty::Bool,
                    _ => return Err(bad("UnsupportedSyntax", format!("CAST to {t} is not supported"))),
                };
                self.expect_sym(")")?;
                Ok(Expr::Cast(Box::new(e), ty))
            }
            "substring" => {
                let s = self.expr()?;
                let mut args = vec![s];
                if self.kw("from") {
                    args.push(self.expr()?);
                    if self.kw("for") {
                        args.push(self.expr()?);
                    }
                    self.expect_sym(")")?;
                } else {
                    self.expect_sym(",")?;
                    args.extend(self.list()?);
                }
                Ok(Expr::Func(name.into(), args))
            }
            "lower" | "upper" | "char_length" | "character_length" | "trim" | "coalesce" | "nullif" => Ok(Expr::Func(name.into(), self.list()?)),
            _ => Err(bad("UnsupportedFunction", format!("The function {name} is not supported"))),
        }
    }
}

pub(crate) fn parse_sql(sql: &str) -> Result<Query, S3Error> {
    let mut p = Parser { toks: lex(sql)?, i: 0, aggs: Vec::new(), nest: 0, ops: 0 };
    p.expect_kw("select")?;
    let mut projs = Vec::new();
    loop {
        if p.sym("*") {
            projs.push(Proj::Star);
        } else {
            let e = p.expr()?;
            let name = if p.kw("as") {
                Some(p.ident().ok_or_else(|| parse_error("Expected a name after AS"))?.0)
            } else {
                p.ident().map(|(n, _)| n)
            };
            // Unnamed columns are named by position, or by their last path key.
            let name = name.unwrap_or_else(|| match &e {
                Expr::Path(path) => match path.last() {
                    Some(Seg::Key(k, _)) => k.clone(),
                    _ => format!("_{}", projs.len() + 1),
                },
                _ => format!("_{}", projs.len() + 1),
            });
            projs.push(Proj::Expr(e, name));
        }
        if !p.sym(",") {
            break;
        }
    }
    p.expect_kw("from")?;
    match p.next() {
        Some(Tok::Word(w)) if w.eq_ignore_ascii_case("s3object") => {}
        _ => return Err(parse_error("Expected FROM S3Object")),
    }
    let elements = p.sym("[");
    if elements {
        p.expect_sym("*")?;
        p.expect_sym("]")?;
    }
    if p.peek() == Some(&Tok::Sym(".")) {
        return Err(bad("UnsupportedSyntax", "Paths after S3Object are not supported"));
    }
    let alias = if p.kw("as") { Some(p.ident().ok_or_else(|| parse_error("Expected a name after AS"))?.0) } else { p.ident().map(|(n, _)| n) };
    let aggs_in_projection = p.aggs.len();
    let filter = if p.kw("where") { Some(p.expr()?) } else { None };
    if p.aggs.len() != aggs_in_projection {
        return Err(bad("InvalidQuery", "Aggregates are not allowed in WHERE"));
    }
    let limit = if p.kw("limit") {
        match p.next() {
            Some(Tok::Num(n)) => Some(n.parse().map_err(|_| parse_error("Invalid LIMIT"))?),
            _ => return Err(parse_error("Expected a number after LIMIT")),
        }
    } else {
        None
    };
    if let Some(t) = p.peek() {
        return Err(parse_error(format!("Unexpected {t:?}")));
    }
    if !p.aggs.is_empty() && projs.contains(&Proj::Star) {
        return Err(bad("InvalidQuery", "SELECT * cannot be combined with aggregates"));
    }
    Ok(Query { projs, aggs: p.aggs, alias, elements, filter, limit })
}

enum Row<'a> {
    Csv { fields: &'a [String], names: &'a [String] },
    /// A Parquet row: typed values, named by their columns.
    Columns { values: &'a [&'a Value], names: &'a [String] },
    Json(&'a Value),
    /// The final row of an aggregate query: only aggregates have values.
    None,
}

fn num(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

fn int(v: &Value) -> Option<i64> {
    match v {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.trim().parse().ok(),
        _ => None,
    }
}

/// Strings compare as text with strings, and as numbers with numbers, as CSV fields need.
fn compare(a: &Value, b: &Value) -> Option<Ordering> {
    match (a, b) {
        (Value::Null, _) | (_, Value::Null) => None,
        (Value::String(x), Value::String(y)) => Some(x.cmp(y)),
        (Value::Bool(x), Value::Bool(y)) => Some(x.cmp(y)),
        _ => match (int(a), int(b)) {
            (Some(x), Some(y)) => Some(x.cmp(&y)),
            _ => num(a)?.partial_cmp(&num(b)?),
        },
    }
}

fn arith(op: Op, a: &Value, b: &Value) -> Value {
    if let (Some(x), Some(y)) = (int(a), int(b)) {
        let r = match op {
            Op::Add => x.checked_add(y),
            Op::Sub => x.checked_sub(y),
            Op::Mul => x.checked_mul(y),
            Op::Div => x.checked_div(y),
            _ => x.checked_rem(y),
        };
        return r.map_or(Value::Null, Value::from);
    }
    let (Some(x), Some(y)) = (num(a), num(b)) else { return Value::Null };
    Value::from(match op {
        Op::Add => x + y,
        Op::Sub => x - y,
        Op::Mul => x * y,
        Op::Div => x / y,
        _ => x % y,
    })
}

fn text(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

/// SQL LIKE: `%` matches any run of characters, `_` any one; `escape` makes the next one literal.
fn like(s: &str, pattern: &str, escape: Option<char>) -> bool {
    #[derive(PartialEq)]
    enum P {
        Any,
        One,
        Lit(char),
    }
    let mut p = Vec::new();
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        p.push(match c {
            _ if Some(c) == escape => P::Lit(chars.next().unwrap_or(c)),
            '%' => P::Any,
            '_' => P::One,
            c => P::Lit(c),
        });
    }
    let s: Vec<char> = s.chars().collect();
    // Greedy matching that backtracks to the last %.
    let (mut i, mut j, mut star) = (0, 0, None);
    while i < s.len() {
        match p.get(j) {
            Some(P::Any) => {
                star = Some((j, i));
                j += 1;
            }
            Some(P::One) => (i, j) = (i + 1, j + 1),
            Some(P::Lit(c)) if *c == s[i] => (i, j) = (i + 1, j + 1),
            _ => match star {
                Some((sj, si)) => {
                    star = Some((sj, si + 1));
                    (i, j) = (si + 1, sj + 1);
                }
                None => return false,
            },
        }
    }
    p[j..].iter().all(|x| *x == P::Any)
}

fn truthy(v: &Value) -> bool {
    *v == Value::Bool(true)
}

/// Doubles from here on do not fit an `i64`.
const TWO_63: f64 = 9_223_372_036_854_775_808.0;

fn cast_failed(v: &Value, ty: Ty) -> S3Error {
    bad("CastFailed", format!("Cannot cast {v} to {ty:?}"))
}

impl Query {
    fn resolve(&self, path: &[Seg], row: &Row) -> Value {
        let mut path = path;
        if let (Some(alias), Some(Seg::Key(k, false))) = (&self.alias, path.first())
            && k.eq_ignore_ascii_case(alias)
        {
            path = &path[1..];
        }
        match row {
            Row::None => Value::Null,
            Row::Csv { fields, names } => match path {
                [] => Value::Array(fields.iter().map(|f| Value::String(f.clone())).collect()),
                [Seg::Key(k, quoted)] => {
                    let at = match k.strip_prefix('_').and_then(|n| n.parse::<usize>().ok()) {
                        Some(n) if n >= 1 => Some(n - 1),
                        _ => names.iter().position(|h| if *quoted { h == k } else { h.eq_ignore_ascii_case(k) }),
                    };
                    at.and_then(|i| fields.get(i)).map_or(Value::Null, |f| Value::String(f.clone()))
                }
                _ => Value::Null,
            },
            Row::Columns { values, names } => match path {
                [Seg::Key(k, quoted)] => {
                    let at = match k.strip_prefix('_').and_then(|n| n.parse::<usize>().ok()) {
                        Some(n) if n >= 1 => Some(n - 1),
                        _ => names.iter().position(|h| if *quoted { h == k } else { h.eq_ignore_ascii_case(k) }),
                    };
                    at.and_then(|i| values.get(i)).map_or(Value::Null, |v| (*v).clone())
                }
                _ => Value::Null,
            },
            Row::Json(v) => {
                let mut cur = *v;
                for seg in path {
                    let next = match (seg, cur) {
                        (Seg::Key(k, quoted), Value::Object(m)) => m.get(k).or_else(|| if *quoted { None } else { m.iter().find(|(name, _)| name.eq_ignore_ascii_case(k)).map(|(_, v)| v) }),
                        (Seg::Index(i), Value::Array(a)) => a.get(*i),
                        _ => None,
                    };
                    match next {
                        Some(n) => cur = n,
                        None => return Value::Null,
                    }
                }
                cur.clone()
            }
        }
    }

    fn eval(&self, e: &Expr, row: &Row, aggs: &[Value]) -> Result<Value, S3Error> {
        let ev = |e: &Expr| self.eval(e, row, aggs);
        Ok(match e {
            Expr::Lit(v) => v.clone(),
            Expr::Path(p) => self.resolve(p, row),
            Expr::Agg(i) => aggs.get(*i).cloned().unwrap_or(Value::Null),
            Expr::Neg(e) => arith(Op::Sub, &Value::from(0), &ev(e)?),
            Expr::Not(e) => match ev(e)? {
                Value::Bool(b) => Value::Bool(!b),
                _ => Value::Null,
            },
            Expr::Bin(Op::And, a, b) => match (ev(a)?, ev(b)?) {
                (Value::Bool(false), _) | (_, Value::Bool(false)) => Value::Bool(false),
                (Value::Bool(true), Value::Bool(true)) => Value::Bool(true),
                _ => Value::Null,
            },
            Expr::Bin(Op::Or, a, b) => match (ev(a)?, ev(b)?) {
                (Value::Bool(true), _) | (_, Value::Bool(true)) => Value::Bool(true),
                (Value::Bool(false), Value::Bool(false)) => Value::Bool(false),
                _ => Value::Null,
            },
            Expr::Bin(Op::Concat, a, b) => match (ev(a)?, ev(b)?) {
                (Value::Null, _) | (_, Value::Null) => Value::Null,
                (a, b) => Value::String(text(&a) + &text(&b)),
            },
            Expr::Bin(op @ (Op::Add | Op::Sub | Op::Mul | Op::Div | Op::Mod), a, b) => arith(*op, &ev(a)?, &ev(b)?),
            Expr::Bin(op, a, b) => match compare(&ev(a)?, &ev(b)?) {
                None => Value::Null,
                Some(o) => Value::Bool(match op {
                    Op::Eq => o == Ordering::Equal,
                    Op::Ne => o != Ordering::Equal,
                    Op::Lt => o == Ordering::Less,
                    Op::Le => o != Ordering::Greater,
                    Op::Gt => o == Ordering::Greater,
                    _ => o != Ordering::Less,
                }),
            },
            Expr::Like { e, pattern, escape, neg } => {
                let (v, p) = (ev(e)?, ev(pattern)?);
                let esc = escape.as_deref().map(ev).transpose()?.and_then(|e| text(&e).chars().next());
                match (v, p) {
                    (Value::Null, _) | (_, Value::Null) => Value::Null,
                    (v, p) => Value::Bool(like(&text(&v), &text(&p), esc) != *neg),
                }
            }
            Expr::In { e, list, neg } => {
                let v = ev(e)?;
                let (mut hit, mut null) = (false, v.is_null());
                for item in list {
                    let item = ev(item)?;
                    null |= item.is_null();
                    hit |= compare(&v, &item) == Some(Ordering::Equal);
                }
                if null && !hit { Value::Null } else { Value::Bool(hit != *neg) }
            }
            Expr::Between { e, lo, hi, neg } => {
                let v = ev(e)?;
                match (compare(&v, &ev(lo)?), compare(&v, &ev(hi)?)) {
                    (Some(Ordering::Less), _) | (_, Some(Ordering::Greater)) => Value::Bool(*neg),
                    (Some(_), Some(_)) => Value::Bool(!*neg),
                    _ => Value::Null,
                }
            }
            Expr::IsNull { e, neg } => Value::Bool(ev(e)?.is_null() != *neg),
            Expr::Cast(e, ty) => {
                let v = ev(e)?;
                match (ty, &v) {
                    (_, Value::Null) => Value::Null,
                    (Ty::Int, Value::Bool(b)) => Value::from(i64::from(*b)),
                    (Ty::Int, _) => int(&v).or_else(|| num(&v).filter(|f| (-TWO_63..TWO_63).contains(f)).map(|f| f as i64)).map(Value::from).ok_or_else(|| cast_failed(&v, *ty))?,
                    (Ty::Float, _) => num(&v).map(Value::from).ok_or_else(|| cast_failed(&v, *ty))?,
                    (Ty::Str, _) => Value::String(text(&v)),
                    (Ty::Bool, Value::Bool(_)) => v,
                    (Ty::Bool, _) => match text(&v).trim().to_ascii_lowercase().as_str() {
                        "true" => Value::Bool(true),
                        "false" => Value::Bool(false),
                        _ => return Err(cast_failed(&v, *ty)),
                    },
                }
            }
            Expr::Func(name, args) => {
                let args = args.iter().map(ev).collect::<Result<Vec<_>, _>>()?;
                let arg = |i: usize| args.get(i).cloned().unwrap_or(Value::Null);
                let s = || text(&arg(0));
                match name.as_str() {
                    "coalesce" => args.into_iter().find(|v| !v.is_null()).unwrap_or(Value::Null),
                    "nullif" => if compare(&arg(0), &arg(1)) == Some(Ordering::Equal) { Value::Null } else { arg(0) },
                    _ if arg(0).is_null() => Value::Null,
                    "lower" => Value::String(s().to_lowercase()),
                    "upper" => Value::String(s().to_uppercase()),
                    "trim" => Value::String(s().trim().to_owned()),
                    "char_length" | "character_length" => Value::from(s().chars().count()),
                    _ => {
                        // SUBSTRING counts characters from 1; a start before 1 shortens the length.
                        let start = int(&arg(1)).unwrap_or(1);
                        let len = if args.len() > 2 { int(&arg(2)).unwrap_or(0) } else { i64::MAX };
                        let end = start.saturating_add(len.max(0));
                        let (from, to) = (start.max(1) - 1, (end.max(1) - 1) as usize);
                        Value::String(s().chars().skip(from as usize).take(to.saturating_sub(from as usize)).collect())
                    }
                }
            }
        })
    }
}

/// What a query produces for one record: named columns, or the whole record for `SELECT *`.
enum Out {
    Named(Vec<(String, Value)>),
    Whole(Value),
}

struct Run {
    req: Request,
    /// CSV header names, once read.
    names: Vec<String>,
    /// Whether the first CSV record, which may be a header, is still to come.
    first: bool,
    accs: Vec<Acc>,
    emitted: u64,
    out: Vec<u8>,
    returned: u64,
}

#[derive(Default)]
struct Acc {
    count: u64,
    sum: Value,
    best: Value,
}

impl Run {
    fn done(&self) -> bool {
        self.req.query.aggs.is_empty() && self.req.query.limit.is_some_and(|l| self.emitted >= l)
    }

    fn record(&mut self, row: &Row) -> Result<(), S3Error> {
        let q = &self.req.query;
        if let Some(f) = &q.filter
            && !truthy(&q.eval(f, row, &[])?)
        {
            return Ok(());
        }
        if !q.aggs.is_empty() {
            for ((kind, arg), acc) in q.aggs.iter().zip(&mut self.accs) {
                let v = match arg {
                    Some(e) => q.eval(e, row, &[])?,
                    None => Value::Bool(true),
                };
                if v.is_null() {
                    continue;
                }
                acc.count += 1;
                match kind {
                    AggKind::Count => {}
                    AggKind::Sum | AggKind::Avg => {
                        let sum = if acc.sum.is_null() { arith(Op::Add, &Value::from(0), &v) } else { arith(Op::Add, &acc.sum, &v) };
                        if sum.is_null() {
                            return Err(bad("CastFailed", "SUM and AVG take numbers only, and a sum of integers must fit 64 bits"));
                        }
                        acc.sum = sum;
                    }
                    AggKind::Min | AggKind::Max => {
                        let better = if *kind == AggKind::Min { Ordering::Less } else { Ordering::Greater };
                        if acc.best.is_null() || compare(&v, &acc.best) == Some(better) {
                            acc.best = v;
                        }
                    }
                }
            }
            return Ok(());
        }
        let out = self.project(row, &[])?;
        self.write(out);
        self.emitted += 1;
        Ok(())
    }

    fn project(&self, row: &Row, aggs: &[Value]) -> Result<Out, S3Error> {
        let q = &self.req.query;
        if let [Proj::Star] = q.projs.as_slice() {
            return Ok(match row {
                Row::Csv { fields, names } => Out::Named(fields.iter().enumerate().map(|(i, f)| (names.get(i).cloned().unwrap_or_else(|| format!("_{}", i + 1)), Value::String(f.clone()))).collect()),
                Row::Columns { values, names } => Out::Named(names.iter().cloned().zip(values.iter().map(|v| (*v).clone())).collect()),
                Row::Json(v) => Out::Whole((*v).clone()),
                Row::None => Out::Named(Vec::new()),
            });
        }
        let mut cols = Vec::new();
        for p in &q.projs {
            match p {
                Proj::Star => return Err(bad("InvalidQuery", "* must be the only projection")),
                Proj::Expr(e, name) => cols.push((name.clone(), q.eval(e, row, aggs)?)),
            }
        }
        Ok(Out::Named(cols))
    }

    fn write(&mut self, out: Out) {
        let start = self.out.len();
        match &self.req.output {
            Output::Json { record } => {
                // Written by hand: serde_json's Map would sort the columns.
                let line = match out {
                    Out::Named(cols) => format!("{{{}}}", cols.iter().map(|(k, v)| format!("{}:{v}", Value::String(k.clone()))).collect::<Vec<_>>().join(",")),
                    Out::Whole(v) => v.to_string(),
                };
                self.out.extend_from_slice(line.as_bytes());
                self.out.extend_from_slice(record.as_bytes());
            }
            Output::Csv { delim, record, quote, always } => {
                let values = match out {
                    Out::Named(cols) => cols.into_iter().map(|(_, v)| v).collect(),
                    Out::Whole(Value::Object(m)) => m.into_iter().map(|(_, v)| v).collect(),
                    Out::Whole(Value::Array(a)) => a,
                    Out::Whole(v) => vec![v],
                };
                let mut line = String::new();
                for (i, v) in values.iter().enumerate() {
                    if i > 0 {
                        line += delim;
                    }
                    let t = text(v);
                    if *always || t.contains(delim.as_str()) || t.contains(*quote) || t.contains(['\n', '\r']) {
                        line.push(*quote);
                        line += &t.replace(*quote, &format!("{quote}{quote}"));
                        line.push(*quote);
                    } else {
                        line += &t;
                    }
                }
                line += record;
                self.out.extend_from_slice(line.as_bytes());
            }
        }
        self.returned += (self.out.len() - start) as u64;
    }

    /// Handles the complete records at the start of `buf` and returns how many bytes they took.
    /// With `last`, the rest of `buf` is the last record.
    fn feed(&mut self, buf: &[u8], last: bool) -> Result<usize, S3Error> {
        match self.req.input {
            Input::Csv { header, delim, quote, comment } => {
                let mut pos = 0;
                while !self.done() {
                    if comment.is_some() && buf.get(pos).copied() == comment {
                        match buf[pos..].iter().position(|b| *b == b'\n') {
                            Some(end) => pos += end + 1,
                            None if last => return Ok(buf.len()),
                            None => break,
                        }
                        continue;
                    }
                    let Some((fields, used)) = csv_record(&buf[pos..], delim, quote, last) else { break };
                    pos += used;
                    if fields.len() == 1 && fields[0].is_empty() {
                        continue;
                    }
                    if std::mem::take(&mut self.first) && header != Header::None {
                        if header == Header::Use {
                            self.names = fields;
                        }
                        continue;
                    }
                    let names = std::mem::take(&mut self.names);
                    let r = self.record(&Row::Csv { fields: &fields, names: &names });
                    self.names = names;
                    r?;
                }
                Ok(pos)
            }
            Input::Json => {
                let mut it = serde_json::Deserializer::from_slice(buf).into_iter::<Value>();
                let mut pos = 0;
                while !self.done() {
                    match it.next() {
                        Some(Ok(v)) => {
                            pos = it.byte_offset();
                            match v {
                                Value::Array(items) if self.req.query.elements => {
                                    for item in &items {
                                        if !self.done() {
                                            self.record(&Row::Json(item))?;
                                        }
                                    }
                                }
                                v => self.record(&Row::Json(&v))?,
                            }
                        }
                        Some(Err(e)) if e.is_eof() && !last => break,
                        Some(Err(e)) => return Err(bad("InvalidJsonType", format!("The JSON input is not valid: {e}"))),
                        None => break,
                    }
                }
                Ok(pos)
            }
            Input::Parquet => Err(S3Error::internal("Parquet rows come decoded, not as bytes")),
        }
    }

    /// The aggregate query's single record.
    fn finish(&mut self) -> Result<(), S3Error> {
        let q = &self.req.query;
        if q.aggs.is_empty() {
            return Ok(());
        }
        let values: Vec<Value> = q
            .aggs
            .iter()
            .zip(&self.accs)
            .map(|((kind, _), acc)| match kind {
                AggKind::Count => Value::from(acc.count),
                AggKind::Sum => acc.sum.clone(),
                AggKind::Avg => num(&acc.sum).map_or(Value::Null, |s| Value::from(s / acc.count as f64)),
                AggKind::Min | AggKind::Max => acc.best.clone(),
            })
            .collect();
        let out = self.project(&Row::None, &values)?;
        self.write(out);
        Ok(())
    }
}

/// Splits one CSV record off the front of `buf`: its fields and the bytes it took, newline
/// included. A record without its newline is only taken when it is the `last`.
fn csv_record(buf: &[u8], delim: u8, quote: u8, last: bool) -> Option<(Vec<String>, usize)> {
    if buf.is_empty() {
        return None;
    }
    let (mut fields, mut field, mut quoted, mut i) = (Vec::new(), Vec::new(), false, 0);
    let end = loop {
        let Some(&c) = buf.get(i) else {
            if !last {
                return None;
            }
            break i;
        };
        i += 1;
        match c {
            _ if quoted && c == quote => {
                if buf.get(i) == Some(&quote) {
                    field.push(quote);
                    i += 1;
                } else if buf.get(i).is_none() && !last {
                    return None; // the next chunk may start with the quote's twin
                } else {
                    quoted = false;
                }
            }
            _ if quoted => field.push(c),
            _ if c == quote => quoted = true,
            _ if c == delim => fields.push(String::from_utf8_lossy(&std::mem::take(&mut field)).into_owned()),
            b'\n' => break i,
            _ => field.push(c),
        }
    };
    if field.last() == Some(&b'\r') {
        field.pop();
    }
    fields.push(String::from_utf8_lossy(&field).into_owned());
    Some((fields, end))
}

fn message(headers: &[(&str, &str)], payload: &[u8]) -> Bytes {
    let mut h = Vec::new();
    for (k, v) in headers {
        h.push(k.len() as u8);
        h.extend_from_slice(k.as_bytes());
        h.push(7); // string
        h.extend_from_slice(&(v.len() as u16).to_be_bytes());
        h.extend_from_slice(v.as_bytes());
    }
    let total = 12 + h.len() + payload.len() + 4;
    let mut m = Vec::with_capacity(total);
    m.extend_from_slice(&(total as u32).to_be_bytes());
    m.extend_from_slice(&(h.len() as u32).to_be_bytes());
    let crc = crc_fast::checksum(CrcAlgorithm::Crc32IsoHdlc, &m) as u32;
    m.extend_from_slice(&crc.to_be_bytes());
    m.extend_from_slice(&h);
    m.extend_from_slice(payload);
    let crc = crc_fast::checksum(CrcAlgorithm::Crc32IsoHdlc, &m) as u32;
    m.extend_from_slice(&crc.to_be_bytes());
    m.into()
}

fn records_event(payload: &[u8]) -> Bytes {
    message(&[(":event-type", "Records"), (":content-type", "application/octet-stream"), (":message-type", "event")], payload)
}

fn gzip_error(e: io::Error) -> S3Error {
    bad("InvalidCompressionFormat", format!("The object is not valid gzip: {e}"))
}

/// The longest input record, as on S3.
const MAX_RECORD: usize = 1 << 20;

pub fn run(req: Request, mut body: Body) -> mpsc::Receiver<io::Result<Bytes>> {
    let (tx, rx) = mpsc::channel(4);
    tokio::spawn(async move {
        let mut run = Run::new(req);
        let mut gunzip = run.req.gzip.then(|| flate2::write::MultiGzDecoder::new(Vec::new()));
        let mut buf = Vec::new();
        let (mut scanned, mut processed) = (0u64, 0u64);
        let result: Result<(), S3Error> = async {
            loop {
                let chunk = match body.frame().await {
                    Some(f) => f.map_err(|e| S3Error::internal(format!("reading the object: {e}")))?.into_data().unwrap_or_default(),
                    None => break,
                };
                scanned += chunk.len() as u64;
                // Gzip input is inflated a slice at a time, so that a small, very compressible
                // chunk cannot fill memory: a slice of 8 KiB inflates to at most about 8 MiB.
                let pieces: Vec<&[u8]> = if gunzip.is_some() { chunk.chunks(8 << 10).collect() } else { vec![&chunk] };
                for piece in pieces {
                    let plain = match &mut gunzip {
                        Some(g) => {
                            g.write_all(piece).and_then(|()| g.flush()).map_err(gzip_error)?;
                            std::mem::take(g.get_mut())
                        }
                        None => piece.to_vec(),
                    };
                    processed += plain.len() as u64;
                    buf.extend_from_slice(&plain);
                    let used = run.feed(&buf, false)?;
                    buf.drain(..used);
                    // What stays is one unfinished record: bounded as on S3, so that a record
                    // without an end neither fills memory nor is parsed again for every chunk.
                    if buf.len() > MAX_RECORD {
                        return Err(bad("OverMaxRecordSize", "The length of a record in the input or result is greater than maxCharsPerRecord of 1 MB."));
                    }
                }
                if !run.flush(&tx).await || run.done() {
                    return Ok(());
                }
            }
            if let Some(g) = &mut gunzip {
                g.try_finish().map_err(gzip_error)?;
                processed += g.get_ref().len() as u64;
                buf.extend_from_slice(g.get_ref());
            }
            run.feed(&buf, true)?;
            run.finish()
        }
        .await;
        run.end(&tx, result, scanned, processed).await;
    });
    rx
}

/// A Parquet row group, decoded: its column names and rows, and the bytes read for it.
pub struct Rows {
    pub names: Vec<String>,
    pub rows: crate::parquet::Table,
    pub bytes: u64,
}

/// Like [`run`], for a Parquet object whose row groups come on `groups`.
pub fn run_rows(req: Request, mut groups: mpsc::Receiver<Result<Rows, S3Error>>) -> mpsc::Receiver<io::Result<Bytes>> {
    let (tx, rx) = mpsc::channel(4);
    tokio::spawn(async move {
        let mut run = Run::new(req);
        let mut scanned = 0u64;
        let result: Result<(), S3Error> = async {
            while let Some(group) = groups.recv().await {
                let group = group?;
                scanned += group.bytes;
                for row in group.rows.rows() {
                    if run.done() {
                        return Ok(());
                    }
                    run.record(&Row::Columns { values: &row, names: &group.names })?;
                    if !run.flush(&tx).await {
                        return Ok(());
                    }
                    tokio::task::consume_budget().await;
                }
            }
            run.finish()
        }
        .await;
        run.end(&tx, result, scanned, scanned).await;
    });
    rx
}

impl Run {
    fn new(req: Request) -> Run {
        let accs = req.query.aggs.iter().map(|_| Acc::default()).collect();
        Run { req, names: Vec::new(), first: true, accs, emitted: 0, out: Vec::new(), returned: 0 }
    }

    /// Sends the records gathered once there are 64 KiB; false if the client left.
    async fn flush(&mut self, tx: &mpsc::Sender<io::Result<Bytes>>) -> bool {
        !tx.is_closed() && (self.out.len() < 64 << 10 || tx.send(Ok(records_event(&std::mem::take(&mut self.out)))).await.is_ok())
    }

    /// Sends what is left, then the Stats and End events, or the error.
    async fn end(&mut self, tx: &mpsc::Sender<io::Result<Bytes>>, result: Result<(), S3Error>, scanned: u64, processed: u64) {
        let mut events = Vec::new();
        if !self.out.is_empty() {
            events.push(records_event(&self.out));
        }
        match result {
            Ok(()) => {
                let stats = format!("<Stats><BytesScanned>{scanned}</BytesScanned><BytesProcessed>{processed}</BytesProcessed><BytesReturned>{}</BytesReturned></Stats>", self.returned);
                events.push(message(&[(":event-type", "Stats"), (":content-type", "text/xml"), (":message-type", "event")], stats.as_bytes()));
                events.push(message(&[(":event-type", "End"), (":message-type", "event")], b""));
            }
            Err(e) => events.push(message(&[(":error-code", e.code), (":error-message", &e.message), (":message-type", "error")], b"")),
        }
        for e in events {
            if tx.send(Ok(e)).await.is_err() {
                break;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn select(sql: &str, input: &[u8], csv_in: Option<Header>, json_out: bool) -> Result<String, S3Error> {
        let input_kind = match csv_in {
            Some(header) => Input::Csv { header, delim: b',', quote: b'"', comment: Some(b'#') },
            None => Input::Json,
        };
        let output = if json_out { Output::Json { record: "\n".into() } } else { Output::Csv { delim: ",".into(), record: "\n".into(), quote: '"', always: false } };
        let query = parse_sql(sql)?;
        let accs = query.aggs.iter().map(|_| Acc::default()).collect();
        let mut run = Run { req: Request { query, input: input_kind, gzip: false, output }, names: Vec::new(), first: true, accs, emitted: 0, out: Vec::new(), returned: 0 };
        // Feed byte by byte, so every record is split across chunks.
        let mut buf = Vec::new();
        for b in input {
            buf.push(*b);
            let used = run.feed(&buf, false)?;
            buf.drain(..used);
        }
        run.feed(&buf, true)?;
        run.finish()?;
        Ok(String::from_utf8(run.out).unwrap())
    }

    const CSV: &[u8] = b"name,age,city\n# a 5\" comment\nAnn,31,\"Oslo, NO\"\r\nbob,25,Rome\n\"Cy \"\"C\"\"\",40,Oslo";

    #[test]
    fn deep_or_long_expressions_are_refused_not_overflowing() {
        let parses = |sql: String| parse_sql(&sql).is_ok();
        let parens = |n| format!("SELECT * FROM S3Object WHERE {}1 = 1{}", "(".repeat(n), ")".repeat(n));
        assert!(parses(parens(MAX_NEST - 1)));
        assert!(!parses(parens(MAX_NEST)));
        let chain = |n| format!("SELECT * FROM S3Object WHERE {}1 = {n}", "1 + ".repeat(n - 1));
        assert!(parses(chain(MAX_OPS - 1)));
        assert!(!parses(chain(MAX_OPS + 1)));
        for deep in [parens(50_000), format!("SELECT * FROM S3Object WHERE {}true", "NOT ".repeat(50_000)), format!("SELECT {}1 FROM S3Object", "-".repeat(50_000))] {
            assert!(!parses(deep));
        }
    }

    #[test]
    fn csv_queries() {
        let q = |sql| select(sql, CSV, Some(Header::Use), false).unwrap();
        assert_eq!(q("SELECT * FROM S3Object"), "Ann,31,\"Oslo, NO\"\nbob,25,Rome\n\"Cy \"\"C\"\"\",40,Oslo\n");
        assert_eq!(q("select s.name from s3object s where s.age > 30 and city like 'Oslo%'"), "Ann\n\"Cy \"\"C\"\"\"\n");
        assert_eq!(q("SELECT name FROM S3Object WHERE CAST(age AS INT) BETWEEN 25 AND 31 LIMIT 1"), "Ann\n");
        assert_eq!(q("SELECT COUNT(*), SUM(CAST(age AS INT)), AVG(age), MIN(name), MAX(age) FROM S3Object"), "3,96,32.0,Ann,40\n");
        assert_eq!(q("SELECT UPPER(_1) || '!', _2 * 2 FROM S3Object WHERE _3 IN ('Rome', 'Paris')"), "BOB!,50\n");
        assert_eq!(q("SELECT SUBSTRING(name FROM 2 FOR 2), CHAR_LENGTH(city) FROM S3Object WHERE name NOT LIKE '%b%' AND age <> 40"), "nn,8\n");
        for (unknown, rows) in [("age NOT IN (25, NULL)", ""), ("age IN (25, NULL)", "bob\n"), ("age NOT BETWEEN 30 AND NULL", "bob\n"), ("age BETWEEN 30 AND NULL", "")] {
            let sql = format!("SELECT name FROM S3Object WHERE {unknown}");
            assert_eq!(select(&sql, CSV, Some(Header::Use), false).unwrap(), rows, "{unknown}");
        }
        assert_eq!(select("SELECT _1 FROM S3Object", CSV, Some(Header::Ignore), false).unwrap(), "Ann\nbob\n\"Cy \"\"C\"\"\"\n");
        assert_eq!(select("SELECT s.name AS n, age FROM S3Object s LIMIT 1", CSV, Some(Header::Use), true).unwrap(), "{\"n\":\"Ann\",\"age\":\"31\"}\n");
    }

    #[test]
    fn json_queries() {
        let lines = b"{\"a\":1,\"b\":{\"c\":\"x\"},\"t\":[5,6]}\n{\"a\":2.5,\"b\":{\"c\":\"y\"}}\n{\"A\":3}";
        let q = |sql| select(sql, lines, None, true).unwrap();
        assert_eq!(q("SELECT * FROM S3Object s WHERE s.a < 2"), "{\"a\":1,\"b\":{\"c\":\"x\"},\"t\":[5,6]}\n");
        assert_eq!(q("SELECT s.b.c, s.t[1] AS second FROM S3Object s WHERE s.b IS NOT NULL"), "{\"c\":\"x\",\"second\":6}\n{\"c\":\"y\",\"second\":null}\n");
        assert_eq!(q("SELECT SUM(a), COUNT(a) FROM S3Object"), "{\"_1\":6.5,\"_2\":3}\n");
        assert_eq!(q("SELECT s.\"A\" FROM S3Object s WHERE s.\"A\" = 3"), "{\"A\":3}\n");
        let doc = b"[{\"k\":1},{\"k\":2}]";
        assert_eq!(select("SELECT s.k FROM S3Object[*] s WHERE s.k > 1", doc, None, false).unwrap(), "2\n");
        for sql in ["SELECT SUM(s.k) FROM S3Object s", "SELECT AVG(s.k) FROM S3Object s"] {
            assert!(select(sql, b"{\"k\":1}\n{\"k\":\"n/a\"}\n{\"k\":2}\n", None, true).is_err(), "{sql}: not the sum of the numbers after the text");
        }
    }

    #[test]
    fn errors() {
        let code = |sql| parse_sql(sql).unwrap_err().code;
        assert_eq!(code("SELECT FROM S3Object"), "ParseUnexpectedToken");
        assert_eq!(code("SELECT a FROM t"), "ParseUnexpectedToken");
        assert_eq!(code("SELECT a FROM S3Object WHERE COUNT(*) > 1"), "InvalidQuery");
        assert_eq!(code("SELECT nope(a) FROM S3Object"), "UnsupportedFunction");
        assert_eq!(select("SELECT CAST(name AS INT) FROM S3Object", CSV, Some(Header::Use), false).unwrap_err().code, "CastFailed");
        for number in ["'1e30'", "'9223372036854775808'", "'NaN'"] {
            assert_eq!(select(&format!("SELECT CAST({number} AS INT) FROM S3Object"), CSV, Some(Header::Use), false).unwrap_err().code, "CastFailed", "{number}");
        }
        assert!(like("abc", "a%c", None) && like("a%c", "a!%c", Some('!')) && !like("abc", "a_", None) && like("", "%", None));
    }

    #[tokio::test]
    async fn gzip_input() {
        let request = |compression| {
            parse_request(&format!("<SelectObjectContentRequest><Expression>SELECT s.name FROM S3Object s WHERE CAST(s.age AS INT) &gt; 30</Expression><ExpressionType>SQL</ExpressionType><InputSerialization><CompressionType>{compression}</CompressionType><CSV><FileHeaderInfo>USE</FileHeaderInfo></CSV></InputSerialization><OutputSerialization><CSV/></OutputSerialization></SelectObjectContentRequest>"))
        };
        let gzip = |data: &[u8]| {
            let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            e.write_all(data).unwrap();
            e.finish().unwrap()
        };
        let events = |object: Vec<u8>| async move {
            let mut rx = run(request("GZIP").unwrap(), crate::s3::full(object));
            let mut out = Vec::new();
            while let Some(e) = rx.recv().await {
                out.extend_from_slice(&e.unwrap());
            }
            String::from_utf8_lossy(&out).into_owned()
        };
        // Two members, as when gzip files are concatenated.
        let rows: String = (0..20_000).map(|i| format!("p{i},{}\n", i % 40)).collect();
        let mut object = gzip(format!("name,age\nann,31\n{rows}").as_bytes());
        object.extend(gzip(b"bob,25\ncy,40\n"));
        let out = events(object.clone()).await;
        assert!(out.contains("ann\n") && out.contains("p39\n") && out.contains("cy\n") && !out.contains("bob") && out.contains("End"), "{out}");
        assert!(out.contains(&format!("<BytesScanned>{}</BytesScanned>", object.len())));
        assert!(out.contains(&format!("<BytesProcessed>{}</BytesProcessed>", 16 + rows.len() + 13)));
        assert!(events(object[..object.len() - 3].to_vec()).await.contains("InvalidCompressionFormat"));
        assert!(events(b"name,age\nann,31\n".to_vec()).await.contains("InvalidCompressionFormat"));
        assert_eq!(request("BZIP2").err().unwrap().code, "NotImplemented");
        assert!(request("NONE").is_ok());
    }

    #[test]
    fn event_stream_frames() {
        // The empty End event from the AWS documentation's example.
        let m = message(&[(":event-type", "End"), (":message-type", "event")], b"");
        assert_eq!(u32::from_be_bytes(m[..4].try_into().unwrap()) as usize, m.len());
        assert_eq!(crc_fast::checksum(CrcAlgorithm::Crc32IsoHdlc, &m[..m.len() - 4]) as u32, u32::from_be_bytes(m[m.len() - 4..].try_into().unwrap()));
    }
}
