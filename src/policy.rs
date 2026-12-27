//! Bucket policies (the S3 subset of IAM policy documents) and public access blocks.

use std::net::IpAddr;

use hyper::{HeaderMap, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::s3::{S3Error, tag, xml_tags};

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Policy {
    /// The document as the client sent it, returned as is.
    pub raw: String,
    statements: Vec<Statement>,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Statement {
    deny: bool,
    /// Principal `*`.
    anyone: bool,
    /// The user ids the statement names, as `arn:aws:iam:::user/<id>`, `arn:aws:iam::<id>:root`,
    /// a canonical user id, or the bare id; and the services it names, as `service:<name>`.
    users: Vec<String>,
    actions: Vec<String>,
    resources: Vec<String>,
    conditions: Vec<Condition>,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
enum Op {
    Equals,
    EqualsIgnoreCase,
    Like,
    Null,
    Bool,
    Ip,
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
struct Condition {
    op: Op,
    negated: bool,
    if_exists: bool,
    /// Lowercased: condition keys are case-insensitive.
    key: String,
    values: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Effect {
    Allow,
    Deny,
    /// No statement applies.
    None,
}

pub struct Request<'a> {
    pub action: &'static str,
    /// `arn:aws:s3:::bucket` or `arn:aws:s3:::bucket/key`.
    pub resource: String,
    /// The caller's user id; `None` for anonymous callers.
    pub user: Option<&'a str>,
    pub headers: &'a HeaderMap,
    pub query: &'a [(String, String)],
    pub ip: Option<IpAddr>,
    /// The object's tags, for `s3:ExistingObjectTag/<key>`; looked up only for policies that
    /// use it (see `Policy::uses_object_tags`).
    pub tags: Option<&'a [(String, String)]>,
    /// For a service's request, the resource and account it acts for: `aws:SourceArn` and
    /// `aws:SourceAccount`.
    pub source: Option<(&'a str, &'a str)>,
    /// Asks whether requests not made yet could be allowed: an Allow applies if it may, and a
    /// Deny only if it must. A `resource` ending in `*` then stands for every one it begins.
    pub at_best: bool,
}

/// How a statement names a service principal (`{"Service": "<name>"}`) among its users: no user
/// id has a `:`.
const SERVICE: &str = "service:";
pub const LOG_DELIVERY: &str = "service:logging.s3.amazonaws.com";

const OBJECT_TAG: &str = "s3:existingobjecttag/";
/// The tags a request sets in `x-amz-tagging` (PutObject, CopyObject, CreateMultipartUpload).
const REQUEST_TAG: &str = "s3:requestobjecttag/";

/// Whether requests come over TLS: the server speaks HTTPS only, or HTTP only.
pub static SECURE_TRANSPORT: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Condition keys that, held to fixed values, keep a grant to everyone from being public, as AWS
/// defines it; `aws:sourceip` also needs ranges narrower than /8 (IPv4) or /32 (IPv6).
const FIXING_KEYS: &[&str] = &["aws:sourceip", "aws:sourcearn", "aws:sourcevpc", "aws:sourcevpce", "aws:sourceowner", "aws:sourceaccount", "aws:principalorgid", "aws:principalaccount", "aws:userid", "aws:username"];

impl Condition {
    fn fixes_caller(&self) -> bool {
        let narrow = |cidr: &str| match cidr.split_once('/') {
            None => true,
            Some((net, bits)) => bits.parse::<u32>().is_ok_and(|b| b >= if net.contains(':') { 32 } else { 8 }),
        };
        !self.negated
            && !self.if_exists
            && !self.values.is_empty()
            && FIXING_KEYS.contains(&self.key.as_str())
            && match self.op {
                Op::Ip => self.values.iter().all(|v| narrow(v)),
                Op::Equals | Op::EqualsIgnoreCase => self.values.iter().all(|v| !v.contains(['*', '?'])),
                _ => false,
            }
    }
}

impl Policy {
    pub fn uses_object_tags(&self) -> bool {
        self.statements.iter().flat_map(|s| &s.conditions).any(|c| c.key.starts_with(OBJECT_TAG))
    }
}

impl Request<'_> {
    fn value(&self, key: &str) -> Option<String> {
        self.look_up(key).unwrap_or(None)
    }

    /// A condition key's value in this request, `None` if absent; an error for keys objelith does
    /// not know.
    fn look_up(&self, key: &str) -> Result<Option<String>, UnknownKey> {
        let header = |name: &str| self.headers.get(name).and_then(|v| v.to_str().ok()).map(str::to_owned);
        if let Some(name) = key.strip_prefix("s3:").filter(|n| n.starts_with("x-amz-")) {
            return Ok(header(name));
        }
        let query = |name: &str| self.query.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.clone());
        Ok(match key {
            "s3:prefix" | "s3:delimiter" | "s3:max-keys" | "s3:versionid" => query(&key[3..]),
            "aws:sourceip" => self.ip.map(|ip| ip.to_string()),
            "aws:securetransport" => Some(SECURE_TRANSPORT.load(std::sync::atomic::Ordering::Relaxed).to_string()),
            "aws:useragent" => header("user-agent"),
            "aws:referer" => header("referer"),
            "aws:principaltype" => Some(if self.user.is_some() { "User" } else { "Anonymous" }.into()),
            "aws:username" | "aws:userid" => self.user.map(str::to_owned),
            "aws:sourcearn" => self.source.map(|s| s.0.to_owned()),
            "aws:sourceaccount" => self.source.map(|s| s.1.to_owned()),
            _ => {
                // The stored key is lowercased, so tag keys match ignoring case; keep
                // the key's case in `Condition` if tags differing only in case must be told apart.
                let tag = |tags: &[(String, String)], t: &str| tags.iter().find(|(k, _)| k.eq_ignore_ascii_case(t)).map(|(_, v)| v.clone());
                if let Some(t) = key.strip_prefix(OBJECT_TAG) {
                    self.tags.and_then(|tags| tag(tags, t))
                } else if let Some(t) = key.strip_prefix(REQUEST_TAG) {
                    // PutObjectTagging's tags, in its body, are not seen here, so the key
                    // is absent for it; read the body before authorizing to support that.
                    header("x-amz-tagging").and_then(|h| tag(&crate::auth::decode_query(&h.replace('+', "%20")), t))
                } else {
                    return Err(UnknownKey);
                }
            }
        })
    }
}

struct UnknownKey;

/// `*` matches any run of characters, `?` any one.
pub fn glob(pattern: &str, value: &str) -> bool {
    let (p, v): (Vec<char>, Vec<char>) = (pattern.chars().collect(), value.chars().collect());
    let (mut i, mut j, mut star, mut mark) = (0, 0, None, 0);
    while j < v.len() {
        if i < p.len() && (p[i] == '?' || p[i] == v[j]) {
            i += 1;
            j += 1;
        } else if i < p.len() && p[i] == '*' {
            star = Some(i);
            mark = j;
            i += 1;
        } else if let Some(s) = star {
            i = s + 1;
            mark += 1;
            j = mark;
        } else {
            return false;
        }
    }
    p[i..].iter().all(|&c| c == '*')
}

fn in_cidr(cidr: &str, ip: IpAddr) -> bool {
    let (net, bits) = cidr.split_once('/').unwrap_or((cidr, ""));
    let Ok(net) = net.parse::<IpAddr>() else { return false };
    let (net, ip, width) = match (net, ip) {
        (IpAddr::V4(n), IpAddr::V4(i)) => (u32::from(n) as u128, u32::from(i) as u128, 32),
        (IpAddr::V6(n), IpAddr::V6(i)) => (u128::from(n), u128::from(i), 128),
        _ => return false,
    };
    let bits: u32 = if bits.is_empty() { width } else { bits.parse().unwrap_or(u32::MAX) };
    if bits > width {
        return false;
    }
    let shift = width - bits;
    shift == width || (net >> shift) == (ip >> shift)
}

impl Condition {
    fn holds(&self, r: &Request) -> bool {
        let Some(v) = r.value(&self.key) else {
            // AWS: a missing key fails a condition, unless it is negated or IfExists.
            return match self.op {
                Op::Null => self.values.iter().any(|x| x == "true"),
                _ => self.if_exists || self.negated,
            };
        };
        let matched = self.values.iter().any(|x| match self.op {
            Op::Equals => *x == v,
            Op::EqualsIgnoreCase | Op::Bool => x.eq_ignore_ascii_case(&v),
            Op::Like => glob(x, &v),
            Op::Null => x == "false",
            Op::Ip => v.parse().is_ok_and(|ip| in_cidr(x, ip)),
        });
        matched != self.negated
    }
}

impl Statement {
    fn applies(&self, r: &Request) -> bool {
        // A service is allowed only by name, as `{"AWS": "*"}` names no service; a Deny to `*`
        // refuses it too.
        (self.anyone && (self.deny || !r.user.is_some_and(|u| u.starts_with(SERVICE))) || r.user.is_some_and(|u| self.users.iter().any(|p| p == u)))
            && self.actions.iter().any(|a| glob(a, &r.action.to_ascii_lowercase()))
            && self.resources.iter().any(|res| self.reaches(res, r))
            && if r.at_best { !self.deny || self.conditions.is_empty() } else { self.conditions.iter().all(|c| c.holds(r)) }
    }

    fn reaches(&self, pattern: &str, r: &Request) -> bool {
        match r.resource.strip_suffix('*').filter(|_| r.at_best) {
            None => glob(pattern, &r.resource),
            Some(start) if self.deny => pattern.ends_with('*') && glob(pattern, start),
            // A pattern with a slash names keys, and a bucket's name has none.
            Some(start) => may_match(pattern, start) && (start.contains('/') || !pattern.contains('/')),
        }
    }
}

/// Whether `pattern` matches some value that begins with `start`: up to its first `*`, or to the
/// end of `start`, the two must agree.
fn may_match(pattern: &str, start: &str) -> bool {
    let (head, open) = pattern.split_once('*').map_or((pattern, false), |(head, _)| (head, true));
    (open || head.chars().count() >= start.chars().count()) && head.chars().zip(start.chars()).all(|(p, c)| p == '?' || p == c)
}

impl Policy {
    pub fn evaluate(&self, r: &Request) -> Effect {
        let applying = self.statements.iter().filter(|s| s.applies(r));
        let mut effect = Effect::None;
        for s in applying {
            if s.deny {
                return Effect::Deny;
            }
            effect = Effect::Allow;
        }
        effect
    }

    fn check_supported(&self) -> Result<(), S3Error> {
        let any = Request { action: "", resource: String::new(), user: None, headers: &HeaderMap::new(), query: &[], ip: None, tags: None, source: None, at_best: false };
        let known = |k: &str| FIXING_KEYS.contains(&k) || any.look_up(k).is_ok();
        for s in &self.statements {
            if let Some(c) = s.conditions.iter().find(|c| !known(&c.key)) {
                return Err(malformed(&format!("Unknown condition key {}", c.key)));
            }
            if let Some(v) = s.resources.iter().chain(s.conditions.iter().flat_map(|c| &c.values)).find(|v| v.contains("${")) {
                return Err(malformed(&format!("Policy variables are not supported: {v}")));
            }
        }
        Ok(())
    }

    /// Whether the policy grants anything to everyone, unless conditions hold the callers to
    /// fixed sources or accounts (see `FIXING_KEYS`).
    pub fn is_public(&self) -> bool {
        self.statements.iter().any(|s| !s.deny && s.anyone && !s.conditions.iter().any(Condition::fixes_caller))
    }
}

fn malformed(msg: &str) -> S3Error {
    S3Error::new(StatusCode::BAD_REQUEST, "MalformedPolicy", msg)
}

/// A string, or an array of them; booleans and numbers become strings.
fn strings(v: Option<&Value>, field: &str) -> Result<Vec<String>, S3Error> {
    let one = |v: &Value| match v {
        Value::String(s) => Some(s.clone()),
        Value::Bool(_) | Value::Number(_) => Some(v.to_string()),
        _ => None,
    };
    let out = match v {
        Some(Value::Array(a)) => a.iter().map(one).collect::<Option<Vec<_>>>(),
        Some(v) => one(v).map(|s| vec![s]),
        None => None,
    };
    out.filter(|o| !o.is_empty()).ok_or_else(|| malformed(&format!("Policy has an invalid or missing {field}")))
}

fn conditions(c: &Map<String, Value>) -> Result<Vec<Condition>, S3Error> {
    let mut out = Vec::new();
    for (name, keys) in c {
        let base = name.strip_suffix("IfExists").unwrap_or(name);
        let (op, negated) = match base {
            "StringEquals" => (Op::Equals, false),
            "StringNotEquals" => (Op::Equals, true),
            "StringEqualsIgnoreCase" => (Op::EqualsIgnoreCase, false),
            "StringNotEqualsIgnoreCase" => (Op::EqualsIgnoreCase, true),
            "StringLike" => (Op::Like, false),
            "StringNotLike" => (Op::Like, true),
            "Null" => (Op::Null, false),
            "Bool" => (Op::Bool, false),
            "IpAddress" => (Op::Ip, false),
            // Like ArnLike, ArnEquals takes wildcards.
            "ArnLike" | "ArnEquals" => (Op::Like, false),
            "ArnNotLike" | "ArnNotEquals" => (Op::Like, true),
            "NotIpAddress" => (Op::Ip, true),
            _ => return Err(malformed(&format!("Unsupported condition operator {name}"))),
        };
        let keys = keys.as_object().ok_or_else(|| malformed("A condition operator needs an object of keys"))?;
        for (key, values) in keys {
            out.push(Condition { op, negated, if_exists: base != name, key: key.to_ascii_lowercase(), values: strings(Some(values), "condition value")? });
        }
    }
    Ok(out)
}

/// IAM policies every server has, by name.
pub const BUILTIN: &[(&str, &str)] = &[
    ("readonly", r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:Get*","s3:List*"],"Resource":["arn:aws:s3:::*"]}]}"#),
    ("readwrite", r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:*"],"Resource":["arn:aws:s3:::*"]}]}"#),
    ("writeonly", r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:PutObject","s3:AbortMultipartUpload","s3:ListMultipartUploadParts"],"Resource":["arn:aws:s3:::*"]}]}"#),
];

/// A bucket policy for `bucket`: its statements name principals and resources in the bucket.
pub fn parse(raw: &str, bucket: &str) -> Result<Policy, S3Error> {
    let p = parse_doc(raw, Some(bucket))?;
    p.check_supported()?;
    Ok(p)
}

/// An IAM policy, attached to users: its statements name no principal, and any S3 resources. One
/// stored by an older version may hold what [`parse_new_identity`] refuses.
pub fn parse_stored_identity(raw: &str) -> Result<Policy, S3Error> {
    parse_doc(raw, None)
}

pub fn parse_new_identity(raw: &str) -> Result<Policy, S3Error> {
    let p = parse_doc(raw, None)?;
    p.check_supported()?;
    Ok(p)
}

/// Parses and validates a policy for `bucket`. Elements objelith cannot enforce, such as
/// NotPrincipal or unknown condition operators, are refused rather than ignored.
fn parse_doc(raw: &str, bucket: Option<&str>) -> Result<Policy, S3Error> {
    if raw.len() > 20 << 10 {
        return Err(malformed("Policies must be smaller than 20 KB"));
    }
    let doc: Value = serde_json::from_str(raw).map_err(|_| malformed("Policies must be valid JSON"))?;
    let doc = doc.as_object().ok_or_else(|| malformed("Policies must be JSON objects"))?;
    if let Some(k) = doc.keys().find(|k| !["Version", "Id", "Statement"].contains(&k.as_str())) {
        return Err(malformed(&format!("Unknown policy element {k}")));
    }
    let statements = match doc.get("Statement") {
        Some(Value::Array(a)) if !a.is_empty() => a.iter().collect(),
        Some(s @ Value::Object(_)) => vec![s],
        _ => return Err(malformed("Missing required field Statement")),
    };
    let mut out = Vec::new();
    for s in statements {
        let s = s.as_object().ok_or_else(|| malformed("Statements must be JSON objects"))?;
        if let Some(k) = s.keys().find(|k| !["Sid", "Effect", "Principal", "Action", "Resource", "Condition"].contains(&k.as_str()) || (bucket.is_none() && *k == "Principal")) {
            return Err(malformed(&format!("Unsupported policy element {k}")));
        }
        let deny = match s.get("Effect").and_then(Value::as_str) {
            Some("Allow") => false,
            Some("Deny") => true,
            _ => return Err(malformed("Effect must be Allow or Deny")),
        };
        let principals = match s.get("Principal") {
            // An IAM policy applies to the users it is attached to.
            None if bucket.is_none() => vec!["*".to_owned()],
            Some(Value::String(p)) if p == "*" => vec!["*".to_owned()],
            // Other kinds, such as Federated, name no one objelith knows.
            Some(Value::Object(p)) if !p.is_empty() => {
                let mut all = Vec::new();
                for kind in ["AWS", "CanonicalUser"] {
                    all.extend(p.get(kind).map(|a| strings(Some(a), "Principal")).transpose()?.unwrap_or_default());
                }
                let services = p.get("Service").map(|s| strings(Some(s), "Principal")).transpose()?.unwrap_or_default();
                all.extend(services.into_iter().map(|s| format!("{SERVICE}{s}")));
                all
            }
            _ => return Err(malformed("Invalid principal in policy")),
        };
        let anyone = principals.iter().any(|p| p == "*");
        let user_id = |p: &String| match p.strip_prefix("arn:aws:iam:") {
            // arn:aws:iam:<region>:<account>:user/<id> or arn:aws:iam:<region>:<id>:root
            Some(rest) => rest.rsplit_once(":user/").map(|(_, u)| u.rsplit('/').next().unwrap_or(u).to_owned()).or_else(|| rest.strip_suffix(":root").map(|r| r.rsplit(':').next().unwrap_or("").to_owned())),
            None => Some(p.clone()),
        };
        let users = principals.iter().filter(|p| *p != "*").filter_map(user_id).filter(|u| !u.is_empty()).collect();
        let actions = strings(s.get("Action"), "Action")?.into_iter().map(|a| a.to_ascii_lowercase()).collect::<Vec<_>>();
        if actions.iter().any(|a| a != "*" && !a.starts_with("s3:")) {
            return Err(malformed("Policy has invalid action"));
        }
        let resources = strings(s.get("Resource"), "Resource")?;
        let names_bucket = |r: &String| r.strip_prefix("arn:aws:s3:::").is_some_and(|r| bucket.is_none_or(|b| glob(r.split('/').next().unwrap_or(""), b)));
        if !resources.iter().all(names_bucket) {
            return Err(malformed("Policy has invalid resource"));
        }
        let conditions = match s.get("Condition") {
            None => Vec::new(),
            Some(Value::Object(c)) => conditions(c)?,
            Some(_) => return Err(malformed("Condition must be an object")),
        };
        out.push(Statement { deny, anyone, users, actions, resources, conditions });
    }
    Ok(Policy { raw: raw.to_owned(), statements: out })
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, Default, PartialEq)]
pub struct PublicBlock {
    pub block_public_acls: bool,
    pub ignore_public_acls: bool,
    pub block_public_policy: bool,
    pub restrict_public_buckets: bool,
}

const BLOCK_FIELDS: [&str; 4] = ["BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets"];

impl PublicBlock {
    pub fn parse(xml: &str) -> Result<PublicBlock, S3Error> {
        if !xml.contains("PublicAccessBlockConfiguration") {
            return Err(S3Error::malformed_xml());
        }
        let [a, b, c, d] = BLOCK_FIELDS.map(|f| xml_tags(xml, f).first().is_some_and(|v| v.trim().eq_ignore_ascii_case("true")));
        Ok(PublicBlock { block_public_acls: a, ignore_public_acls: b, block_public_policy: c, restrict_public_buckets: d })
    }

    pub fn render(&self) -> String {
        let mut x = String::from(r#"<PublicAccessBlockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">"#);
        let values = [self.block_public_acls, self.ignore_public_acls, self.block_public_policy, self.restrict_public_buckets];
        for (f, v) in BLOCK_FIELDS.iter().zip(values) {
            tag(&mut x, f, if v { "true" } else { "false" });
        }
        x + "</PublicAccessBlockConfiguration>"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_grant_to_everyone_is_public_unless_held_to_fixed_callers() {
        let with = |cond: &str| parse(&format!(r#"{{"Statement":[{{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b1/*","Condition":{cond}}}]}}"#), "b1").unwrap().is_public();
        assert!(with(r#"{"StringLike":{"aws:UserAgent":"curl*"}}"#), "the user agent is the caller's to choose");
        assert!(with(r#"{"IpAddress":{"aws:SourceIp":"0.0.0.0/0"}}"#), "every address");
        assert!(with(r#"{"IpAddress":{"aws:SourceIp":["10.0.0.0/8","1.0.0.0/4"]}}"#), "one range wider than /8");
        assert!(with(r#"{"NotIpAddress":{"aws:SourceIp":"10.0.0.0/8"}}"#), "everywhere but a range");
        assert!(with(r#"{"StringLike":{"aws:SourceArn":"arn:*"}}"#), "a wildcard source");
        assert!(!with(r#"{"IpAddress":{"aws:SourceIp":["10.0.0.0/8","2001:db8::/32"]}}"#));
        assert!(!with(r#"{"StringEquals":{"aws:SourceVpc":"vpc-1"},"StringLike":{"aws:UserAgent":"*"}}"#));
        let req = Request { action: "s3:GetObject", resource: "arn:aws:s3:::b1/k".into(), user: None, headers: &HeaderMap::new(), query: &[], ip: None, tags: None, source: None, at_best: false };
        assert_eq!(req.value("aws:securetransport").as_deref(), Some("false"));
        SECURE_TRANSPORT.store(true, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(req.value("aws:securetransport").as_deref(), Some("true"));
        SECURE_TRANSPORT.store(false, std::sync::atomic::Ordering::Relaxed);
    }

    #[test]
    fn evaluates_statements_and_conditions() {
        let raw = r#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Principal":{"AWS":"*"},"Action":"s3:Get*","Resource":"arn:aws:s3:::b1/pub/*"},
            {"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b1/*","Condition":{"Null":{"s3:x-amz-server-side-encryption":"true"}}},
            {"Effect":"Deny","Principal":"*","Action":"*","Resource":"arn:aws:s3:::b1/*","Condition":{"NotIpAddress":{"aws:SourceIp":["10.0.0.0/8","::1/128"]}}}]}"#;
        let p = parse(raw, "b1").unwrap();
        assert!(p.is_public());
        let mut h = HeaderMap::new();
        let req = |action, key: &str, ip: &str, h: &HeaderMap| p.evaluate(&Request { action, resource: format!("arn:aws:s3:::b1/{key}"), user: None, headers: h, query: &[], ip: ip.parse().ok(), tags: None, source: None, at_best: false });
        assert_eq!(req("s3:GetObject", "pub/a", "10.1.2.3", &h), Effect::Allow);
        assert_eq!(req("s3:GetObject", "private/a", "10.1.2.3", &h), Effect::None);
        assert_eq!(req("s3:GetObject", "pub/a", "192.168.0.1", &h), Effect::Deny);
        assert_eq!(req("s3:GetObject", "pub/a", "::1", &h), Effect::Allow);
        assert_eq!(req("s3:PutObject", "x", "10.0.0.1", &h), Effect::Deny);
        h.insert("x-amz-server-side-encryption", "AES256".parse().unwrap());
        assert_eq!(req("s3:PutObject", "x", "10.0.0.1", &h), Effect::None);

        assert!(parse(&raw.replace("b1/pub", "b2/pub"), "b1").is_err(), "resource in another bucket");
        assert!(parse(&raw.replace("NotIpAddress", "NumericLessThan"), "b1").is_err(), "unsupported operator");
        assert!(parse(&raw.replace("\"Principal\":\"*\"", "\"NotPrincipal\":\"*\""), "b1").is_err());
        assert!(glob("a*b?c*", "aXXbYcZZ") && !glob("a*b?c", "abc"));

        let named = r#"{"Statement":{"Effect":"Allow","Principal":{"AWS":["arn:aws:iam:::user/alt","arn:aws:iam::bob:root"],"CanonicalUser":"carol"},"Action":"s3:ListBucket","Resource":"arn:aws:s3:::b1"}}"#;
        let p = parse(named, "b1").unwrap();
        assert!(!p.is_public());
        let as_user = |user| p.evaluate(&Request { action: "s3:ListBucket", resource: "arn:aws:s3:::b1".into(), user, headers: &h, query: &[], ip: None, tags: None, source: None, at_best: false });
        for u in ["alt", "bob", "carol"] {
            assert_eq!(as_user(Some(u)), Effect::Allow, "{u}");
        }
        assert_eq!(as_user(Some("dave")), Effect::None);
        assert_eq!(as_user(None), Effect::None);
    }

    #[test]
    fn the_logging_service_needs_a_statement_naming_it() {
        let policy = |principal: &str, arn_op: &str| {
            let raw = format!(
                r#"{{"Statement":[{{"Effect":"Allow","Principal":{principal},"Action":"s3:PutObject","Resource":"arn:aws:s3:::logs/log/","Condition":{{"{arn_op}":{{"aws:SourceArn":"arn:aws:s3:::src*"}},"StringEquals":{{"aws:SourceAccount":"acct"}}}}}}]}}"#
            );
            parse(&raw, "logs").unwrap()
        };
        let h = HeaderMap::new();
        let deliver = |p: &Policy, user, source| p.evaluate(&Request { action: "s3:PutObject", resource: "arn:aws:s3:::logs/log/".into(), user, headers: &h, query: &[], ip: None, tags: None, source, at_best: false });
        let service = r#"{"Service":"logging.s3.amazonaws.com"}"#;
        let p = policy(service, "ArnLike");
        assert!(!p.is_public());
        assert_eq!(deliver(&p, Some(LOG_DELIVERY), Some(("arn:aws:s3:::src1", "acct"))), Effect::Allow);
        assert_eq!(deliver(&p, Some(LOG_DELIVERY), Some(("arn:aws:s3:::other", "acct"))), Effect::None, "another source bucket");
        assert_eq!(deliver(&p, Some(LOG_DELIVERY), Some(("arn:aws:s3:::src1", "other"))), Effect::None, "another account");
        assert_eq!(deliver(&p, Some(LOG_DELIVERY), None), Effect::None, "no source");
        assert_eq!(deliver(&p, Some("logging.s3.amazonaws.com"), Some(("arn:aws:s3:::src1", "acct"))), Effect::None, "a user named like the service");
        assert_eq!(deliver(&policy(service, "ArnNotLike"), Some(LOG_DELIVERY), Some(("arn:aws:s3:::src1", "acct"))), Effect::None);
        assert_eq!(deliver(&policy(r#"{"AWS":"*"}"#, "ArnLike"), Some(LOG_DELIVERY), Some(("arn:aws:s3:::src1", "acct"))), Effect::None, "a grant to all users");
        assert_eq!(deliver(&policy(r#"{"Service":"other.amazonaws.com"}"#, "ArnLike"), Some(LOG_DELIVERY), Some(("arn:aws:s3:::src1", "acct"))), Effect::None);
        let deny = parse(r#"{"Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:*","Resource":"arn:aws:s3:::logs/*"}]}"#, "logs").unwrap();
        assert_eq!(deliver(&deny, Some(LOG_DELIVERY), Some(("arn:aws:s3:::src1", "acct"))), Effect::Deny, "a Deny to everyone");
    }

    #[test]
    fn existing_object_tags() {
        let raw = r#"{"Statement":{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b1/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/Security":"public"}}}}"#;
        let p = parse(raw, "b1").unwrap();
        assert!(p.uses_object_tags());
        let h = HeaderMap::new();
        let tags = |t: &[(&str, &str)]| t.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect::<Vec<_>>();
        let get = |t: Option<&[(String, String)]>| p.evaluate(&Request { action: "s3:GetObject", resource: "arn:aws:s3:::b1/k".into(), user: None, headers: &h, query: &[], ip: None, tags: t, source: None, at_best: false });
        assert_eq!(get(Some(&tags(&[("foo", "bar"), ("Security", "public")]))), Effect::Allow);
        assert_eq!(get(Some(&tags(&[("Security", "private")]))), Effect::None);
        assert_eq!(get(Some(&tags(&[("Security1", "public")]))), Effect::None, "another key");
        assert_eq!(get(None), Effect::None, "no tags");
        assert!(!parse(&raw.replace("ExistingObjectTag/Security", "x-amz-acl"), "b1").unwrap().uses_object_tags());
    }

    #[test]
    fn request_object_tags() {
        let policy = |key: &str, value: &str| {
            parse(&format!(r#"{{"Statement":{{"Effect":"Allow","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b1/*","Condition":{{"StringEquals":{{"s3:RequestObjectTag/{key}":"{value}"}}}}}}}}"#), "b1").unwrap()
        };
        let put = |p: &Policy, tagging: Option<&str>| {
            let mut h = HeaderMap::new();
            if let Some(t) = tagging {
                h.insert("x-amz-tagging", t.parse().unwrap());
            }
            p.evaluate(&Request { action: "s3:PutObject", resource: "arn:aws:s3:::b1/k".into(), user: Some("alt"), headers: &h, query: &[], ip: None, tags: None, source: None, at_best: false })
        };
        let p = policy("security", "public");
        assert_eq!(put(&p, Some("security=public")), Effect::Allow);
        assert_eq!(put(&p, Some("a=b&security=public")), Effect::Allow, "among other tags");
        assert_eq!(put(&p, Some("security=private")), Effect::None);
        assert_eq!(put(&p, Some("securityx=public")), Effect::None, "another key");
        assert_eq!(put(&p, None), Effect::None, "no tags");
        assert_eq!(put(&policy("s k", "a b"), Some("s%20k=a+b")), Effect::Allow, "matched decoded");
    }

    #[test]
    fn if_exists_matches_an_absent_key_and_checks_a_present_one() {
        let p = parse(r#"{"Statement":{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::b1/*","Condition":{"StringLikeIfExists":{"aws:Referer":"http://www.example.com/*"}}}}"#, "b1").unwrap();
        let get = |referer: Option<&str>| {
            let mut h = HeaderMap::new();
            if let Some(r) = referer {
                h.insert("referer", r.parse().unwrap());
            }
            p.evaluate(&Request { action: "s3:GetObject", resource: "arn:aws:s3:::b1/k".into(), user: None, headers: &h, query: &[], ip: None, tags: None, source: None, at_best: false })
        };
        assert_eq!(get(Some("http://www.example.com/index.html")), Effect::Allow);
        assert_eq!(get(Some("http://example.com")), Effect::None);
        assert_eq!(get(None), Effect::Allow, "no referer");
    }

    #[test]
    fn identity_policies() {
        let raw = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3:ListBucket"],"Resource":["arn:aws:s3:::logs","arn:aws:s3:::logs/*"]}]}"#;
        let p = parse_new_identity(raw).unwrap();
        let h = HeaderMap::new();
        let req = |action, resource: &str| p.evaluate(&Request { action, resource: resource.into(), user: Some("alice"), headers: &h, query: &[], ip: None, tags: None, source: None, at_best: false });
        assert_eq!(req("s3:GetObject", "arn:aws:s3:::logs/a"), Effect::Allow, "applies to whoever it is attached to");
        assert_eq!(req("s3:PutObject", "arn:aws:s3:::logs/a"), Effect::None);
        assert_eq!(req("s3:GetObject", "arn:aws:s3:::other/a"), Effect::None);
        assert!(parse_new_identity(&raw.replace(r#""Effect""#, r#""Principal":"*","Effect""#)).is_err(), "IAM policies name no principal");
        assert!(parse(raw, "logs").is_err(), "bucket policies need a principal");
        let limited = raw.replace(r#""Action""#, r#""Condition":{"StringLike":{"s3:prefix":"a/*"}},"Action""#);
        assert!(parse_new_identity(&limited).is_ok());
        for unsupported in [limited.replace("a/*", "${aws:username}/*"), limited.replace("s3:prefix", "s3:prefx"), raw.replace("logs/*", "${aws:username}/*")] {
            assert!(parse_stored_identity(&unsupported).is_ok(), "{unsupported}");
            assert_eq!(parse_new_identity(&unsupported).err().unwrap().code, "MalformedPolicy", "{unsupported}");
        }
        for (name, doc) in BUILTIN {
            assert!(parse_new_identity(doc).is_ok(), "{name}");
        }
    }
}
