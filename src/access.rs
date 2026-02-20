//! Access control lists. objelith has one account, the owner, which may do anything; ACLs
//! decide what anonymous callers may do. A bucket or version without an ACL of its own has the
//! default one: the owner has full control.

use hyper::HeaderMap;
use serde::{Deserialize, Serialize};

use crate::s3::{S3Error, tag, xml_tags, xml_unescape};

pub const OWNER_ID: &str = "objelith";
const ALL_USERS: &str = "http://acs.amazonaws.com/groups/global/AllUsers";
const AUTHENTICATED_USERS: &str = "http://acs.amazonaws.com/groups/global/AuthenticatedUsers";
const LOG_DELIVERY: &str = "http://acs.amazonaws.com/groups/s3/LogDelivery";

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub enum Grantee {
    User { id: String, name: Option<String> },
    Group(String),
    Email(String),
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq)]
pub enum Perm {
    FullControl,
    Read,
    Write,
    ReadAcp,
    WriteAcp,
}

impl Perm {
    const ALL: [(Perm, &'static str); 5] = [(Perm::FullControl, "FULL_CONTROL"), (Perm::Read, "READ"), (Perm::Write, "WRITE"), (Perm::ReadAcp, "READ_ACP"), (Perm::WriteAcp, "WRITE_ACP")];

    fn name(self) -> &'static str {
        Perm::ALL.iter().find(|(p, _)| *p == self).expect("every permission is listed").1
    }

    fn parse(s: &str) -> Option<Perm> {
        Perm::ALL.iter().find(|(_, n)| *n == s).map(|(p, _)| *p)
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Grant {
    pub grantee: Grantee,
    pub perm: Perm,
}

pub type Acl = Vec<Grant>;

fn owner() -> Grantee {
    Grantee::User { id: OWNER_ID.into(), name: Some(OWNER_ID.into()) }
}

pub fn default_acl() -> Acl {
    vec![Grant { grantee: owner(), perm: Perm::FullControl }]
}

/// Whether `acl` (or the default, if `None`) lets anonymous callers do what `perm` needs.
pub fn anonymous_may(acl: Option<&Acl>, perm: Perm) -> bool {
    acl.is_some_and(|a| a.iter().any(|g| g.grantee == Grantee::Group(ALL_USERS.into()) && (g.perm == perm || g.perm == Perm::FullControl)))
}

/// Whether `acl` grants anything to everyone or to every authenticated AWS user.
pub fn is_public(acl: Option<&Acl>) -> bool {
    acl.is_some_and(|a| a.iter().any(|g| matches!(&g.grantee, Grantee::Group(u) if u == ALL_USERS || u == AUTHENTICATED_USERS)))
}

/// A canned ACL (`x-amz-acl`).
pub fn canned(name: &str) -> Result<Acl, S3Error> {
    let group = |uri: &str, perm| Grant { grantee: Grantee::Group(uri.into()), perm };
    let mut acl = default_acl();
    match name {
        "private" | "bucket-owner-read" | "bucket-owner-full-control" => {}
        "public-read" => acl.push(group(ALL_USERS, Perm::Read)),
        "public-read-write" => acl.extend([group(ALL_USERS, Perm::Read), group(ALL_USERS, Perm::Write)]),
        "authenticated-read" => acl.push(group(AUTHENTICATED_USERS, Perm::Read)),
        "log-delivery-write" => acl.extend([group(LOG_DELIVERY, Perm::Write), group(LOG_DELIVERY, Perm::ReadAcp)]),
        _ => return Err(S3Error::invalid_argument("Unknown canned ACL")),
    }
    Ok(acl)
}

pub fn from_headers(h: &HeaderMap) -> Result<Option<Acl>, S3Error> {
    let bad = || S3Error::invalid_argument("Invalid ACL header");
    let grant_headers = [("x-amz-grant-full-control", Perm::FullControl), ("x-amz-grant-read", Perm::Read), ("x-amz-grant-write", Perm::Write), ("x-amz-grant-read-acp", Perm::ReadAcp), ("x-amz-grant-write-acp", Perm::WriteAcp)];
    let has_grants = grant_headers.iter().any(|(n, _)| h.contains_key(*n));
    match (h.get("x-amz-acl"), has_grants) {
        (Some(_), true) => Err(S3Error::invalid_request("Specifying both Canned ACLs and Header Grants is not allowed")),
        (Some(v), false) => canned(v.to_str().map_err(|_| bad())?).map(Some),
        (None, false) => Ok(None),
        (None, true) => {
            let mut acl = Vec::new();
            for (name, perm) in grant_headers {
                let Some(v) = h.get(name) else { continue };
                // e.g. `id="abc", uri="http://acs.amazonaws.com/groups/global/AllUsers"`
                for g in v.to_str().map_err(|_| bad())?.split(',') {
                    let (kind, value) = g.trim().split_once('=').ok_or_else(bad)?;
                    let value = value.trim().trim_matches('"').to_owned();
                    let grantee = match kind.trim().to_ascii_lowercase().as_str() {
                        "id" => Grantee::User { name: (value == OWNER_ID).then(|| value.clone()), id: value },
                        "uri" => Grantee::Group(value),
                        "emailaddress" => Grantee::Email(value),
                        _ => return Err(bad()),
                    };
                    acl.push(Grant { grantee, perm });
                }
            }
            Ok(Some(acl))
        }
    }
}

pub fn parse(xml: &str) -> Result<Acl, S3Error> {
    let first = |x: &str, name| xml_tags(x, name).first().map(|v| xml_unescape(v.trim())).transpose();
    if !xml.contains("AccessControlPolicy") {
        return Err(S3Error::malformed_xml());
    }
    let mut acl = Vec::new();
    for g in xml_tags(xml, "Grant") {
        let perm = first(g, "Permission")?.and_then(|p| Perm::parse(&p)).ok_or_else(S3Error::malformed_xml)?;
        let grantee = if let Some(uri) = first(g, "URI")? {
            Grantee::Group(uri)
        } else if let Some(email) = first(g, "EmailAddress")? {
            Grantee::Email(email)
        } else if let Some(id) = first(g, "ID")? {
            Grantee::User { name: first(g, "DisplayName")?, id }
        } else {
            return Err(S3Error::malformed_xml());
        };
        acl.push(Grant { grantee, perm });
    }
    Ok(acl)
}

pub fn render(acl: Option<&Acl>) -> String {
    let default = default_acl();
    let mut x = format!(r#"<AccessControlPolicy xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Owner><ID>{OWNER_ID}</ID><DisplayName>{OWNER_ID}</DisplayName></Owner><AccessControlList>"#);
    for g in acl.unwrap_or(&default) {
        x += r#"<Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" "#;
        match &g.grantee {
            Grantee::User { id, name } => {
                x += r#"xsi:type="CanonicalUser">"#;
                tag(&mut x, "ID", id);
                if let Some(n) = name {
                    tag(&mut x, "DisplayName", n);
                }
            }
            Grantee::Group(uri) => {
                x += r#"xsi:type="Group">"#;
                tag(&mut x, "URI", uri);
            }
            Grantee::Email(e) => {
                x += r#"xsi:type="AmazonCustomerByEmail">"#;
                tag(&mut x, "EmailAddress", e);
            }
        }
        x += "</Grantee>";
        tag(&mut x, "Permission", g.perm.name());
        x += "</Grant>";
    }
    x + "</AccessControlList></AccessControlPolicy>"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canned_headers_and_xml() {
        let public = canned("public-read").unwrap();
        assert!(anonymous_may(Some(&public), Perm::Read));
        assert!(!anonymous_may(Some(&public), Perm::Write));
        assert!(!anonymous_may(None, Perm::Read));
        assert_eq!(parse(&render(Some(&public))).unwrap(), public);
        assert_eq!(parse(&render(Some(&vec![]))).unwrap(), vec![]);
        let mut h = HeaderMap::new();
        h.insert("x-amz-grant-write", format!("uri=\"{ALL_USERS}\", id=\"someone\"").parse().unwrap());
        let acl = from_headers(&h).unwrap().unwrap();
        assert!(anonymous_may(Some(&acl), Perm::Write));
        assert_eq!(acl[1].grantee, Grantee::User { id: "someone".into(), name: None });
        h.insert("x-amz-acl", "private".parse().unwrap());
        assert!(from_headers(&h).is_err(), "canned and grant headers together");
    }
}
