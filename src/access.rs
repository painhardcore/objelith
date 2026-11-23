//! Access control lists. A bucket's owner, and the root user, may do anything to it; ACLs
//! decide what other users and anonymous callers may do. A bucket or version without an ACL of
//! its own has the default one: the bucket owner has full control.

use hyper::{HeaderMap, StatusCode};
use serde::{Deserialize, Serialize};

use crate::auth::Users;
use crate::s3::{S3Error, tag, xml_tags, xml_unescape};

const ALL_USERS: &str = "http://acs.amazonaws.com/groups/global/AllUsers";
const AUTHENTICATED_USERS: &str = "http://acs.amazonaws.com/groups/global/AuthenticatedUsers";
const LOG_DELIVERY: &str = "http://acs.amazonaws.com/groups/s3/LogDelivery";

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub enum Grantee {
    /// A user id, also shown as the display name.
    User(String),
    Group(String),
    /// Only in requests: [`resolve`] turns it into the user with that email address.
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

pub fn default_acl(owner: &str) -> Acl {
    vec![Grant { grantee: Grantee::User(owner.into()), perm: Perm::FullControl }]
}

/// Whether `acl` grants `perm` to `user` (`None`: anonymous). `None` for `acl` is the default
/// ACL, which grants others nothing; owners are not checked here. `public`: whether grants to
/// everyone and to all authenticated users count.
pub fn granted(acl: Option<&Acl>, user: Option<&str>, perm: Perm, public: bool) -> bool {
    acl.is_some_and(|a| {
        a.iter().any(|g| {
            (g.perm == perm || g.perm == Perm::FullControl)
                && match &g.grantee {
                    Grantee::Group(uri) => public && (uri == ALL_USERS || (uri == AUTHENTICATED_USERS && user.is_some())),
                    Grantee::User(id) => Some(id.as_str()) == user,
                    Grantee::Email(_) => false,
                }
        })
    })
}

pub fn grants_log_delivery(acl: Option<&Acl>) -> bool {
    acl.is_some_and(|a| a.iter().any(|g| matches!(g.perm, Perm::Write | Perm::FullControl) && matches!(&g.grantee, Grantee::Group(u) if u == LOG_DELIVERY)))
}

pub fn is_public(acl: Option<&Acl>) -> bool {
    acl.is_some_and(|a| a.iter().any(|g| matches!(&g.grantee, Grantee::Group(u) if u == ALL_USERS || u == AUTHENTICATED_USERS)))
}

pub fn canned(name: &str, owner: &str) -> Result<Acl, S3Error> {
    let group = |uri: &str, perm| Grant { grantee: Grantee::Group(uri.into()), perm };
    let mut acl = default_acl(owner);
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

pub fn from_headers(h: &HeaderMap, owner: &str) -> Result<Option<Acl>, S3Error> {
    let bad = || S3Error::invalid_argument("Invalid ACL header");
    let grant_headers = [("x-amz-grant-read", Perm::Read), ("x-amz-grant-write", Perm::Write), ("x-amz-grant-read-acp", Perm::ReadAcp), ("x-amz-grant-write-acp", Perm::WriteAcp), ("x-amz-grant-full-control", Perm::FullControl)];
    let has_grants = grant_headers.iter().any(|(n, _)| h.contains_key(*n));
    match (h.get("x-amz-acl"), has_grants) {
        (Some(_), true) => Err(S3Error::invalid_request("Specifying both Canned ACLs and Header Grants is not allowed")),
        (Some(v), false) => canned(v.to_str().map_err(|_| bad())?, owner).map(Some),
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
                        "id" => Grantee::User(value),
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

/// Checks that the users `acl` grants to exist, and replaces grants by email address with
/// grants to the user having it.
pub fn resolve(mut acl: Acl, users: &Users) -> Result<Acl, S3Error> {
    for g in &mut acl {
        match &g.grantee {
            Grantee::User(id) if users.by_id(id).is_none() => return Err(S3Error::invalid_argument("Invalid id")),
            Grantee::Email(e) => {
                let user = users.by_email(e).ok_or_else(|| S3Error::new(StatusCode::BAD_REQUEST, "UnresolvableGrantByEmailAddress", "The email address you provided does not match any account on record."))?;
                g.grantee = Grantee::User(user.id.clone());
            }
            _ => {}
        }
    }
    Ok(acl)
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
        } else if let Some(id) = first(g, "ID")?.filter(|id| !id.is_empty()) {
            Grantee::User(id)
        } else {
            return Err(S3Error::malformed_xml());
        };
        acl.push(Grant { grantee, perm });
    }
    Ok(acl)
}

/// Group grants come first, as on RGW: clients index into the list.
pub fn render(acl: Option<&Acl>, owner: &str) -> String {
    let default = default_acl(owner);
    let mut x = String::from(r#"<AccessControlPolicy xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Owner>"#);
    tag(&mut x, "ID", owner);
    tag(&mut x, "DisplayName", owner);
    x += "</Owner><AccessControlList>";
    let mut grants: Vec<&Grant> = acl.unwrap_or(&default).iter().collect();
    grants.sort_by_key(|g| !matches!(g.grantee, Grantee::Group(_)));
    for g in grants {
        x += r#"<Grant><Grantee xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" "#;
        match &g.grantee {
            Grantee::User(id) => {
                x += r#"xsi:type="CanonicalUser">"#;
                tag(&mut x, "ID", id);
                tag(&mut x, "DisplayName", id);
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
        let public = canned("public-read", "o").unwrap();
        assert!(granted(Some(&public), None, Perm::Read, true));
        assert!(!granted(Some(&public), None, Perm::Write, true));
        assert!(!granted(None, Some("u"), Perm::Read, true));
        let xml = render(Some(&public), "o");
        assert_eq!(render(Some(&parse(&xml).unwrap()), "o"), xml);
        assert!(xml.find("AllUsers") < xml.find("<ID>o</ID><DisplayName>o</DisplayName></Grantee>"), "group grants first");
        assert_eq!(parse(&render(Some(&vec![]), "o")).unwrap(), vec![]);
        let auth = canned("authenticated-read", "o").unwrap();
        assert!(granted(Some(&auth), Some("u"), Perm::Read, true) && !granted(Some(&auth), None, Perm::Read, true));

        let mut h = HeaderMap::new();
        h.insert("x-amz-grant-write", format!("uri=\"{ALL_USERS}\", id=\"someone\"").parse().unwrap());
        let acl = from_headers(&h, "o").unwrap().unwrap();
        assert!(granted(Some(&acl), None, Perm::Write, true));
        assert!(granted(Some(&acl), Some("someone"), Perm::Write, true) && !granted(Some(&acl), Some("someone"), Perm::Read, true));
        assert!(!granted(Some(&acl), None, Perm::Write, false) && granted(Some(&acl), Some("someone"), Perm::Write, false), "public grants ignored");
        h.insert("x-amz-acl", "private".parse().unwrap());
        assert!(from_headers(&h, "o").is_err(), "canned and grant headers together");

        let users = Users::load(crate::auth::Credentials { access_key: "k".into(), secret_key: "s".into() }, None).unwrap();
        let by = |grantee| resolve(vec![Grant { grantee, perm: Perm::Read }], &users).map_err(|e| e.code);
        assert_eq!(by(Grantee::User(crate::auth::ROOT.into())).unwrap()[0].grantee, Grantee::User(crate::auth::ROOT.into()));
        assert_eq!(by(Grantee::User("nobody".into())).unwrap_err(), "InvalidArgument");
        assert_eq!(by(Grantee::Email("x@y".into())).unwrap_err(), "UnresolvableGrantByEmailAddress");
    }
}
