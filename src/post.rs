//! Browser uploads: a POST to a bucket with a multipart/form-data body, authorized by a signed
//! policy document in the form instead of a signed request.

use std::collections::HashSet;
use std::ops::RangeInclusive;

use base64::{Engine, engine::general_purpose::STANDARD as B64};
use bytes::Bytes;
use hyper::StatusCode;
use serde_json::Value;

use crate::auth::{self, User, Users};
use crate::s3::{S3Error, parse_iso8601_ms};

// The file is buffered whole (after authorization); stream it if large browser
// uploads matter.
pub const MAX_FORM: usize = 64 << 20;
/// The most of a form read before it is authorized: its fields, which precede the file.
pub const MAX_FIELDS: usize = 1 << 20;

pub struct Form {
    /// Lowercased names, in order: S3 matches form field names case-insensitively.
    fields: Vec<(String, String)>,
    pub file: Bytes,
}

impl Form {
    pub fn get(&self, name: &str) -> Option<&str> {
        self.fields.iter().find(|(n, _)| n == name).map(|(_, v)| v.as_str())
    }

    pub fn fields(&self) -> &[(String, String)] {
        &self.fields
    }
}

fn find(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}

fn malformed() -> S3Error {
    S3Error::new(StatusCode::BAD_REQUEST, "MalformedPOSTRequest", "The body of your POST request is not well-formed multipart/form-data.")
}

type Fields = Vec<(String, String)>;

/// The fields of a multipart/form-data body up to its file, where the file's content starts,
/// and the delimiter that ends it; `None` if `body` ends before the file's content begins.
/// Fields after the file are ignored, as on S3, and `${filename}` in the key becomes the
/// file's name.
fn split(content_type: &str, body: &[u8]) -> Result<Option<(Fields, usize, String)>, S3Error> {
    let boundary = content_type.split(';').find_map(|p| p.trim().strip_prefix("boundary=")).map(|b| b.trim_matches('"')).filter(|b| !b.is_empty()).ok_or_else(malformed)?;
    let delim = format!("\r\n--{boundary}");
    // The first delimiter has no CRLF before it.
    let Some(first) = find(body, &delim.as_bytes()[2..]) else { return Ok(None) };
    let (mut pos, mut fields): (usize, Fields) = (first + delim.len() - 2, Vec::new());
    loop {
        if body.len() < pos + 2 {
            return Ok(None);
        }
        if !body[pos..].starts_with(b"\r\n") {
            return Err(S3Error::invalid_argument("POST requires exactly one file upload per request."));
        }
        let start = pos + 2;
        let Some(head_len) = find(&body[start..], b"\r\n\r\n") else { return Ok(None) };
        let head = std::str::from_utf8(&body[start..start + head_len]).map_err(|_| malformed())?;
        let content = start + head_len + 4;
        let disposition = head.lines().find_map(|l| l.split_once(':').filter(|(n, _)| n.trim().eq_ignore_ascii_case("content-disposition")).map(|(_, v)| v)).ok_or_else(malformed)?;
        let param = |p: &str| {
            let mut quoted = false;
            let mut params = disposition.split(|c| {
                quoted ^= c == '"';
                c == ';' && !quoted
            });
            params.find_map(|kv| kv.trim().strip_prefix(p)?.strip_prefix('=').map(|v| v.trim_matches('"').to_owned()))
        };
        let name = param("name").ok_or_else(malformed)?.to_ascii_lowercase();
        if name == "file" {
            if let (Some(file), Some((_, key))) = (param("filename"), fields.iter_mut().find(|(n, _)| n == "key")) {
                *key = key.replace("${filename}", &file);
            }
            return Ok(Some((fields, content, delim)));
        }
        let Some(len) = find(&body[content..], delim.as_bytes()) else { return Ok(None) };
        fields.push((name, String::from_utf8(body[content..content + len].to_vec()).map_err(|_| malformed())?));
        pos = content + len + delim.len();
    }
}

/// The form's fields, with an empty file, once `body` (a prefix of the form) reaches the file.
pub fn fields(content_type: &str, body: &[u8]) -> Result<Option<Form>, S3Error> {
    Ok(split(content_type, body)?.map(|(fields, _, _)| Form { fields, file: Bytes::new() }))
}

pub fn parse(content_type: &str, body: Bytes) -> Result<Form, S3Error> {
    let (fields, content, delim) = split(content_type, &body)?.ok_or_else(malformed)?;
    let end = content + find(&body[content..], delim.as_bytes()).ok_or_else(malformed)?;
    Ok(Form { fields, file: body.slice(content..end) })
}

pub fn check_length(range: &RangeInclusive<u64>, len: u64) -> Result<(), S3Error> {
    if len > *range.end() {
        return Err(S3Error::new(StatusCode::BAD_REQUEST, "EntityTooLarge", "Your proposed upload exceeds the maximum allowed size"));
    }
    if len < *range.start() {
        return Err(S3Error::new(StatusCode::BAD_REQUEST, "EntityTooSmall", "Your proposed upload is smaller than the minimum allowed size"));
    }
    Ok(())
}

fn invalid_policy(msg: &str) -> S3Error {
    S3Error::new(StatusCode::BAD_REQUEST, "InvalidPolicyDocument", format!("Invalid Policy: {msg}"))
}

fn policy_denied(msg: String) -> S3Error {
    S3Error::new(StatusCode::FORBIDDEN, "AccessDenied", format!("Invalid according to Policy: {msg}"))
}

/// Checks the form's signature over its policy, then the policy against the form's fields, and
/// returns the signer (`None` for an anonymous form, one without a policy) and the file lengths
/// the policy allows, for [`check_length`].
pub fn authorize<'a>(form: &Form, bucket: &str, users: &'a Users, now: i64) -> Result<(Option<&'a User>, RangeInclusive<u64>), S3Error> {
    let Some(policy) = form.get("policy") else { return Ok((None, 0..=u64::MAX)) };
    let user;
    let wrong_key = || S3Error::new(StatusCode::FORBIDDEN, "InvalidAccessKeyId", "The AWS Access Key Id you provided does not exist in our records.");
    if let Some(sig) = form.get("x-amz-signature") {
        if form.get("x-amz-algorithm") != Some("AWS4-HMAC-SHA256") {
            return Err(S3Error::invalid_argument("Only AWS4-HMAC-SHA256 is supported"));
        }
        let credential = form.get("x-amz-credential").ok_or_else(|| S3Error::invalid_argument("Missing x-amz-credential"))?;
        let mut parts = credential.split('/');
        let (key, date, region) = (parts.next(), parts.next(), parts.next());
        user = key.and_then(|k| users.get(k)).ok_or_else(wrong_key)?;
        let creds = &user.creds;
        let (Some(date), Some(region)) = (date, region) else { return Err(S3Error::invalid_argument("Malformed x-amz-credential")) };
        auth::check_mac(&auth::signing_key(&creds.secret_key, date, region), policy, sig)?;
    } else if let Some(sig) = form.get("signature") {
        user = form.get("awsaccesskeyid").and_then(|k| users.get(k)).ok_or_else(wrong_key)?;
        let creds = &user.creds;
        let sig = B64.decode(sig).map_err(|_| auth::mismatch())?;
        auth::check_mac_sha1(&creds.secret_key, policy, &sig)?;
    } else {
        return Err(S3Error::invalid_argument("POST requires a signature with its policy"));
    }

    let doc: Value = B64.decode(policy).ok().and_then(|d| serde_json::from_slice(&d).ok()).ok_or_else(|| invalid_policy("cannot decode the policy document"))?;
    let expiration = doc.get("expiration").and_then(Value::as_str).ok_or_else(|| invalid_policy("missing or malformed expiration"))?;
    if parse_iso8601_ms(expiration).ok_or_else(|| invalid_policy("invalid expiration"))? < now * 1000 {
        return Err(policy_denied("Policy expired.".into()));
    }
    let conditions = doc.get("conditions").and_then(Value::as_array).ok_or_else(|| invalid_policy("missing conditions"))?;
    let field = |name: &str| if name == "bucket" { bucket } else { form.get(name).unwrap_or("") };
    let (mut covered, mut lengths) = (HashSet::new(), 0..=u64::MAX);
    for c in conditions {
        let failed = || policy_denied(format!("Policy Condition failed: {c}"));
        match c {
            Value::Object(m) => {
                let [(name, want)] = m.iter().collect::<Vec<_>>()[..] else { return Err(invalid_policy("a condition object needs exactly one field")) };
                let (name, want) = (name.to_ascii_lowercase(), want.as_str().ok_or_else(|| invalid_policy("condition values must be strings"))?);
                if field(&name) != want {
                    return Err(failed());
                }
                covered.insert(name);
            }
            Value::Array(a) => match (a.first().and_then(Value::as_str).map(str::to_ascii_lowercase).as_deref(), a.len()) {
                (Some(op @ ("eq" | "starts-with")), 3) => {
                    let name = a[1].as_str().and_then(|n| n.strip_prefix('$')).ok_or_else(|| invalid_policy("condition fields start with $"))?.to_ascii_lowercase();
                    let want = a[2].as_str().ok_or_else(|| invalid_policy("condition values must be strings"))?;
                    let have = field(&name);
                    if !(if op == "eq" { have == want } else { have.starts_with(want) }) {
                        return Err(failed());
                    }
                    covered.insert(name);
                }
                (Some("content-length-range"), 3) => {
                    let (Some(min), Some(max)) = (a[1].as_u64(), a[2].as_u64()) else { return Err(invalid_policy("content-length-range needs two non-negative integers")) };
                    lengths = min..=max;
                }
                _ => return Err(invalid_policy("unknown condition")),
            },
            _ => return Err(invalid_policy("a condition must be an object or an array")),
        }
    }
    // Every field the client sets must be allowed by the policy, except the signature itself,
    // integrity checksums and x-ignore- fields.
    let exempt = |n: &str| ["policy", "signature", "awsaccesskeyid", "x-amz-signature"].contains(&n) || n.starts_with("x-ignore-") || n.starts_with("x-amz-checksum-");
    if let Some((name, _)) = form.fields.iter().find(|(n, _)| !exempt(n) && !covered.contains(n)) {
        return Err(policy_denied(format!("Extra input fields: {name}")));
    }
    Ok((Some(user), lengths))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn form(fields: &[(&str, &str)], file: &str) -> Bytes {
        let mut b = String::new();
        for (n, v) in fields {
            b += &format!("--XyZ\r\nContent-Disposition: form-data; name=\"{n}\"\r\n\r\n{v}\r\n");
        }
        b += &format!("--XyZ\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a.txt\"\r\nContent-Type: text/plain\r\n\r\n{file}\r\n--XyZ--\r\n");
        Bytes::from(b)
    }

    fn signed(policy: &str, extra: &[(&str, &str)]) -> Form {
        let p = B64.encode(policy);
        let key = aws_lc_rs::hmac::Key::new(aws_lc_rs::hmac::HMAC_SHA1_FOR_LEGACY_USE_ONLY, b"sk");
        let sig = B64.encode(aws_lc_rs::hmac::sign(&key, p.as_bytes()));
        let mut fields = vec![("KEY", "up/${filename}"), ("AWSAccessKeyId", "ak"), ("policy", p.as_str()), ("signature", sig.as_str())];
        fields.extend_from_slice(extra);
        parse("multipart/form-data; boundary=XyZ", form(&fields, "hello\r\nworld")).unwrap()
    }

    #[test]
    fn a_file_name_may_hold_semicolons() {
        let body = "--XyZ\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\n${filename}\r\n--XyZ\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a;b; c.txt\"\r\n\r\nx\r\n--XyZ--\r\n";
        assert_eq!(parse("multipart/form-data; boundary=XyZ", Bytes::from(body)).unwrap().get("key"), Some("a;b; c.txt"));
    }

    #[test]
    fn parses_and_checks_policies() {
        let creds = Users::load(auth::Credentials { access_key: "ak".into(), secret_key: "sk".into() }, None).unwrap();
        let ok = r#"{"expiration":"2099-01-01T00:00:00Z","conditions":[{"bucket":"b1"},["StArTs-WiTh","$KeY","up/"],["content-length-range",1,100]]}"#;
        let f = signed(ok, &[]);
        assert_eq!(f.get("key"), Some("up/a.txt"));
        assert_eq!(&f.file[..], b"hello\r\nworld");
        let (user, lengths) = authorize(&f, "b1", &creds, 0).unwrap();
        assert_eq!(user.map(|u| u.id.as_str()), Some(auth::ROOT));
        assert_eq!(lengths, 1..=100);
        let code = |f: &Form, bucket| authorize(f, bucket, &creds, 0).map(|(u, _)| u.map(|u| &u.id)).unwrap_err().code;
        assert_eq!(code(&f, "b2"), "AccessDenied");
        assert_eq!(code(&signed(ok, &[("x-amz-meta-a", "1")]), "b1"), "AccessDenied", "fields must be covered");
        authorize(&signed(ok, &[("x-ignore-a", "1")]), "b1", &creds, 0).unwrap();
        assert_eq!(check_length(&(1..=3), 12).unwrap_err().code, "EntityTooLarge");
        assert_eq!(check_length(&(1..=3), 0).unwrap_err().code, "EntityTooSmall");
        let whole = form(&[("key", "k")], "hello");
        for cut in [0, 10, whole.len() / 2] {
            assert!(fields("multipart/form-data; boundary=XyZ", &whole[..cut]).unwrap().is_none(), "a prefix without the file's start");
        }
        let at_file = whole.len() - "hello\r\n--XyZ--\r\n".len();
        assert_eq!(fields("multipart/form-data; boundary=XyZ", &whole[..at_file]).unwrap().unwrap().get("key"), Some("k"));
        let expired = ok.replace("2099", "2000");
        assert_eq!(authorize(&signed(&expired, &[]), "b1", &creds, 1 << 40).map(|(u, _)| u.map(|u| &u.id)).unwrap_err().code, "AccessDenied");
        assert_eq!(code(&signed(&ok.replace("conditions", "CONDITIONS"), &[]), "b1"), "InvalidPolicyDocument");
        let mut tampered = signed(ok, &[]);
        tampered.fields[2].1 = B64.encode(ok.replace("up/", ""));
        assert_eq!(code(&tampered, "b1"), "SignatureDoesNotMatch");
    }
}
