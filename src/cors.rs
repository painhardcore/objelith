use serde::{Deserialize, Serialize};

use crate::s3::{S3Error, tag, xml_tags, xml_unescape};

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub struct Rule {
    pub id: Option<String>,
    /// Each may contain one `*` wildcard.
    pub origins: Vec<String>,
    pub methods: Vec<String>,
    pub headers: Vec<String>,
    pub expose: Vec<String>,
    pub max_age: Option<u32>,
}

fn matches(pattern: &str, value: &str) -> bool {
    match pattern.split_once('*') {
        None => pattern == value,
        Some((pre, suf)) => value.len() >= pre.len() + suf.len() && value.starts_with(pre) && value.ends_with(suf),
    }
}

impl Rule {
    fn allows(&self, origin: &str, method: &str, headers: &[&str]) -> bool {
        self.origins.iter().any(|o| matches(o, origin))
            && self.methods.iter().any(|m| m == method)
            && headers.iter().all(|h| self.headers.iter().any(|a| matches(&a.to_ascii_lowercase(), &h.to_ascii_lowercase())))
    }
}

/// The CORS response headers for a request from `origin` that uses (or, in a preflight, asks
/// to use) `method` and `headers`, from the first rule that allows it. `None` if none does.
pub fn response_headers(rules: &[Rule], origin: &str, method: &str, headers: &[&str]) -> Option<Vec<(&'static str, String)>> {
    let rule = rules.iter().find(|r| r.allows(origin, method, headers))?;
    let allow_origin = if rule.origins.iter().any(|o| o == "*") { "*".to_owned() } else { origin.to_owned() };
    let mut out = vec![("access-control-allow-origin", allow_origin), ("access-control-allow-methods", rule.methods.join(", ")), ("vary", "Origin".to_owned())];
    if !headers.is_empty() {
        out.push(("access-control-allow-headers", headers.join(", ")));
    }
    if !rule.expose.is_empty() {
        out.push(("access-control-expose-headers", rule.expose.join(", ")));
    }
    if let Some(age) = rule.max_age {
        out.push(("access-control-max-age", age.to_string()));
    }
    Some(out)
}

pub fn parse(xml: &str) -> Result<Vec<Rule>, S3Error> {
    let mut rules = Vec::new();
    for r in xml_tags(xml, "CORSRule") {
        let all = |name| xml_tags(r, name).into_iter().map(|v| xml_unescape(v).map(|v| v.trim().to_owned())).collect::<Result<Vec<_>, _>>();
        let rule = Rule {
            id: all("ID")?.pop(),
            origins: all("AllowedOrigin")?,
            methods: all("AllowedMethod")?,
            headers: all("AllowedHeader")?,
            expose: all("ExposeHeader")?,
            max_age: all("MaxAgeSeconds")?.pop().map(|a| a.parse().map_err(|_| S3Error::malformed_xml())).transpose()?,
        };
        if rule.origins.is_empty() || rule.methods.is_empty() {
            return Err(S3Error::malformed_xml());
        }
        if let Some(m) = rule.methods.iter().find(|m| !["GET", "PUT", "HEAD", "POST", "DELETE"].contains(&m.as_str())) {
            return Err(S3Error::invalid_request(&format!("Found unsupported HTTP method in CORS config. Unsupported method is {m}")));
        }
        // Values end up in response headers.
        if rule.origins.iter().chain(&rule.methods).chain(&rule.headers).chain(&rule.expose).chain(&rule.id).any(|v| !v.bytes().all(|b| (b' '..=b'~').contains(&b))) {
            return Err(S3Error::invalid_request("CORS rules may only contain printable ASCII."));
        }
        if rule.origins.iter().chain(&rule.headers).any(|o| o.matches('*').count() > 1) {
            return Err(S3Error::invalid_request("An AllowedOrigin or AllowedHeader can contain at most one * wildcard."));
        }
        rules.push(rule);
    }
    if rules.is_empty() || rules.len() > 100 {
        return Err(S3Error::malformed_xml());
    }
    Ok(rules)
}

pub fn render(rules: &[Rule]) -> String {
    let mut x = String::from(r#"<CORSConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">"#);
    for r in rules {
        x += "<CORSRule>";
        if let Some(id) = &r.id {
            tag(&mut x, "ID", id);
        }
        for (name, values) in [("AllowedOrigin", &r.origins), ("AllowedMethod", &r.methods), ("AllowedHeader", &r.headers), ("ExposeHeader", &r.expose)] {
            values.iter().for_each(|v| tag(&mut x, name, v));
        }
        if let Some(age) = r.max_age {
            tag(&mut x, "MaxAgeSeconds", &age.to_string());
        }
        x += "</CORSRule>";
    }
    x + "</CORSConfiguration>"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rules_match_origins_methods_and_headers() {
        let xml = "<CORSConfiguration><CORSRule><AllowedOrigin>start*end</AllowedOrigin><AllowedMethod>GET</AllowedMethod><AllowedHeader>x-amz-*</AllowedHeader><MaxAgeSeconds>60</MaxAgeSeconds></CORSRule>\
                   <CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>PUT</AllowedMethod><AllowedMethod>POST</AllowedMethod></CORSRule></CORSConfiguration>";
        let rules = parse(xml).unwrap();
        assert_eq!(parse(&render(&rules)).unwrap(), rules);
        let get = |origin, headers: &[&str]| response_headers(&rules, origin, "GET", headers);
        assert_eq!(get("startend", &[]).unwrap()[0].1, "startend");
        assert!(get("start12end", &["X-Amz-Date"]).unwrap().contains(&("access-control-max-age", "60".into())));
        assert!(get("0start12end", &[]).is_none());
        assert!(get("startend", &["authorization"]).is_none(), "header not allowed");
        let put = response_headers(&rules, "anything", "PUT", &[]).unwrap();
        assert_eq!((put[0].1.as_str(), put[1].1.as_str()), ("*", "PUT, POST"));
        assert!(parse(&xml.replace("<AllowedMethod>GET", "<AllowedMethod>PATCH")).is_err());
    }
}
