//! Static website hosting: a bucket's website configuration names an index document and an
//! error document, or a host to redirect every request to. Sites are served to anyone, as
//! anonymous GETs, on `<bucket>.<OBJELITH_WEBSITE_DOMAIN>`.

use serde::{Deserialize, Serialize};

use crate::s3::{S3Error, XMLNS, tag, xml_tags, xml_unescape};

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq)]
pub enum Website {
    /// `index` is appended to paths ending in `/`; `error` is the key of the page served with
    /// 4xx errors.
    Site { index: String, error: Option<String> },
    /// Every request goes to the same path on `host`, by `protocol` (http by default).
    Redirect { host: String, protocol: Option<String> },
}

pub fn parse(xml: &str) -> Result<Website, S3Error> {
    let one = |within: &str, name| xml_tags(within, name).first().map(|v| xml_unescape(v).map(|v| v.trim().to_owned())).transpose();
    // Routing rules are refused, not served; add them when a site needs them.
    if xml.contains("<RoutingRules") {
        return Err(S3Error::not_implemented());
    }
    if let Some(r) = xml_tags(xml, "RedirectAllRequestsTo").first() {
        let host = one(r, "HostName")?.filter(|h| !h.is_empty()).ok_or_else(S3Error::malformed_xml)?;
        let protocol = one(r, "Protocol")?;
        if protocol.as_deref().is_some_and(|p| p != "http" && p != "https") {
            return Err(S3Error::invalid_argument("Invalid protocol, protocol can be http or https. If not defined the protocol will be selected automatically."));
        }
        // The host ends up in a Location header.
        if !host.bytes().all(|b| b.is_ascii_alphanumeric() || b"-.:[]".contains(&b)) || !xml_tags(xml, "IndexDocument").is_empty() {
            return Err(S3Error::invalid_argument("RedirectAllRequestsTo takes a host name and nothing else"));
        }
        return Ok(Website::Redirect { host, protocol });
    }
    let index = xml_tags(xml, "IndexDocument").first().map(|i| one(i, "Suffix")).transpose()?.flatten().ok_or_else(|| S3Error::invalid_argument("A value for IndexDocument Suffix must be provided if RedirectAllRequestsTo is empty"))?;
    if index.is_empty() || index.contains('/') {
        return Err(S3Error::invalid_argument("The IndexDocument Suffix is not well formed"));
    }
    let error = xml_tags(xml, "ErrorDocument").first().map(|e| one(e, "Key")).transpose()?.flatten().filter(|k| !k.is_empty());
    Ok(Website::Site { index, error })
}

pub fn render(w: &Website) -> String {
    let mut x = format!("<WebsiteConfiguration{XMLNS}>");
    match w {
        Website::Site { index, error } => {
            x += "<IndexDocument>";
            tag(&mut x, "Suffix", index);
            x += "</IndexDocument>";
            if let Some(e) = error {
                x += "<ErrorDocument>";
                tag(&mut x, "Key", e);
                x += "</ErrorDocument>";
            }
        }
        Website::Redirect { host, protocol } => {
            x += "<RedirectAllRequestsTo>";
            tag(&mut x, "HostName", host);
            if let Some(p) = protocol {
                tag(&mut x, "Protocol", p);
            }
            x += "</RedirectAllRequestsTo>";
        }
    }
    x + "</WebsiteConfiguration>"
}

pub fn bucket_of(host: &str, domain: &str) -> Option<String> {
    let host = host.rsplit_once(':').filter(|(_, p)| p.bytes().all(|b| b.is_ascii_digit())).map_or(host, |(h, _)| h).to_ascii_lowercase();
    let bucket = host.strip_suffix(domain)?.strip_suffix('.')?;
    (!bucket.is_empty() && bucket.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'.' || b == b'-')).then(|| bucket.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_renders_and_finds_buckets() {
        let x = r#"<WebsiteConfiguration><IndexDocument><Suffix>index.html</Suffix></IndexDocument><ErrorDocument><Key>404.html</Key></ErrorDocument></WebsiteConfiguration>"#;
        let site = parse(x).unwrap();
        assert_eq!(site, Website::Site { index: "index.html".into(), error: Some("404.html".into()) });
        assert_eq!(parse(&render(&site)).unwrap(), site);
        let r = parse("<WebsiteConfiguration><RedirectAllRequestsTo><HostName>example.com</HostName><Protocol>https</Protocol></RedirectAllRequestsTo></WebsiteConfiguration>").unwrap();
        assert_eq!(parse(&render(&r)).unwrap(), r);
        for bad in ["<WebsiteConfiguration/>", "<WebsiteConfiguration><IndexDocument><Suffix>a/b</Suffix></IndexDocument></WebsiteConfiguration>", "<WebsiteConfiguration><IndexDocument><Suffix>i</Suffix></IndexDocument><RoutingRules/></WebsiteConfiguration>"] {
            assert!(parse(bad).is_err(), "{bad}");
        }
        assert_eq!(bucket_of("Docs.Sites.Test:9000", "sites.test").as_deref(), Some("docs"));
        assert_eq!(bucket_of("www.example.com.sites.test", "sites.test").as_deref(), Some("www.example.com"));
        assert_eq!(bucket_of("sites.test", "sites.test"), None);
        assert_eq!(bucket_of("evilsites.test", "sites.test"), None);
        assert_eq!(bucket_of("a{b.sites.test", "sites.test"), None);
    }
}
