//! One-off HTTP(S) requests to other services: an identity provider, a KMS, an ACME server.

use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{HeaderMap, Method, Request, StatusCode, Uri, header};
use hyper_util::rt::TokioIo;
use serde_json::Value;

use crate::tls;

pub struct Reply {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

impl Reply {
    pub fn json(&self) -> Result<Value, String> {
        serde_json::from_slice(&self.body).map_err(|e| format!("not JSON: {e}"))
    }

    /// The start of the body, for errors.
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body[..self.body.len().min(300)]).into_owned()
    }
}

/// Sends `body`, with its content type, to `url` over a new connection, and reads up to 1 MiB of
/// the answer, within 10 s.
pub async fn request(method: Method, url: &str, headers: &[(&str, &str)], body: Option<(&str, Vec<u8>)>) -> Result<Reply, String> {
    let go = async {
        let uri: Uri = url.parse().map_err(|e| format!("{e}"))?;
        let tls = match uri.scheme_str() {
            Some("https") => true,
            Some("http") => false,
            _ => return Err("not an http(s) URL".to_owned()),
        };
        let authority = uri.authority().ok_or("no host")?.clone();
        let stream = tls::connect(authority.host().trim_matches(['[', ']']), authority.port_u16().unwrap_or(if tls { 443 } else { 80 }), tls).await.map_err(|e| e.to_string())?;
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.map_err(|e| e.to_string())?;
        tokio::spawn(async move { drop(conn.await) });
        let mut req = Request::builder().method(method).uri(uri.path_and_query().map_or("/", |p| p.as_str())).header(header::HOST, authority.as_str()).header(header::USER_AGENT, concat!("objelith/", env!("CARGO_PKG_VERSION")));
        if !headers.iter().any(|(k, _)| k.eq_ignore_ascii_case("accept")) {
            req = req.header(header::ACCEPT, "application/json");
        }
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        let req = match body {
            Some((kind, b)) => req.header(header::CONTENT_TYPE, kind).body(Full::new(Bytes::from(b))),
            None => req.body(Full::new(Bytes::new())),
        }
        .map_err(|e| e.to_string())?;
        let res = sender.send_request(req).await.map_err(|e| e.to_string())?;
        let (parts, body) = res.into_parts();
        let body = Limited::new(body, 1 << 20).collect().await.map_err(|e| e.to_string())?.to_bytes();
        Ok(Reply { status: parts.status, headers: parts.headers, body })
    };
    tokio::time::timeout(Duration::from_secs(10), go).await.unwrap_or_else(|_| Err("no answer within 10 s".to_owned())).map_err(|e| format!("{url}: {e}"))
}
