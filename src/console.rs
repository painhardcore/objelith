//! The web console under `/_console/` on the console's own port (`OBJELITH_CONSOLE_LISTEN`):
//! the files `bun run build` leaves in console/dist, embedded in the binary by build.rs with
//! brotli and gzip copies. They hold no secrets, so they are served to anyone; the page signs
//! its own requests with keys the user types in, which never leave the browser tab. Objects
//! open on the S3 port's origin, which holds no keys.

use hyper::header::{self, HeaderMap, HeaderValue};
use hyper::{Response, StatusCode};

use crate::s3::{Body, full};

struct Asset {
    name: &'static str,
    raw: &'static [u8],
    br: Option<&'static [u8]>,
    gz: Option<&'static [u8]>,
}

static ASSETS: &[Asset] = include!(concat!(env!("OUT_DIR"), "/console_assets.rs"));

const CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; \
                   object-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

fn mime(name: &str) -> &'static str {
    match name.rsplit('.').next() {
        Some("html") => "text/html; charset=utf-8",
        Some("js") => "text/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("json") => "application/json",
        Some("md") => "text/markdown; charset=utf-8",
        Some("woff2") => "font/woff2",
        _ => "application/octet-stream",
    }
}

fn accepts(headers: &HeaderMap, coding: &str) -> bool {
    headers.get_all(header::ACCEPT_ENCODING).iter().filter_map(|v| v.to_str().ok()).flat_map(|v| v.split(',')).any(|item| {
        let mut parts = item.split(';').map(str::trim);
        let q = parts.find_map(|p| p.strip_prefix("q=")).map_or(1.0, |q| q.parse().unwrap_or(0.0));
        item.split(';').next().is_some_and(|c| c.trim().eq_ignore_ascii_case(coding)) && q > 0.0
    })
}

pub fn serve(path: &str, headers: &HeaderMap) -> Option<Response<Body>> {
    let rest = path.strip_prefix("/_console")?;
    let res = Response::builder()
        .header(header::CONTENT_SECURITY_POLICY, CSP)
        .header(header::X_FRAME_OPTIONS, "DENY")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(header::REFERRER_POLICY, "no-referrer");
    let name = match rest.strip_prefix('/') {
        Some("") => Some("index.html"),
        Some(n) => Some(n),
        None => None,
    };
    let asset = name.and_then(|n| ASSETS.iter().find(|a| a.name == n));
    let res = match (rest, asset) {
        ("", _) => res.status(StatusCode::MOVED_PERMANENTLY).header(header::LOCATION, "/_console/").body(full("")),
        (_, Some(a)) => {
            // Bundled assets carry a content hash in their names, so a browser may keep them for good.
            let cache = if a.name.starts_with("assets/") { "public, max-age=31536000, immutable" } else { "no-cache" };
            let (coding, bytes) = match (a.br, a.gz) {
                (Some(b), _) if accepts(headers, "br") => (Some("br"), b),
                (_, Some(g)) if accepts(headers, "gzip") => (Some("gzip"), g),
                _ => (None, a.raw),
            };
            let res = res.header(header::CONTENT_TYPE, mime(a.name)).header(header::CACHE_CONTROL, cache).header(header::VARY, "Accept-Encoding");
            let res = match coding {
                Some(c) => res.header(header::CONTENT_ENCODING, HeaderValue::from_static(c)),
                None => res,
            };
            res.body(full(bytes))
        }
        (_, None) if name.is_some() && ASSETS.is_empty() => res
            .status(StatusCode::SERVICE_UNAVAILABLE)
            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(full("This objelith was built without its web console. Build it with `bun install && bun run build` in console/, then build objelith again.")),
        (_, None) => res.status(StatusCode::NOT_FOUND).header(header::CONTENT_TYPE, "text/plain; charset=utf-8").body(full("No such console file")),
    };
    Some(res.expect("console headers are static and valid"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn get(path: &str, encoding: &str) -> Response<Body> {
        let mut h = HeaderMap::new();
        h.insert(header::ACCEPT_ENCODING, HeaderValue::from_str(encoding).unwrap());
        serve(path, &h).unwrap()
    }

    #[test]
    fn serves_files_with_security_headers() {
        assert!(serve("/bucket/_console", &HeaderMap::new()).is_none());
        let r = get("/_console", "");
        assert_eq!((r.status(), r.headers()[header::LOCATION].to_str().unwrap()), (StatusCode::MOVED_PERMANENTLY, "/_console/"));
        assert_eq!(get("/_consolex", "").status(), StatusCode::NOT_FOUND);
        if ASSETS.is_empty() {
            assert_eq!(get("/_console/", "").status(), StatusCode::SERVICE_UNAVAILABLE);
            return;
        }
        let r = get("/_console/", "gzip, deflate, br");
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(r.headers()[header::CONTENT_TYPE], "text/html; charset=utf-8");
        assert_eq!(r.headers()[header::CACHE_CONTROL], "no-cache");
        assert!(r.headers()[header::CONTENT_SECURITY_POLICY].to_str().unwrap().contains("script-src 'self'"));
        assert_eq!(r.headers()[header::X_FRAME_OPTIONS], "DENY");
        assert_eq!(get("/_console/nope.js", "").status(), StatusCode::NOT_FOUND);
    }

    #[test]
    fn picks_an_encoding_the_browser_takes() {
        let Some(js) = ASSETS.iter().find(|a| a.name.ends_with(".js") && a.br.is_some() && a.gz.is_some()) else { return };
        let path = format!("/_console/{}", js.name);
        let coding = |enc: &str| get(&path, enc).headers().get(header::CONTENT_ENCODING).map(|v| v.to_str().unwrap().to_owned());
        assert_eq!(coding("gzip, deflate, br, zstd").as_deref(), Some("br"));
        assert_eq!(coding("gzip, deflate").as_deref(), Some("gzip"));
        assert_eq!(coding("br;q=0, gzip").as_deref(), Some("gzip"));
        assert_eq!(coding("identity"), None);
        assert_eq!(get(&path, "").headers()[header::CACHE_CONTROL], "public, max-age=31536000, immutable");
    }

    #[test]
    fn page_references_resolve() {
        let Some(index) = ASSETS.iter().find(|a| a.name == "index.html") else { return };
        let html = std::str::from_utf8(index.raw).unwrap();
        assert!(!html.contains("<script>") && !html.contains(" style="), "inline script or style breaks the CSP");
        for r in html.split('"').filter_map(|s| s.strip_prefix("/_console/")) {
            assert!(ASSETS.iter().any(|a| a.name == r), "index.html references {r}, which is not served");
        }
    }
}
