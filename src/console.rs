//! The web console: one page and its scripts under `/_console/` on the console's own port
//! (`OBJELITH_CONSOLE_LISTEN`), embedded in the binary. The files hold no secrets, so they are
//! served to anyone; the page signs its own requests with keys the user types in, which never
//! leave the browser tab. Objects open on the S3 port's origin, which holds no keys.

use hyper::{Response, StatusCode, header};

use crate::s3::{Body, full};

const FILES: &[(&str, &str, &[u8])] = &[
    ("", "text/html; charset=utf-8", include_bytes!("console/index.html")),
    ("style.css", "text/css; charset=utf-8", include_bytes!("console/style.css")),
    ("app.js", "text/javascript; charset=utf-8", include_bytes!("console/app.js")),
    ("api.js", "text/javascript; charset=utf-8", include_bytes!("console/api.js")),
    ("sigv4.js", "text/javascript; charset=utf-8", include_bytes!("console/sigv4.js")),
    ("prom.js", "text/javascript; charset=utf-8", include_bytes!("console/prom.js")),
    ("icon.svg", "image/svg+xml", include_bytes!("console/icon.svg")),
];

/// Scripts and styles come only from these files; the page talks only to this server.
const CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self'; connect-src 'self'; \
                   object-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'";

pub fn serve(path: &str) -> Option<Response<Body>> {
    let rest = path.strip_prefix("/_console")?;
    let res = Response::builder()
        .header(header::CONTENT_SECURITY_POLICY, CSP)
        .header(header::X_FRAME_OPTIONS, "DENY")
        .header(header::X_CONTENT_TYPE_OPTIONS, "nosniff")
        .header(header::REFERRER_POLICY, "no-referrer")
        .header(header::CACHE_CONTROL, "no-cache");
    let file = rest.strip_prefix('/').and_then(|name| FILES.iter().find(|(n, ..)| *n == name));
    let res = match (rest, file) {
        ("", _) => res.status(StatusCode::MOVED_PERMANENTLY).header(header::LOCATION, "/_console/").body(full("")),
        (_, Some((_, mime, bytes))) => res.header(header::CONTENT_TYPE, *mime).body(full(*bytes)),
        (_, None) => res.status(StatusCode::NOT_FOUND).header(header::CONTENT_TYPE, "text/plain; charset=utf-8").body(full("No such console file")),
    };
    Some(res.expect("console headers are static and valid"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serves_files_with_security_headers() {
        assert!(serve("/bucket/_console").is_none());
        let r = serve("/_console").unwrap();
        assert_eq!((r.status(), r.headers()[header::LOCATION].to_str().unwrap()), (StatusCode::MOVED_PERMANENTLY, "/_console/"));
        let r = serve("/_console/").unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(r.headers()[header::CONTENT_TYPE], "text/html; charset=utf-8");
        assert!(r.headers()[header::CONTENT_SECURITY_POLICY].to_str().unwrap().contains("script-src 'self'"));
        assert_eq!(r.headers()[header::X_FRAME_OPTIONS], "DENY");
        assert_eq!(serve("/_console/app.js").unwrap().headers()[header::CONTENT_TYPE], "text/javascript; charset=utf-8");
        assert_eq!(serve("/_console/nope.js").unwrap().status(), StatusCode::NOT_FOUND);
        assert_eq!(serve("/_consolex").unwrap().status(), StatusCode::NOT_FOUND);
    }

    /// Every file the page and its modules reference is served, and no inline script slips in.
    #[test]
    fn references_resolve() {
        for (name, _, bytes) in FILES {
            let text = std::str::from_utf8(bytes).unwrap();
            for r in text.split(['"', '\'']).filter(|s| s.starts_with("./") || s.ends_with(".js") || s.ends_with(".css") || s.ends_with(".svg")) {
                let r = r.trim_start_matches("./");
                if !r.contains(['/', ' ', '$', '{']) && !r.is_empty() {
                    assert!(FILES.iter().any(|(n, ..)| *n == r), "{name} references {r}, which is not served");
                }
            }
        }
        let html = std::str::from_utf8(FILES[0].2).unwrap();
        assert!(!html.contains("<script>") && !html.contains(" style="), "inline script or style breaks the CSP");
    }
}
