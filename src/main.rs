mod access;
mod auth;
mod checksum;
mod compress;
mod cors;
mod erasure;
mod import;
mod lifecycle;
mod metrics;
mod notify;
mod raft;
mod s3;
mod segment;
mod policy;
mod post;
mod sse;
mod store;

use std::{error::Error, net::SocketAddr, path::PathBuf, sync::Arc};

use hyper::{server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::TcpListener;

fn env(name: &str) -> Result<String, String> {
    std::env::var(name).map_err(|_| format!("{name} must be set"))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("import") {
        if let Err(e) = import::run(&args[2..]).await {
            eprintln!("objelith import: {e}");
            std::process::exit(1);
        }
        return Ok(());
    }
    if args.len() < 2 {
        return Err("usage: objelith <disk>... | objelith import <source-url> <target-url> [bucket...]".into());
    }
    let paths: Vec<PathBuf> = args[1..].iter().map(PathBuf::from).collect();
    let parity = std::env::var("OBJELITH_PARITY").ok().map(|p| p.parse::<usize>()).transpose()?;
    let disks = Arc::new(erasure::Disks::open(paths, parity)?);
    let listen: SocketAddr = std::env::var("OBJELITH_LISTEN").as_deref().unwrap_or("0.0.0.0:9000").parse()?;
    let root = auth::Credentials { access_key: env("OBJELITH_ACCESS_KEY")?, secret_key: env("OBJELITH_SECRET_KEY")? };
    let users = auth::Users::load(root, std::env::var("OBJELITH_USERS_FILE").ok().as_deref())?;
    let cache_mib: usize = std::env::var("OBJELITH_CACHE_MIB").as_deref().unwrap_or("64").parse()?;
    let started = (s3::unix_ms() / 1000) as u64;
    let keys = sse::Keys::from_env()?;
    let webhooks = notify::Targets::from_env()?;
    let state = Arc::new(s3::State { store: store::Store::open(disks.clone(), cache_mib << 20)?, users, keys, started, webhooks });
    tokio::spawn(lifecycle::run(state.store.clone()));
    notify::spawn(state.store.clone(), &state.webhooks);
    let listener = TcpListener::bind(listen).await?;
    eprintln!("objelith: serving {} disks ({} data + {} parity shards) on {listen}", disks.len(), disks.data, disks.parity);
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(conn) => conn,
            Err(e) => {
                // Typically EMFILE; keep serving existing connections.
                eprintln!("objelith: accept: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                continue;
            }
        };
        let _ = stream.set_nodelay(true);
        let state = state.clone();
        tokio::spawn(async move {
            let svc = service_fn(move |mut req: hyper::Request<hyper::body::Incoming>| {
                // For aws:SourceIp in bucket policies.
                req.extensions_mut().insert(peer);
                s3::handle(state.clone(), req)
            });
            let conn = http1::Builder::new().timer(TokioTimer::new()).serve_connection(TokioIo::new(stream), svc);
            if let Err(e) = conn.await
                && !e.is_incomplete_message()
            {
                eprintln!("objelith: connection from {peer}: {e}");
            }
        });
    }
}
