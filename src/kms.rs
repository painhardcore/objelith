//! HashiCorp Vault's Transit engine as the KMS: it wraps and unwraps data keys, so the keys that
//! protect them never leave Vault. Set `OBJELITH_KMS_VAULT_ENDPOINT` (`https://vault:8200`) and
//! either `..._TOKEN` or AppRole's `..._APPROLE_ID` and `..._APPROLE_SECRET`; optionally
//! `..._MOUNT` (the engine's path, `transit`), `..._NAMESPACE`, and `..._KEY`, the key SSE-S3
//! uses (`objelith-sse-s3`, created when first needed). An SSE-KMS key id names a Transit key,
//! which must exist.

use std::collections::HashSet;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use base64::{Engine, engine::general_purpose::STANDARD as B64};
use hyper::{Method, StatusCode};
use serde_json::{Value, json};

use crate::s3::S3Error;

enum Auth {
    Token(String),
    AppRole { role_id: String, secret_id: String },
}

pub struct Vault {
    endpoint: String,
    mount: String,
    namespace: Option<String>,
    pub sse_s3_key: String,
    auth: Auth,
    token: Mutex<Option<(String, Instant)>>,
    known: Mutex<HashSet<String>>,
}

fn ciphertexts(wrapped: &[&[u8]]) -> Result<Vec<String>, S3Error> {
    wrapped.iter().map(|w| std::str::from_utf8(w).map(str::to_owned).map_err(|_| S3Error::internal("a Vault-wrapped key that is not text"))).collect()
}

fn unavailable(e: impl std::fmt::Display) -> S3Error {
    S3Error::new(StatusCode::SERVICE_UNAVAILABLE, "KMS.KMSInternalException", format!("The KMS failed: {e}"))
}

pub fn not_found(key: &str) -> S3Error {
    S3Error::new(StatusCode::BAD_REQUEST, "KMS.NotFoundException", format!("The KMS has no key {key}"))
}

impl Vault {
    pub fn from_env() -> Result<Option<Vault>, String> {
        let var = |n: &str| std::env::var(format!("OBJELITH_KMS_VAULT_{n}")).ok().filter(|v| !v.is_empty());
        let Some(endpoint) = var("ENDPOINT") else { return Ok(None) };
        let auth = match (var("TOKEN"), var("APPROLE_ID"), var("APPROLE_SECRET")) {
            (Some(t), None, None) => Auth::Token(t),
            (None, Some(role_id), Some(secret_id)) => Auth::AppRole { role_id, secret_id },
            _ => return Err("Vault needs OBJELITH_KMS_VAULT_TOKEN, or OBJELITH_KMS_VAULT_APPROLE_ID and ..._APPROLE_SECRET".into()),
        };
        let sse_s3_key = var("KEY").unwrap_or_else(|| "objelith-sse-s3".into());
        if !is_path_segment(&sse_s3_key) {
            return Err(format!("OBJELITH_KMS_VAULT_KEY: {sse_s3_key} is not a key name: letters, digits, - _ and ."));
        }
        let mount = var("MOUNT").unwrap_or_else(|| "transit".into()).trim_matches('/').to_owned();
        Ok(Some(Vault { endpoint: endpoint.trim_end_matches('/').to_owned(), mount, namespace: var("NAMESPACE"), sse_s3_key, auth, token: Mutex::new(None), known: Mutex::new(HashSet::new()) }))
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    async fn token(&self, fresh: bool) -> Result<String, S3Error> {
        let (role_id, secret_id) = match &self.auth {
            Auth::Token(t) => return Ok(t.clone()),
            Auth::AppRole { role_id, secret_id } => (role_id, secret_id),
        };
        if !fresh && let Some((t, until)) = self.token.lock().expect("token lock").clone() && Instant::now() < until {
            return Ok(t);
        }
        let r = self.send(Method::POST, "auth/approle/login", None, Some(json!({"role_id": role_id, "secret_id": secret_id}))).await?;
        let auth = &r["auth"];
        let token = auth["client_token"].as_str().ok_or_else(|| unavailable("AppRole login gave no token"))?.to_owned();
        let lease = auth["lease_duration"].as_u64().unwrap_or(3600);
        *self.token.lock().expect("token lock") = Some((token.clone(), Instant::now() + Duration::from_secs(lease * 2 / 3)));
        Ok(token)
    }

    async fn send(&self, method: Method, path: &str, token: Option<&str>, body: Option<Value>) -> Result<Value, S3Error> {
        let url = format!("{}/v1/{path}", self.endpoint);
        let mut headers = Vec::new();
        if let Some(t) = token {
            headers.push(("x-vault-token", t));
        }
        if let Some(ns) = &self.namespace {
            headers.push(("x-vault-namespace", ns.as_str()));
        }
        let body = body.map(|b| ("application/json", b.to_string().into_bytes()));
        let r = crate::http::request(method, &url, &headers, body).await.map_err(unavailable)?;
        match r.status {
            s if s.is_success() => Ok(if r.body.is_empty() { Value::Null } else { r.json().map_err(unavailable)? }),
            StatusCode::NOT_FOUND => Err(S3Error::new(StatusCode::NOT_FOUND, "NotFound", r.text())),
            StatusCode::FORBIDDEN => Err(S3Error::new(StatusCode::FORBIDDEN, "KMS.AccessDeniedException", format!("Vault refused: {}", r.text()))),
            s => Err(unavailable(format!("Vault answered {s}: {}", r.text()))),
        }
    }

    async fn call(&self, method: Method, path: &str, body: Option<Value>) -> Result<Value, S3Error> {
        let token = self.token(false).await?;
        match self.send(method.clone(), &format!("{}/{path}", self.mount), Some(&token), body.clone()).await {
            Err(e) if e.code == "KMS.AccessDeniedException" && matches!(self.auth, Auth::AppRole { .. }) => {
                let token = self.token(true).await?;
                self.send(method, &format!("{}/{path}", self.mount), Some(&token), body).await
            }
            r => r,
        }
    }

    async fn require(&self, name: &str) -> Result<(), S3Error> {
        if !is_path_segment(name) {
            return Err(not_found(name));
        }
        if self.known.lock().expect("keys lock").contains(name) {
            return Ok(());
        }
        match self.call(Method::GET, &format!("keys/{name}"), None).await {
            Err(e) if e.code == "NotFound" && name == self.sse_s3_key => self.create(name).await?,
            Err(e) if e.code == "NotFound" => return Err(not_found(name)),
            r => drop(r?),
        }
        self.known.lock().expect("keys lock").insert(name.to_owned());
        Ok(())
    }

    /// `plaintext` wrapped with key `name`: Vault's ciphertext, `vault:v<version>:...`.
    pub async fn wrap(&self, name: &str, plaintext: &[u8]) -> Result<Vec<u8>, S3Error> {
        self.require(name).await?;
        let r = self.call(Method::POST, &format!("encrypt/{name}"), Some(json!({"plaintext": B64.encode(plaintext)}))).await?;
        Ok(r["data"]["ciphertext"].as_str().ok_or_else(|| unavailable("no ciphertext"))?.as_bytes().to_vec())
    }

    pub async fn unwrap(&self, name: &str, wrapped: &[u8]) -> Result<Vec<u8>, S3Error> {
        let ciphertext = std::str::from_utf8(wrapped).map_err(|_| S3Error::internal("a Vault-wrapped key that is not text"))?;
        let r = self.call(Method::POST, &format!("decrypt/{name}"), Some(json!({"ciphertext": ciphertext}))).await.map_err(|e| if e.code == "NotFound" { not_found(name) } else { e })?;
        B64.decode(r["data"]["plaintext"].as_str().ok_or_else(|| unavailable("no plaintext"))?).map_err(unavailable)
    }

    /// Each of `plaintexts` wrapped with key `name`, in one call.
    pub async fn wrap_many(&self, name: &str, plaintexts: &[Vec<u8>]) -> Result<Vec<Result<Vec<u8>, S3Error>>, S3Error> {
        self.require(name).await?;
        let answers = self.batch("encrypt", name, "plaintext", plaintexts.iter().map(|p| B64.encode(p)).collect()).await?;
        Ok(answers.into_iter().map(|a| a.map(String::into_bytes)).collect())
    }

    /// Each of `wrapped` unwrapped with key `name`, in one call.
    pub async fn unwrap_many(&self, name: &str, wrapped: &[&[u8]]) -> Result<Vec<Result<Vec<u8>, S3Error>>, S3Error> {
        let answers = self.batch("decrypt", name, "ciphertext", ciphertexts(wrapped)?).await?;
        Ok(answers.into_iter().map(|a| a.and_then(|p| B64.decode(p).map_err(unavailable))).collect())
    }

    /// Each of `wrapped` wrapped again with the newest version of key `name`, in one call and
    /// without leaving Vault.
    pub async fn rewrap_many(&self, name: &str, wrapped: &[&[u8]]) -> Result<Vec<Result<Vec<u8>, S3Error>>, S3Error> {
        let answers = self.batch("rewrap", name, "ciphertext", ciphertexts(wrapped)?).await?;
        Ok(answers.into_iter().map(|a| a.map(String::into_bytes)).collect())
    }

    /// Transit's `op` on each of `items`, given as `field`, in one call: Vault answers each with
    /// its plaintext (decrypt) or ciphertext, or its own error. Encrypt and decrypt answer 400
    /// when any item fails unless told otherwise; rewrap always answers per item.
    async fn batch(&self, op: &str, name: &str, field: &str, items: Vec<String>) -> Result<Vec<Result<String, S3Error>>, S3Error> {
        let n = items.len();
        let input: Vec<Value> = items.into_iter().map(|i| Value::Object(serde_json::Map::from_iter([(field.to_owned(), Value::String(i))]))).collect();
        let mut body = json!({"batch_input": input});
        if op != "rewrap" {
            body["partial_failure_response_code"] = json!(200);
        }
        let r = self.call(Method::POST, &format!("{op}/{name}"), Some(body)).await.map_err(|e| if e.code == "NotFound" { not_found(name) } else { e })?;
        let answer = if op == "decrypt" { "plaintext" } else { "ciphertext" };
        let results = r["data"]["batch_results"].as_array().filter(|a| a.len() == n).ok_or_else(|| unavailable("Vault did not answer each item of the batch"))?;
        Ok(results
            .iter()
            .map(|x| match x["error"].as_str().filter(|e| !e.is_empty()) {
                Some(e) => Err(unavailable(e)),
                None => x[answer].as_str().map(str::to_owned).ok_or_else(|| unavailable(format!("a batch result without its {answer}"))),
            })
            .collect())
    }

    pub async fn create(&self, name: &str) -> Result<(), S3Error> {
        if !is_path_segment(name) {
            return Err(S3Error::invalid_argument("Key names are letters, digits, - _ and ."));
        }
        self.call(Method::POST, &format!("keys/{name}"), Some(json!({"type": "aes256-gcm96"}))).await.map(drop)
    }

    /// Makes a new version of key `name` the one that wraps; older versions still unwrap.
    pub async fn rotate(&self, name: &str) -> Result<(), S3Error> {
        self.require(name).await?;
        self.call(Method::POST, &format!("keys/{name}/rotate"), None).await.map(drop)
    }

    /// Every key, with its newest version.
    pub async fn list(&self) -> Result<Vec<(String, u64)>, S3Error> {
        let names: Vec<String> = match self.call(Method::GET, "keys?list=true", None).await {
            Err(e) if e.code == "NotFound" => Vec::new(),
            r => r?["data"]["keys"].as_array().map(|k| k.iter().filter_map(|k| k.as_str().map(str::to_owned)).collect()).unwrap_or_default(),
        };
        let mut out = Vec::new();
        for n in names {
            let k = self.call(Method::GET, &format!("keys/{n}"), None).await?;
            out.push((n, k["data"]["latest_version"].as_u64().unwrap_or(1)));
        }
        Ok(out)
    }
}

fn is_path_segment(name: &str) -> bool {
    !name.is_empty() && name.len() <= 128 && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)) && name != "." && name != ".."
}
