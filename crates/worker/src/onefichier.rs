//! 1Fichier guest upload for the copy loop: an upload server, a multipart
//! POST with a Content-Length and the link read from end.pl.

use bytes::Bytes;
use futures::StreamExt;
use reborn_core::ids::random_token;
use reborn_providers::ByteSource;
use reborn_providers::net_guard::{NetPolicy, guarded_client, guarded_upload_client};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// 1Fichier API v1.
pub const API: &str = "https://api.1fichier.com/v1";
/// Minimum time between two requests from one IP.
const GATE: Duration = Duration::from_millis(600);

/// Why an upload did not end.
#[derive(Debug, Clone)]
pub enum UploadError {
    /// The worker cannot continue right now (IP lock, 5xx, network).
    Worker(String),
    /// The file cannot be uploaded (bad source, size mismatch).
    Permanent(String),
}

impl UploadError {
    pub fn message(&self) -> &str {
        match self {
            UploadError::Worker(m) | UploadError::Permanent(m) => m,
        }
    }
}

/// What end.pl returned for the uploaded file.
#[derive(Debug, Clone)]
pub struct Uploaded {
    pub download: String,
    pub remove: String,
    pub size: u64,
    pub whirlpool: String,
}

pub struct OneFichier {
    api: reqwest::Client,
    upload: reqwest::Client,
    base: String,
    gate: Mutex<Option<Instant>>,
}

impl OneFichier {
    pub fn new(policy: NetPolicy) -> Result<Self, String> {
        let api = guarded_client(policy, reborn_providers::http::USER_AGENT)
            .map_err(|e| e.to_string())?;
        let upload = guarded_upload_client(policy, reborn_providers::http::USER_AGENT)
            .map_err(|e| e.to_string())?;
        Ok(Self {
            api,
            upload,
            base: API.to_string(),
            gate: Mutex::new(None),
        })
    }

    /// Overrides the API base (tests).
    pub fn with_base(mut self, base: &str) -> Self {
        self.base = base.trim_end_matches('/').to_string();
        self
    }

    /// 600 ms between two requests from the same IP.
    async fn gate(&self) {
        loop {
            let wait = {
                let mut g = self.gate.lock().unwrap();
                let now = Instant::now();
                match *g {
                    Some(last) if now.duration_since(last) < GATE => {
                        GATE - now.duration_since(last)
                    }
                    _ => {
                        *g = Some(now);
                        Duration::ZERO
                    }
                }
            };
            if wait.is_zero() {
                return;
            }
            tokio::time::sleep(wait).await;
        }
    }

    /// Uploads `source` (exactly `size` bytes) as a guest. `name` is the
    /// random remote filename.
    pub async fn upload_guest(
        &self,
        source: &dyn ByteSource,
        size: u64,
        name: &str,
    ) -> Result<Uploaded, UploadError> {
        // 1. Upload server.
        self.gate().await;
        let r = self
            .api
            .post(format!("{}/upload/get_upload_server.cgi", self.base))
            .json(&serde_json::json!({}))
            .send()
            .await
            .map_err(|e| UploadError::Worker(e.without_url().to_string()))?;
        if r.status().as_u16() == 429 || r.status().as_u16() == 403 {
            return Err(UploadError::Worker("1fichier: ip locked".into()));
        }
        if !r.status().is_success() {
            return Err(UploadError::Worker(format!(
                "1fichier get_upload_server: HTTP {}",
                r.status().as_u16()
            )));
        }
        let v: serde_json::Value = r
            .json()
            .await
            .map_err(|e| UploadError::Worker(e.to_string()))?;
        let host = v["url"].as_str().unwrap_or("").to_string();
        let server_id = v["id"].as_str().unwrap_or("").to_string();
        if host.is_empty() || server_id.is_empty() {
            return Err(UploadError::Worker(format!(
                "1fichier get_upload_server: {v}"
            )));
        }
        let host_base = if host.contains("://") {
            host.clone()
        } else {
            format!("https://{host}")
        };
        let upload_url = format!("{host_base}/upload.cgi?id={server_id}");

        // 2. The file as one multipart part with a Content-Length.
        let boundary = format!("----reborn{}", random_token());
        let head = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"file[]\"; filename=\"{name}\"\r\nContent-Type: application/octet-stream\r\n\r\n"
        );
        let tail = format!("\r\n--{boundary}--\r\n");
        let total = head.len() as u64 + size + tail.len() as u64;
        let opened = source.open(0).await.map_err(classify_source)?;
        // A source failure inside the stream is hidden by reqwest: keep it.
        let source_fail: Arc<Mutex<Option<(bool, String)>>> = Arc::new(Mutex::new(None));
        let sf = Arc::clone(&source_fail);
        let head_bytes = Bytes::from(head);
        let tail_bytes = Bytes::from(tail);
        let stream = futures::stream::once(async move { Ok::<_, std::io::Error>(head_bytes) })
            .chain(opened.stream.map(move |r| match r {
                Ok(b) => Ok(b),
                Err(e) => {
                    let permanent = !e.is_transient() && !e.is_account_problem();
                    *sf.lock().unwrap() = Some((permanent, e.to_string()));
                    Err(std::io::Error::other(e.to_string()))
                }
            }))
            .chain(futures::stream::once(async move { Ok(tail_bytes) }));
        self.gate().await;
        let r = self
            .upload
            .post(&upload_url)
            .header(
                reqwest::header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            )
            .header(reqwest::header::CONTENT_LENGTH, total)
            .body(reqwest::Body::wrap_stream(stream))
            .send()
            .await
            .map_err(|e| {
                if let Some((true, msg)) = source_fail.lock().unwrap().as_ref() {
                    return UploadError::Permanent(format!("copy source: {msg}"));
                }
                UploadError::Worker(e.without_url().to_string())
            })?;
        let status = r.status();
        if status.as_u16() == 429 || status.as_u16() == 403 {
            return Err(UploadError::Worker("1fichier: ip locked".into()));
        }
        if !(status.is_success() || status.as_u16() == 302) {
            return Err(UploadError::Worker(format!(
                "1fichier upload.cgi: HTTP {}",
                status.as_u16()
            )));
        }
        let xid = r
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|loc| loc.split("xid=").nth(1))
            .map(|x| x.split('&').next().unwrap_or(x).to_string())
            .unwrap_or_else(|| server_id.clone());

        // 3. end.pl: the link, the remove code and the whirlpool.
        self.gate().await;
        let r = self
            .api
            .get(format!("{host_base}/end.pl?xid={xid}"))
            .header("JSON", "1")
            .send()
            .await
            .map_err(|e| UploadError::Worker(e.without_url().to_string()))?;
        if !r.status().is_success() {
            return Err(UploadError::Worker(format!(
                "1fichier end.pl: HTTP {}",
                r.status().as_u16()
            )));
        }
        let v: serde_json::Value = r
            .json()
            .await
            .map_err(|e| UploadError::Worker(e.to_string()))?;
        let link = &v["links"][0];
        let download = link["download"].as_str().unwrap_or("").to_string();
        let remove = link["remove"].as_str().unwrap_or("").to_string();
        let got = link["size"]
            .as_str()
            .unwrap_or("0")
            .parse::<u64>()
            .unwrap_or(0);
        let whirlpool = link["whirlpool"].as_str().unwrap_or("").to_string();
        if download.is_empty() || remove.is_empty() {
            return Err(UploadError::Worker(format!("1fichier end.pl: {v}")));
        }
        if got != size {
            return Err(UploadError::Permanent(format!(
                "copy: end.pl size {got} != {size}"
            )));
        }
        Ok(Uploaded {
            download,
            remove,
            size: got,
            whirlpool,
        })
    }
}

fn classify_source(e: reborn_providers::SourceError) -> UploadError {
    if e.is_transient() || e.is_account_problem() {
        UploadError::Worker(format!("copy source: {e}"))
    } else {
        UploadError::Permanent(format!("copy source: {e}"))
    }
}
