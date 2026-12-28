//! Copy loop (Usenet -> 1Fichier): claims a copy task, downloads the NZB with
//! the lease, uploads the file as a guest and reports the staging link.

use crate::coordinated::CoordinatorClient;
use crate::nzb_source::NzbByteSource;
use crate::onefichier::{OneFichier, UploadError};
use reborn_core::ids::random_token;
use reborn_nntp::NntpConfig;
use reborn_nzb::{Nzb, published_file_name};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CopyAssignment {
    pub task_id: i64,
    pub catalog_file_id: i64,
    pub nzb_id: String,
    pub lease_token: String,
    pub lease_expires_at: i64,
    pub publish_name: String,
    pub size: i64,
    pub sha256: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CopyClaimResponse {
    pub assignment: Option<CopyAssignment>,
    pub retry_after_secs: u64,
}

/// Why a copy task did not finish.
enum Fail {
    /// The worker cannot continue now (IP lock, NNTP down): release the task.
    Worker(String),
    /// The task itself cannot be done (bad NZB, size mismatch).
    Permanent(String),
}

/// Runs copy tasks against a coordinator.
pub struct CopyRunner {
    pub client: Arc<CoordinatorClient>,
    pub nntp: NntpConfig,
    pub fallbacks: Vec<NntpConfig>,
    pub onefichier: OneFichier,
}

impl CopyRunner {
    /// Claims one task and runs it to the end. `Ok(false)` when there is none.
    pub async fn run_once(
        &self,
        stop: &tokio_util::sync::CancellationToken,
    ) -> Result<bool, String> {
        let claim = self.client.copy_claim().await.map_err(|e| e.to_string())?;
        let Some(a) = claim.assignment else {
            return Ok(false);
        };
        let renewer = {
            let client = Arc::clone(&self.client);
            let (id, token) = (a.task_id, a.lease_token.clone());
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    match client.copy_renew(id, &token).await {
                        Ok(_) => {}
                        // The lease is gone: stop renewing. A network error
                        // is worth another try.
                        Err(e) if e.to_string().contains("409") => break,
                        Err(_) => {}
                    }
                }
            })
        };
        let renewer = renewer;
        let out = tokio::select! {
            out = self.run_assignment(&a) => out,
            _ = stop.cancelled() => {
                renewer.abort();
                let _ = self
                    .client
                    .copy_fail(a.task_id, &a.lease_token, "worker stopped", true)
                    .await;
                return Ok(true);
            }
        };
        renewer.abort();
        match out {
            Ok(()) => Ok(true),
            Err(Fail::Worker(m)) => {
                let _ = self
                    .client
                    .copy_fail(a.task_id, &a.lease_token, &m, true)
                    .await;
                // Released: the caller waits before claiming again.
                Err(m)
            }
            Err(Fail::Permanent(m)) => {
                let _ = self
                    .client
                    .copy_fail(a.task_id, &a.lease_token, &m, false)
                    .await;
                Ok(true)
            }
        }
    }

    async fn run_assignment(&self, a: &CopyAssignment) -> Result<(), Fail> {
        let xml = self
            .client
            .copy_nzb(a.task_id, &a.lease_token)
            .await
            .map_err(|e| Fail::Worker(format!("copy nzb: {e}")))?;
        let nzb = Nzb::parse(&xml).map_err(|e| Fail::Permanent(format!("copy: bad nzb: {e}")))?;
        let file = nzb
            .files
            .into_iter()
            .find(|f| published_file_name(&f.subject) == a.publish_name)
            .ok_or_else(|| Fail::Permanent(format!("copy: {} not in the nzb", a.publish_name)))?;
        let (source, size, _name) =
            NzbByteSource::inspect_with_fallbacks(self.nntp.clone(), self.fallbacks.clone(), file)
                .await
                .map_err(|e| match e {
                    reborn_providers::SourceError::Gone(_)
                    | reborn_providers::SourceError::Changed => {
                        Fail::Permanent(format!("copy: article missing or changed: {e}"))
                    }
                    other => Fail::Worker(format!("copy source: {other}")),
                })?;
        if size != a.size as u64 {
            return Err(Fail::Permanent(format!("copy: size {size} != {}", a.size)));
        }
        let uploaded = self
            .onefichier
            .upload_guest(&source, size, &format!("{}.bin", random_token()))
            .await
            .map_err(|e| match e {
                UploadError::Worker(m) => Fail::Worker(m),
                UploadError::Permanent(m) => Fail::Permanent(m),
            })?;
        self.client
            .copy_report(
                a.task_id,
                &serde_json::json!({
                    "lease_token": a.lease_token,
                    "staging_url": uploaded.download,
                    "remove_code": uploaded.remove,
                    "size": uploaded.size,
                    "whirlpool": uploaded.whirlpool,
                }),
            )
            .await
            .map_err(|e| Fail::Worker(format!("copy report: {e}")))?;
        Ok(())
    }
}
