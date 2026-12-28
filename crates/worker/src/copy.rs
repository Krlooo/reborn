//! Copy loop (Usenet -> 1Fichier): claims a copy task, checks that every
//! article of the file is there (or rebuilds it with PAR2), uploads it as a
//! guest and reports the link.

use crate::coordinated::{CoordError, CoordinatorClient};
use crate::nzb_repair::NzbRepair;
use crate::nzb_source::NzbFetch;
use crate::onefichier::{OneFichier, UploadError};
use crate::runner::WorkerError;
use reborn_core::ids::random_name_id;
use reborn_nntp::NntpConfig;
use reborn_nzb::{Nzb, published_file_name};
use reborn_transfer::naming::choose_publish_name;
use serde::Deserialize;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Deserialize)]
pub struct CopyAssignment {
    pub task_id: i64,
    pub lease_token: String,
    /// The file of the NZB to upload: it can hold several.
    pub publish_name: String,
    pub size: u64,
    pub sha256: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct CopyClaimResponse {
    pub assignment: Option<CopyAssignment>,
}

/// Runs copy tasks against a coordinator.
pub struct CopyRunner {
    pub client: Arc<CoordinatorClient>,
    pub nntp: NntpConfig,
    /// Other download accounts, asked for the articles `nntp` lacks.
    pub fallbacks: Vec<NntpConfig>,
    pub fetch: NzbFetch,
    pub onefichier: OneFichier,
    pub renew_every: Duration,
    /// How long a second of the waits between tries lasts (tests shorten it).
    pub second: Duration,
}

/// Seconds before each try of a request the task cannot go on without.
const TRIES: [u32; 5] = [0, 1, 5, 15, 60];

/// The task is not ours any more, or this worker is not accepted. Any other
/// HTTP answer is worth another try, also a 404: a proxy gives it while the
/// coordinator restarts.
fn lost(e: &CoordError) -> bool {
    match e {
        CoordError::Http(m) => m == "HTTP 409" || m == "lease_lost",
        _ => true,
    }
}

impl CopyRunner {
    /// Claims one task and runs it to the end. `Ok(false)` when there is
    /// none; an error when the caller has to wait before asking again, or
    /// stop if it is an account problem.
    pub async fn run_once(&self, stop: &CancellationToken) -> Result<bool, WorkerError> {
        let claim = match self.client.copy_claim().await {
            Ok(claim) => claim,
            // An older coordinator has no copy queue.
            Err(CoordError::Http(m)) if m == "HTTP 404" => return Ok(false),
            Err(e) => return Err(WorkerError::Other(e.to_string())),
        };
        let Some(a) = claim.assignment else {
            return Ok(false);
        };
        let out = tokio::select! {
            out = self.run_assignment(&a) => out,
            // Not ours any more: there is nobody to tell.
            _ = self.hold_lease(&a) => {
                return Err(WorkerError::Other("the copy lost its lease".into()));
            }
            _ = stop.cancelled() => Err(UploadError::Worker("worker stopped".into())),
        };
        let Err(e) = out else {
            return Ok(true);
        };
        let release = !matches!(e, UploadError::Task(_));
        let message = reborn_core::redact(e.message());
        tracing::warn!(task = a.task_id, release, error = %message, "copy failed");
        let told = self
            .client
            .copy_fail(a.task_id, &a.lease_token, &message, release)
            .await;
        if let Err(e) = told {
            tracing::warn!(task = a.task_id, error = %e, "the coordinator does not know");
        }
        match e {
            UploadError::Task(_) => Ok(true),
            UploadError::Worker(_) => Err(WorkerError::Other(message)),
            UploadError::Account(_) => Err(WorkerError::AccountProblem(message)),
        }
    }

    /// Renews the lease while the task runs. Ends when it is lost.
    async fn hold_lease(&self, a: &CopyAssignment) {
        loop {
            tokio::time::sleep(self.renew_every).await;
            let renewed = self.client.copy_renew(a.task_id, &a.lease_token).await;
            if renewed.is_err_and(|e| lost(&e)) {
                return;
            }
        }
    }

    /// The task's NZB. It may be gone for good, so in the end it spends an
    /// attempt, but slowly: an outage must not go through the whole queue.
    async fn nzb(&self, a: &CopyAssignment) -> Result<Vec<u8>, UploadError> {
        let mut last = String::new();
        for wait in TRIES {
            tokio::time::sleep(self.second * wait).await;
            match self.client.copy_nzb(a.task_id, &a.lease_token).await {
                Ok(xml) => return Ok(xml),
                Err(e) => {
                    last = e.to_string();
                    if lost(&e) {
                        break;
                    }
                }
            }
        }
        Err(UploadError::Task(format!("no nzb: {last}")))
    }

    async fn run_assignment(&self, a: &CopyAssignment) -> Result<(), UploadError> {
        let xml = self.nzb(a).await?;
        let nzb = Nzb::parse(&xml).map_err(|e| UploadError::Task(format!("bad nzb: {e}")))?;
        let repair = NzbRepair::new(self.nntp.clone(), self.fallbacks.clone(), nzb.files);
        let index = repair
            .files()
            .iter()
            .position(|f| published_file_name(&f.subject) == a.publish_name)
            .ok_or_else(|| UploadError::Task("the file is not in the nzb".into()))?;
        let (source, size, repaired) = repair
            .open_complete(index, self.fetch.clone(), self.second)
            .await?;
        if size != a.size {
            return Err(UploadError::Task(format!("size {size}, not {}", a.size)));
        }
        let name = choose_publish_name(&a.publish_name, &random_name_id(), 0, 1);
        let uploaded = self
            .onefichier
            .upload_guest(&*source, size, a.sha256.as_deref(), &name)
            .await
            .map_err(|e| if repaired { e.spent() } else { e })?;
        let report = serde_json::json!({
            "lease_token": a.lease_token,
            "staging_url": uploaded.download,
            "remove_code": uploaded.remove_code,
            "size": size,
            "whirlpool": uploaded.whirlpool,
        });
        // The coordinator takes the same report twice: a finished upload is
        // not repeated because it was away for a moment.
        for wait in TRIES {
            tokio::time::sleep(self.second * wait).await;
            match self.client.copy_report(a.task_id, &report).await {
                Ok(()) => return Ok(()),
                Err(e) if lost(&e) => return Err(UploadError::Task(e.to_string())),
                Err(e) => tracing::warn!(task = a.task_id, error = %e, "copy not reported"),
            }
        }
        Err(UploadError::Task("the link could not be reported".into()))
    }
}
