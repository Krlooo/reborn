//! Copy loop (Usenet -> 1Fichier): claims a copy task, downloads the NZB with
//! the lease, uploads the file as a guest and reports the staging link.

use serde::{Deserialize, Serialize};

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
