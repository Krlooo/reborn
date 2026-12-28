//! 1Fichier guest upload against the local mock.

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream;
use reborn_providers::net_guard::NetPolicy;
use reborn_providers::{ByteSource, NameHints, OpenedStream, SourceError, Validators};
use reborn_testkit::onefichier_mock::OneFichierMock;
use reborn_worker::onefichier::{OneFichier, UploadError};

/// An in-memory source; `fails` returns `Gone` after the first chunk.
struct Mem {
    data: Vec<u8>,
    fails: bool,
}

#[async_trait]
impl ByteSource for Mem {
    async fn open(&self, _offset: u64) -> Result<OpenedStream, SourceError> {
        let mut chunks: Vec<Result<Bytes, SourceError>> = vec![Ok(Bytes::from(self.data.clone()))];
        if self.fails {
            chunks.push(Err(SourceError::Gone("no longer there".into())));
        }
        Ok(OpenedStream {
            stream: Box::pin(stream::iter(chunks)),
            start_offset: 0,
            validators: Validators {
                size: Some(self.data.len() as u64),
                etag: None,
                last_modified: None,
            },
            range_supported: false,
            name_hints: NameHints::default(),
        })
    }
}

fn client(mock: &OneFichierMock) -> OneFichier {
    OneFichier::new(NetPolicy::LOCAL_TESTING)
        .expect("client")
        .with_base(&format!("{}/v1", mock.base_url()))
}

#[tokio::test]
async fn uploads_as_guest() {
    let mock = OneFichierMock::start().await;
    let data = b"0123456789".to_vec();
    let up = client(&mock)
        .upload_guest(
            &Mem {
                data: data.clone(),
                fails: false,
            },
            10,
            "rand.bin",
        )
        .await
        .expect("upload");
    assert_eq!(up.download, "https://1fichier.com/?f1");
    assert_eq!(up.remove, "rmf1");
    assert_eq!(up.size, 10);
    assert_eq!(mock.uploads(), 1);
    assert_eq!(mock.blob("f1").as_deref(), Some(data.as_slice()));
}

#[tokio::test]
async fn forbidden_is_a_worker_error() {
    let mock = OneFichierMock::start().await;
    mock.forbid_uploads(true);
    let err = client(&mock)
        .upload_guest(
            &Mem {
                data: b"0123456789".to_vec(),
                fails: false,
            },
            10,
            "rand.bin",
        )
        .await
        .expect_err("should fail");
    assert!(matches!(err, UploadError::Worker(_)), "{err:?}");
}

#[tokio::test]
async fn a_gone_source_mid_stream_is_permanent() {
    let mock = OneFichierMock::start().await;
    let err = client(&mock)
        .upload_guest(
            &Mem {
                data: b"0123456789".to_vec(),
                fails: true,
            },
            10,
            "rand.bin",
        )
        .await
        .expect_err("should fail");
    assert!(matches!(err, UploadError::Permanent(_)), "{err:?}");
}
