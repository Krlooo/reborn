//! 1Fichier guest upload against the local mock: sources that fail half way.

use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, stream};
use reborn_providers::net_guard::NetPolicy;
use reborn_providers::{ByteSource, NameHints, OpenedStream, SourceError, Validators};
use reborn_testkit::onefichier_mock::OneFichierMock;
use reborn_transfer::Limits;
use reborn_worker::onefichier::{OneFichier, Pace, UploadError};
use std::sync::Arc;
use std::time::Duration;

const DATA: &[u8] = b"0123456789";

/// What a source does after delivering half of [`DATA`].
#[derive(Clone, Copy)]
enum Then {
    Finish,
    Gone,
    Drop,
    Hang,
}

#[async_trait]
impl ByteSource for Then {
    async fn open(&self, _offset: u64) -> Result<OpenedStream, SourceError> {
        let (first, second) = DATA.split_at(5);
        let first = stream::iter([Ok(Bytes::from_static(first))]);
        let rest = match self {
            Then::Finish => stream::iter([Ok(Bytes::from_static(second))]).boxed(),
            Then::Gone => stream::iter([Err(SourceError::Gone("expired".into()))]).boxed(),
            Then::Drop => stream::iter([Err(SourceError::Network("reset".into()))]).boxed(),
            Then::Hang => stream::pending().boxed(),
        };
        Ok(OpenedStream {
            stream: first.chain(rest).boxed(),
            start_offset: 0,
            validators: Validators::default(),
            range_supported: false,
            name_hints: NameHints::default(),
        })
    }
}

async fn upload(
    mock: &OneFichierMock,
    then: Then,
) -> Result<reborn_worker::onefichier::Uploaded, UploadError> {
    let (limits, pace) = (Arc::new(Limits::unlimited()), Arc::new(Pace::default()));
    OneFichier::new(NetPolicy::LOCAL_TESTING, limits, pace)
        .unwrap()
        .with_base(&mock.api_base())
        .with_stall(Duration::from_millis(1500))
        .upload_guest(&then, DATA.len() as u64, None, "random.mkv")
        .await
}

#[tokio::test]
async fn uploads_as_a_guest() {
    let mock = OneFichierMock::start().await;
    let up = upload(&mock, Then::Finish).await.unwrap();
    assert_eq!(up.download, "https://1fichier.com/?f1");
    assert_eq!(up.remove_code, "rmf1");
    assert_eq!(mock.name("f1").as_deref(), Some("random.mkv"));
    assert_eq!(mock.blob("f1").as_deref(), Some(DATA));
}

/// 1Fichier may take longer to store a big file than a dead upload lasts.
#[tokio::test]
async fn a_late_answer_does_not_waste_a_whole_upload() {
    let mock = OneFichierMock::start().await;
    mock.answer_after(Duration::from_millis(2500));
    upload(&mock, Then::Finish).await.unwrap();
    assert_eq!(mock.uploads(), 1);
}

/// Releasing the task instead would upload the same file over and over.
#[tokio::test]
async fn an_upload_cut_half_way_spends_an_attempt() {
    let mock = OneFichierMock::start().await;
    for then in [Then::Gone, Then::Drop, Then::Hang] {
        let result = upload(&mock, then).await;
        assert!(matches!(result, Err(UploadError::Task(_))), "{result:?}");
    }
    assert_eq!(mock.uploads(), 0);
}
