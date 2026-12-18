use super::*;
use data_mover::model::StoragePath;
use data_mover::storage::{ByteStream, ReadRequest, ReadSource, SourceDescriptor, StorageBuilder, StorageRoleFailure};
use futures::StreamExt;
use tokio::sync::mpsc;

struct SlowBasis {
    inner: Arc<dyn ReadSource>,
    slow_open: bool,
    started: mpsc::Sender<CancellationToken>,
}

#[async_trait]
impl ReadSource for SlowBasis {
    async fn describe(&self, path: &StoragePath) -> std::result::Result<SourceDescriptor, StorageRoleFailure> {
        self.inner.describe(path).await
    }

    async fn read(&self, mut request: ReadRequest) -> std::result::Result<ByteStream, StorageRoleFailure> {
        if self.started.try_send(request.cancel.clone()).is_err() {
            return self.inner.read(request).await;
        }
        request.maximum_chunk_bytes = 2048;
        let slow_open = self.slow_open;
        if slow_open {
            sleep(Duration::from_millis(500)).await;
        }
        let input = self.inner.read(request).await?;
        Ok(Box::pin(input.enumerate().then(move |(index, chunk)| async move {
            if !slow_open || index > 0 {
                sleep(Duration::from_millis(500)).await;
            }
            chunk
        })))
    }
}

async fn slow_destination(
    dir: &std::path::Path, slow_open: bool,
) -> Result<(Arc<StorageContext>, mpsc::Receiver<CancellationToken>)> {
    seed_delta_basis(dir, "changed", 4096);
    let mut dest = create_storage(dir.to_str().unwrap(), None, true).await?;
    let (started, rx) = mpsc::channel(1);
    let storage = dest.storage();
    dest.roles = StorageBuilder::new(storage.identity().clone(), storage.capabilities().clone())
        .read_source(Arc::new(SlowBasis {
            slow_open,
            inner: storage.read_source()?,
            started,
        }))
        .namespace(storage.namespace()?)
        .metadata(storage.metadata()?)
        .staged_destination(storage.staged_destination()?)
        .build()
        .unwrap();
    Ok((Arc::new(dest), rx))
}

#[tokio::test]
async fn slow_basis_progress_keeps_request_alive() -> Result<()> {
    sync_slow_basis(false).await?;
    sync_slow_basis(true).await
}

async fn sync_slow_basis(slow_open: bool) -> Result<()> {
    let src = tempdir()?;
    let dest = tempdir()?;
    fs::write(src.path().join("changed"), [b'A'; 4096])?;
    let source = Arc::new(create_storage(src.path().to_str().unwrap(), None, false).await?);

    let mut files = vec![];
    for ndx in 0..=16 {
        let name = if ndx == 16 {
            "changed".to_owned()
        } else {
            let name = format!("first-{ndx}");
            fs::write(src.path().join(&name), [b'Z'; 4096])?;
            if ndx >= 8 {
                fs::hard_link(src.path().join(&name), dest.path().join(&name))?;
            }
            name
        };
        let observed = observe_path(source.storage(), std::path::Path::new(&name)).await?;
        files.push(NdxEntry {
            ndx,
            entry: Arc::new(observed).into(),
        });
    }
    let (tx, rx) = async_channel::bounded(2);
    tx.send(
        NdxEvent::measured(DirPageResult {
            dir_path: String::new(),
            ndx_start: 0,
            gap_ndx: 17,
            files,
            subdirs: vec![],
        })
        .unwrap(),
    )
    .await
    .unwrap();
    tx.send(NdxEvent::Done { full_scope: true }).await.unwrap();
    let pages = DirectoryPages::new(rx);
    let (storage, mut started) = slow_destination(dest.path(), slow_open).await?;
    let budget = Duration::from_millis(600);
    let (sender, handle) = receiver_with_budget(storage, false, true, None, budget, 1).await;
    let summary = RemoteSenderSession::new(RemoteSenderSessionDeps {
        idle_timeout: budget,
        transport: &sender,
        src_storage: &source,
        walkdir_iter: &pages,
        mirror: None,
        qos: None,
        checkpoint_path: &src.path().join("checkpoint"),
        stats_consumer: &test_stats_consumer(),
    })
    .run(&CancellationToken::new())
    .await;
    handle.await.unwrap()?;
    let summary = summary?;
    assert!(started.try_recv().is_ok());
    assert_eq!((summary.success_count, summary.error_count), (9, 0));
    assert_eq!(fs::read(dest.path().join("first-7"))?, [b'Z'; 4096]);
    assert_eq!(fs::read(dest.path().join("changed"))?, [b'A'; 4096]);
    Ok(())
}

#[tokio::test]
async fn disconnect_cancels_basis_read() -> Result<()> {
    let src = tempdir()?;
    let dest = tempdir()?;
    fs::write(src.path().join("changed"), [b'A'; 4096])?;
    let (storage, mut started) = slow_destination(dest.path(), false).await?;
    let (sender, handle) = spawn_receiver_and_handshake(storage, false, true).await;
    let (page, _) = single_file_page(src.path()).await;
    sender.send(SenderMsg::FilePage(page)).await?;
    let token = timeout(Duration::from_secs(2), started.recv()).await.unwrap().unwrap();
    sender.close().await?;
    timeout(Duration::from_millis(500), token.cancelled()).await.unwrap();
    assert!(timeout(Duration::from_secs(2), handle).await.unwrap().unwrap().is_err());
    assert_eq!(fs::read(dest.path().join("changed"))?, [b'B'; 4096]);
    Ok(())
}

#[tokio::test]
async fn throttled_delta_sends_literals_before_idle_timeout() -> Result<()> {
    use data_mover::qos::QosManager;
    let src = tempdir()?;
    let dest = tempdir()?;
    let content = vec![b'A'; 192 * 1024];
    fs::write(src.path().join("changed"), &content)?;
    seed_delta_basis(dest.path(), "changed", content.len());
    let source = Arc::new(create_storage(src.path().to_str().unwrap(), None, false).await?);
    let pages = directory_pages(&source, WalkOptions::default(), false)?;
    let storage = create_storage(dest.path().to_str().unwrap(), None, true).await?;
    let budget = Duration::from_secs(1);
    let (sender, handle) = receiver_with_budget(Arc::new(storage), false, true, None, budget, 16).await;
    let qos = QosManager::try_new(Some("64KiB/s"), 1.0, None).unwrap();
    let summary = RemoteSenderSession::new(RemoteSenderSessionDeps {
        idle_timeout: budget,
        transport: &sender,
        src_storage: &source,
        walkdir_iter: &pages,
        mirror: None,
        qos: Some(&qos),
        checkpoint_path: &src.path().join("checkpoint"),
        stats_consumer: &test_stats_consumer(),
    })
    .run(&CancellationToken::new())
    .await?;
    handle.await.unwrap()?;
    assert_eq!((summary.success_count, summary.error_count), (1, 0));
    assert_eq!(fs::read(dest.path().join("changed"))?, content);
    Ok(())
}

#[tokio::test]
async fn empty_inventory_pages_do_not_block_inflight_data_during_basis_read() -> Result<()> {
    let src = tempdir()?;
    let dest = tempdir()?;
    let source = create_storage(src.path().to_str().unwrap(), None, false).await?;
    let mut page = empty_root_page();
    for (ndx, name) in [(0, "first"), (1, "changed")] {
        fs::write(src.path().join(name), [b'A'; 4096])?;
        let entry = observe_path(source.storage(), std::path::Path::new(name)).await?;
        page.files.push(NdxEntry {
            ndx,
            entry: Arc::new(entry).into(),
        });
    }
    page.gap_ndx = 2;
    let (storage, mut started) = slow_destination(dest.path(), false).await?;
    let (sender, handle) = receiver_with_budget(storage, false, true, None, Duration::from_secs(2), 1).await;
    sender.send(SenderMsg::FilePage(page)).await?;
    assert!(matches!(
        recv_skip_progress(&sender).await,
        Some(ReceiverMsg::TransferRequest { ndx: 0, .. })
    ));
    let token = started.recv().await.unwrap();
    let sent = timeout(Duration::from_millis(700), async {
        for ndx in 3..4099 {
            sender
                .send(SenderMsg::FilePage(DirPageResult {
                    ndx_start: ndx,
                    gap_ndx: ndx,
                    dir_path: ndx.to_string(),
                    ..empty_root_page()
                }))
                .await?;
        }
        sender.send(SenderMsg::FileBegin { ndx: 0 }).await?;
        sender
            .send(SenderMsg::EntryError {
                ndx: Some(0),
                path: "first".into(),
                reason: "interrupted".into(),
            })
            .await
    })
    .await;
    sender.close().await?;
    assert!(handle.await.unwrap().is_err());
    assert!(token.is_cancelled());
    sent.expect("file frames blocked behind empty pages")?;
    Ok(())
}

#[tokio::test]
async fn stalled_payload_stops_reader_on_timeout_and_disconnect() -> Result<()> {
    for disconnect in [false, true] {
        let root = tempdir()?;
        let (storage, mut started) = slow_destination(root.path(), true).await?;
        let entry = Arc::new(observe_path(storage.storage(), std::path::Path::new("changed")).await?).into();
        let (sender, peer) = create_in_process_pair();
        let cancel = CancellationToken::new();
        let send = sender::send_full_transfer(
            SessionSender {
                inner: &sender,
                idle_timeout: if disconnect {
                    Duration::from_secs(20)
                } else {
                    Duration::from_millis(150)
                },
            },
            &storage,
            &entry,
            1,
            None,
            &cancel,
        );
        let stop = async {
            let token = started.recv().await.unwrap();
            if disconnect {
                peer.close().await.unwrap();
            }
            token
        };
        let (result, token) = timeout(Duration::from_secs(3), async { tokio::join!(send, stop) })
            .await
            .unwrap();
        let error = result.unwrap_err();
        if !disconnect {
            assert!(
                matches!(error, AppError::RemoteSessionIdle { phase: "source read" }),
                "{error:?}"
            );
        }
        assert!(token.is_cancelled());
    }
    Ok(())
}
