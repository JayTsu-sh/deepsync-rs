//! 两个真实 CLI 子进程之间用测试进程中继 QUIC，仅在指定协议消息上注入故障。
//! 单个小文件低于初始 credit 窗口，中继两段连接各自处理流控。

use std::fs;
use std::path::Path;
use std::process::{Output, Stdio};

use assert_cmd::cargo::cargo_bin;
use rustls::crypto::ring::default_provider;
use serial_test::serial;
use tokio::process::Command;
use tokio::time::timeout;
use transport::message::{ReceiverMsg, SenderMsg};
use transport::quic;
use transport::traits::{ReceiverTransport, SenderTransport};

use super::{RECEIVER_EXIT_TIMEOUT, free_loopback_port, parse_error_stats_total, wait_for_cert_file};

fn cli(root: &Path) -> Command {
    let mut command = Command::new(cargo_bin("deepsync"));
    command
        .kill_on_drop(true)
        .env("CARGO_MANIFEST_DIR", root.join("fake_manifest"))
        .current_dir(root)
        .args(["-c", "config.toml"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

enum Fault {
    FirstHashMismatch,
    DisconnectBeforeStatus,
    ReplaceSourceRoot,
}

async fn mirror(root: &Path, fault: Fault) -> (Output, Output) {
    let _ = default_provider().install_default();
    fs::write(root.join("config.toml"), "[database]\nenabled = false\n").unwrap();
    if !root.join("src").exists() {
        fs::create_dir(root.join("src")).unwrap();
    }
    fs::create_dir(root.join("dest")).unwrap();
    fs::write(root.join("src/file"), b"payload").unwrap();
    fs::write(root.join("dest/old"), b"prior").unwrap();

    let address = format!("127.0.0.1:{}", free_loopback_port());
    let receiver = cli(root)
        .args([
            "serve",
            "--exclusive-target",
            "--token",
            "mirror-test-only",
            "--listen",
            &address,
            "--tls-cert-out",
            "server.crt",
            "dest",
        ])
        .spawn()
        .unwrap();
    let cert = root.join("server.crt");
    wait_for_cert_file(&cert);
    let downstream = quic::connect(
        address.parse().unwrap(),
        "localhost",
        Some(fs::read(cert).unwrap().into()),
    )
    .await
    .unwrap();

    let (endpoint, der) = quic::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    fs::write(root.join("relay.crt"), der).unwrap();
    let sender = cli(root)
        .args([
            "sync",
            "--id",
            "mirror_fault",
            "--remote",
            &endpoint.local_addr().unwrap().to_string(),
            "--tls-server-cert",
            "relay.crt",
            "--enable-integrity-check",
            "--delete-target",
            "--token",
            "mirror-test-only",
            "src",
            "dest",
        ])
        .spawn()
        .unwrap();
    let upstream = quic::accept_connection(&endpoint, RECEIVER_EXIT_TIMEOUT).await.unwrap();

    let mut attempts = 0;
    let mut redos = 0;
    let mut checking = false;
    loop {
        tokio::select! {
            message = upstream.recv() => {
                if checking && matches!(fault, Fault::ReplaceSourceRoot) && message.is_none() {
                    break;
                }
                let mut message = message.expect("Sender 在 AllDone 前断开");
                if let SenderMsg::EndOfFile { source_hash, .. } = &mut message {
                    attempts += 1;
                    if matches!(fault, Fault::FirstHashMismatch) && attempts == 1 {
                        *source_hash = Some("0".repeat(64));
                    }
                }
                if let SenderMsg::SourceStatus { path, absent } = &message {
                    assert!(!matches!(fault, Fault::ReplaceSourceRoot), "源根已变化，不能回复路径状态");
                    assert!(checking && *absent);
                    assert_eq!(path, "old");
                    if matches!(fault, Fault::DisconnectBeforeStatus) {
                        // 请求已抵达 Sender，但缺失回执未交付 Receiver。
                        upstream.close().await.unwrap();
                        break;
                    }
                }
                downstream.send(message).await.unwrap();
            }
            message = downstream.recv() => {
                let message = message.expect("Receiver 在 AllDone 前断开");
                if matches!(message, ReceiverMsg::Redo { .. }) {
                    redos += 1;
                }
                if let ReceiverMsg::CheckSource { path } = &message {
                    assert_eq!(path, "old");
                    if matches!(fault, Fault::ReplaceSourceRoot) {
                        fs::rename(root.join("src"), root.join("src.old")).unwrap();
                        fs::rename(root.join("replacement"),root.join("src")).unwrap();
                    }
                    checking = true;
                }
                let done = matches!(message, ReceiverMsg::AllDone);
                upstream.send(message).await.unwrap();
                if done {
                    assert!(matches!(fault, Fault::FirstHashMismatch), "复核断连前收到 AllDone");
                    upstream.closed().await;
                    break;
                }
            }
        }
    }
    downstream.close().await.unwrap();
    match fault {
        Fault::FirstHashMismatch => assert_eq!((attempts, redos), (2, 1)),
        Fault::DisconnectBeforeStatus | Fault::ReplaceSourceRoot => assert_eq!((attempts, redos), (1, 0)),
    }
    (
        sender.wait_with_output().await.unwrap(),
        receiver.wait_with_output().await.unwrap(),
    )
}

#[tokio::test]
#[serial]
async fn successful_redo_allows_mirror_cleanup() {
    let root = tempfile::tempdir().unwrap();
    let (sender, receiver) = timeout(RECEIVER_EXIT_TIMEOUT, mirror(root.path(), Fault::FirstHashMismatch))
        .await
        .unwrap();
    assert!(sender.status.success(), "{sender:?}");
    assert!(receiver.status.success(), "{receiver:?}");
    assert_eq!(parse_error_stats_total(&String::from_utf8_lossy(&sender.stdout)), 0);
    assert_eq!(fs::read(root.path().join("dest/file")).unwrap(), b"payload");
    assert!(!root.path().join("dest/old").exists());
}

#[tokio::test]
#[serial]
async fn disconnect_before_source_status_delivery_preserves_old_target() {
    let root = tempfile::tempdir().unwrap();
    let (sender, receiver) = timeout(
        RECEIVER_EXIT_TIMEOUT,
        mirror(root.path(), Fault::DisconnectBeforeStatus),
    )
    .await
    .unwrap();
    assert_eq!(fs::read(root.path().join("dest/file")).unwrap(), b"payload");
    assert_eq!(fs::read(root.path().join("dest/old")).unwrap(), b"prior");
    assert!(!sender.status.success(), "{sender:?}");
    assert!(!receiver.status.success(), "{receiver:?}");
}

#[tokio::test]
#[serial]
async fn replaced_source_root_preserves_old_target() {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("replacement")).unwrap();
    assert_replacement(root).await;
}

#[cfg(unix)]
#[tokio::test]
#[serial]
async fn retargeted_source_symlink_preserves_old_target() {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("A")).unwrap();
    fs::create_dir(root.path().join("B")).unwrap();
    std::os::unix::fs::symlink("A", root.path().join("src")).unwrap();
    std::os::unix::fs::symlink("B", root.path().join("replacement")).unwrap();
    assert_replacement(root).await;
}

async fn assert_replacement(root: tempfile::TempDir) {
    fs::write(root.path().join("replacement/old"), b"present").unwrap();
    let (sender, receiver) = timeout(RECEIVER_EXIT_TIMEOUT, mirror(root.path(), Fault::ReplaceSourceRoot))
        .await
        .unwrap();
    assert_eq!(fs::read(root.path().join("src/old")).unwrap(), b"present");
    assert_eq!(fs::read(root.path().join("dest/file")).unwrap(), b"payload");
    assert_eq!(fs::read(root.path().join("dest/old")).unwrap(), b"prior");
    assert!(!sender.status.success(), "{sender:?}");
    assert!(!receiver.status.success(), "{receiver:?}");
    assert!(String::from_utf8_lossy(&sender.stderr).contains("源根"), "{sender:?}");
}

#[tokio::test]
#[serial]
async fn concurrent_sender_cannot_take_over_checkpoint() {
    let root = tempfile::tempdir().unwrap();
    let job = root.path().join("jobs/replicate_busy");
    fs::create_dir_all(&job).unwrap();
    fs::create_dir(root.path().join("src")).unwrap();
    fs::write(root.path().join("config.toml"), "[database]\nenabled = false\n").unwrap();
    let checkpoint = job.join("remote_checkpoint.jsonl");
    fs::write(&checkpoint, b"prior").unwrap();
    let owner = fs::File::create(job.join("job.lock")).unwrap();
    owner.try_lock().unwrap();
    let output = cli(root.path())
        .args(["sync", "--id", "busy", "--remote", "invalid-address", "src", "dest"])
        .output()
        .await
        .unwrap();
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("已有执行"),
        "{output:?}"
    );
    assert_eq!(fs::read(checkpoint).unwrap(), b"prior");
}
