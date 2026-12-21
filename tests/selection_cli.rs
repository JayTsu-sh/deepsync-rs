//! 清单必须在写目标之前整体通过校验，名字按原值选择。
#![cfg(all(unix, not(feature = "license")))]

use std::{
    fs, io,
    path::Path,
    process::{Command, Output},
};

fn sync(root: &Path, list: &[u8]) -> io::Result<Output> {
    sync_with_options(root, list, &[])
}

fn sync_with_options(root: &Path, list: &[u8], options: &[&str]) -> io::Result<Output> {
    fs::write(root.join("list"), list)?;
    fs::write(
        root.join("config.toml"),
        "[database]\nenabled=false\n[sync]\nis_source_reserved=true\n",
    )?;
    Command::new(env!("CARGO_BIN_EXE_deepsync"))
        .current_dir(root)
        .env("CARGO_MANIFEST_DIR", root.join("fake"))
        .args(["-c", "config.toml", "sync", "--id", "selection", "--file-list", "list"])
        .args(options)
        .arg(root.join("src"))
        .arg(root.join("dst"))
        .output()
}

#[test]
fn exact_names_are_copied_once() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let src = root.path().join("src");
    let dst = root.path().join("dst");
    fs::create_dir(&src)?;
    let selected = ["report ", " report", "report\t", " ", "#literal"];
    for name in selected.into_iter().chain(["report"]) {
        fs::write(src.join(name), name)?;
    }
    let output = sync(
        root.path(),
        b"report \r\n report\nreport\t\n \n#comment\n\nreport \n./#literal",
    )?;
    assert!(output.status.success(), "{output:?}");
    assert_eq!(fs::read_dir(&dst)?.count(), selected.len());
    for name in selected {
        assert_eq!(fs::read(dst.join(name))?, name.as_bytes());
    }
    Ok(())
}

#[test]
fn invalid_last_line_rejects_whole_job_before_destination_creation() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let src = root.path().join("src");
    fs::create_dir(&src)?;
    fs::write(src.join("report"), b"keep")?;
    let output = sync(root.path(), b"report\n../invalid")?;
    assert!(!output.status.success(), "{output:?}");
    assert!(!root.path().join("dst").try_exists()?);
    assert_eq!(fs::read(src.join("report"))?, b"keep");
    Ok(())
}

#[test]
fn packaged_list_rejected_before_destination_creation() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    fs::create_dir(root.path().join("src"))?;
    let output = sync_with_options(root.path(), b"report", &["--packaged"])?;
    assert!(!output.status.success(), "{output:?}");
    assert!(!root.path().join("dst").try_exists()?);
    Ok(())
}

#[cfg(feature = "remote")]
#[test]
fn remote_list_rejected_before_connecting() -> io::Result<()> {
    let root = tempfile::tempdir()?;
    let output = sync_with_options(root.path(), b"report", &["--remote", "invalid-address"])?;
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("双进程模式不支持 --file-list"), "{output:?}");
    Ok(())
}

#[test]
fn local_cleanup_requires_exclusive_catalogue_and_complete_selection() -> io::Result<()> {
    for (enabled, options) in [
        (true, &[][..]),
        (false, &["--exclusive-target"][..]),
        (true, &["--exclusive-target", "--file-list", "list"][..]),
        (true, &["--exclusive-target", "--packaged"][..]),
    ] {
        let dir = tempfile::tempdir()?;
        let root = dir.path();
        fs::create_dir(root.join("src"))?;
        fs::write(root.join("src/report"), b"keep")?;
        fs::write(root.join("list"), b"report\n")?;
        fs::write(
            root.join("config.toml"),
            format!(
                "[database]\nenabled={enabled}\ntype='clickhouse'\n[database.clickhouse]\ndsn='http://127.0.0.1:1'\n"
            ),
        )?;
        let output = Command::new(env!("CARGO_BIN_EXE_deepsync"))
            .current_dir(root)
            .env("CARGO_MANIFEST_DIR", root.join("fake"))
            .args(["-c", "config.toml", "sync", "--id", "catalogue", "--delete-target"])
            .args(options)
            .arg(root.join("src"))
            .arg(root.join("dst"))
            .output()?;
        assert!(!output.status.success());
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains("--exclusive-target"), "{options:?}: {error}");
        assert!(!root.join("dst").exists());
    }
    Ok(())
}
