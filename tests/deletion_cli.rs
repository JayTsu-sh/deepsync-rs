//! 通过真实 CLI 验证删除路径在解析、分发和存储打开之间保持一致。
#![cfg(all(unix, not(feature = "license")))]

use std::{fs, process::Command};

#[test]
fn rm_only_removes_contents_of_the_exact_requested_directory() -> std::io::Result<()> {
    for requested in ["report ", " report", "report\t"] {
        let root = tempfile::tempdir()?;
        for name in ["report", requested] {
            let dir = root.path().join(name);
            fs::create_dir(&dir)?;
            fs::write(dir.join("file"), name)?;
        }
        let output = Command::new(env!("CARGO_BIN_EXE_terrasync"))
            .current_dir(root.path())
            .args(["rm", requested])
            .output()?;
        assert!(output.status.success(), "{output:?}");
        assert_eq!(fs::read(root.path().join("report/file"))?, b"report");
        assert!(!root.path().join(requested).join("file").try_exists()?);
    }
    Ok(())
}
