//! 真实扫描命令的终端契约。
#![cfg(all(unix, not(feature = "license")))]

use std::{fs, io, process::Command};

fn scan(files: &[(String, usize)]) -> io::Result<String> {
    let root = tempfile::tempdir()?;
    let source = root.path().join("source");
    fs::create_dir(&source)?;
    for (name, size) in files {
        fs::write(source.join(name), vec![1; *size])?;
    }
    fs::write(root.path().join("config.toml"), "[database]\nenabled = false\n")?;
    let output = Command::new(env!("CARGO_BIN_EXE_deepsync"))
        .current_dir(root.path())
        .env("CARGO_MANIFEST_DIR", root.path().join("fixture"))
        .args(["-c", "config.toml", "scan", "--id", "types"])
        .arg(&source)
        .output()?;
    assert!(output.status.success(), "{output:?}");
    Ok(String::from_utf8_lossy(&output.stdout).into_owned())
}

#[test]
fn scan_prints_five_ranked_suffixes_and_distinguishes_empty_names() -> io::Result<()> {
    let output = scan(&[
        ("README".into(), 10),
        ("a.(无扩展名)".into(), 9),
        ("a.JPG".into(), 5),
        ("b.jpg".into(), 6),
        ("a.txt".into(), 4),
        ("b.xml".into(), 3),
        ("low.bin".into(), 1),
    ])?;
    let table = output
        .split_once("TOP 5 FILE EXTENSIONS:")
        .unwrap_or_else(|| panic!("{output}"))
        .1;
    assert!(table.contains(".jpg") && table.contains(".txt") && table.contains(".xml"));
    assert!(table.contains("│ (无扩展名)") && table.contains("│ .(无扩展名)"));
    assert!(!table.contains(".bin"));
    Ok(())
}

#[test]
fn scan_marks_approximate_ranking_and_preserves_a_dominant_suffix() -> io::Result<()> {
    let mut files: Vec<_> = (0..300).map(|i| (format!("a.x{i}"), 1)).collect();
    files.push(("heavy.JPG".into(), 10000));
    let output = scan(&files)?;
    assert!(
        output.contains("TOP 5 FILE EXTENSIONS (approximate):") && output.contains(".jpg"),
        "{output}"
    );
    Ok(())
}

#[test]
fn scan_escapes_control_characters_in_extension_rows() -> io::Result<()> {
    let output = scan(&[
        ("a.txt\nline".into(), 3),
        ("b.x\r\ty".into(), 2),
        ("c.\x1b[2j".into(), 1),
        (r"d.txt\nline".into(), 1),
    ])?;
    let table = output
        .split_once("TOP 5 FILE EXTENSIONS:")
        .unwrap_or_else(|| panic!("{output}"))
        .1;
    for label in [r".txt\nline", r".x\r\ty", r".\u{1b}[2j", r".txt\\nline"] {
        assert!(
            table
                .lines()
                .any(|line| line.contains(label) && line.matches('│').count() == 7),
            "{table:?}"
        );
    }
    assert!(!table.contains(['\r', '\t', '\x1b']));
    Ok(())
}
