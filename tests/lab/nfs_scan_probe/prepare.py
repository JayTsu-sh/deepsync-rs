"""用指定仓库的 HEAD 导出实验副本。修改只发生在新建目录内。"""

import argparse
import re
import shutil
import subprocess
from pathlib import Path


def replace(path, old, new):
    source = path.read_text()
    if source.count(old) != 1:
        raise ValueError(f"{path} 需要唯一锚点 {old!r}")
    path.write_text(source.replace(old, new))


def prepare(dest, repos):
    dest.mkdir()
    for name, repo in repos.items():
        target = dest / name
        target.mkdir()
        archive = dest / f"{name}.tar"
        subprocess.run(
            ["git", "-C", repo, "archive", "-o", archive, "HEAD"], check=True
        )
        subprocess.run(["tar", "xf", archive, "-C", target], check=True)
        archive.unlink()
    meter = dest / "meter"
    meter.mkdir()
    shutil.copyfile(Path(__file__).with_name("meter.rs"), meter / "meter.rs")
    (meter / "Cargo.toml").write_text("""[package]
name = "nfs-probe"
version = "0.1.0"
edition = "2024"
[lib]
path = "meter.rs"
[dependencies]
mimalloc = "0.1"
tokio = {version = "1", features = ["rt"]}
""")
    for name in ("ts", "nf"):
        replace(
            dest / name / "Cargo.toml",
            "[dependencies]",
            '[dependencies]\nnfs-probe = {path = "../meter"}',
        )
    for name, dep, local in (
        ("ts", "data-mover", "../dm"),
        ("ts", "data-mover-model", "../dm/crates/model"),
        ("dm", "nfs-rs", "../nf"),
    ):
        path = dest / name / "Cargo.toml"
        lines = re.findall(rf"^{dep} = .*git.*", path.read_text(), re.MULTILINE)
        if len(lines) != 1:
            raise ValueError(f"{dep} Git 依赖需要唯一锚点")
        replace(path, lines[0], f'{dep} = {{path = "{local}"}}')
    main = dest / "ts/src/main.rs"
    replace(
        main,
        "mimalloc::MiMalloc = mimalloc::MiMalloc",
        "nfs_probe::CountAlloc = nfs_probe::CountAlloc",
    )
    replace(
        main,
        'if let Err(e) = cli_match().await {\n        eprintln!("Error: {e}");',
        """let result = cli_match().await;
    if let Err(e) = &result { eprintln!("Error: {e}"); }
    let dump = nfs_probe::dump();
    if let Err(e) = &dump { eprintln!("计量写入失败: {e}"); }
    if result.is_err() || dump.is_err() {""",
    )
    rpc = dest / "nf/src/rpc/mod.rs"
    for old, new in [
        (
            "oneshot::Sender<Result<Bytes>>",
            "oneshot::Sender<Result<(Bytes, ProbeTime, ProbeTime)>>",
        ),
        (
            "type PendingMap =",
            "use std::time::Instant as ProbeTime;\ntype PendingMap =",
        ),
        ("-> Result<(u32, Bytes)> {", "-> Result<(u32, Bytes, ProbeTime)> {"),
        (
            "let raw = BigEndian::read_u32(&hdr);\n    let last",
            "let header=ProbeTime::now();let raw = BigEndian::read_u32(&hdr);\n    let last",
        ),
        ("Ok((xid, buf.freeze()))", "Ok((xid, buf.freeze(), header))"),
        ("Ok((xid, data)) =>", "Ok((xid, data, header)) =>"),
        ("tx.send(Ok(data))", "tx.send(Ok((data,header,ProbeTime::now())))"),
        (
            "let write = async {\n                let writer = self.writer.lock().await;",
            """let queued=ProbeTime::now();
            let write = async {
                let writer = self.writer.lock().await;
                let locked=ProbeTime::now();""",
        ),
        (
            "frame.complete = true;\n                Ok::<(), NfsError>(())",
            "frame.complete = true;\n                Ok::<_, NfsError>((locked,ProbeTime::now()))",
        ),
        ("write_result.map_err(", "let (locked,sent)=write_result.map_err("),
        (
            "Ok(Ok(result)) => result,",
            """Ok(Ok(result)) => result.map(|(data,hdr,dispatch)|{
            nfs_probe::reply([queued,locked,sent,hdr,dispatch,ProbeTime::now()]);data
        }),""",
        ),
    ]:
        replace(rpc, old, new)
    page = dest / "nf/src/nfs3/readdirplus.rs"
    replace(
        page,
        "position: DirectoryCookie,\n    ) -> Result<ReaddirplusPage> {",
        """position: DirectoryCookie,
    ) -> Result<ReaddirplusPage> {
        nfs_probe::measure(async {""",
    )
    replace(
        page,
        "into_page(res, position)\n    }",
        "into_page(res, position)\n    }, |page|page.entries.is_empty()).await\n    }",
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("dest", "ts", "dm", "nf"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    prepare(
        args.dest.resolve(), {n: getattr(args, n).resolve() for n in ("ts", "dm", "nf")}
    )
