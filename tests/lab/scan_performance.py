"""Manual full-scan A/B on an isolated lab cluster and immutable source trees."""

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time
import uuid

from copy_takeover import rows, sql
from scan_generation_result import archived_reports, check_report
from scan_telemetry import DiskMonitor, archive_queries, check_logs, discover, metrics, temporary_disks

ROOT = Path(__file__).resolve().parents[2]
FILES = 60_000_000
JOB = "scan_perf"


def verify(report, *, fixed=False):
    check_report(report, "committed", failed=False)
    stats = report["final_stats"]
    assert report["scan"]["complete"] is True
    assert report["scan"]["distributions_reconciled"]
    assert stats["regular_files"] == stats["regular_file_size"] == FILES
    top = stats["extension_stats"]
    if fixed:
        assert top == [dict(extension="x00000000", count=FILES, total_size=FILES,
                            is_other=False, approximate=False)], top
        return stats["dirs"]
    assert len(top) == 21 and top[-1]["is_other"]
    assert not any(item["approximate"] for item in top)
    assert [(item["extension"], item["count"], item["total_size"], item["is_other"])
            for item in top[:-1]] == [(f"x{i:08d}", 1, 1, False) for i in range(20)]
    assert top[-1]["count"] == top[-1]["total_size"] == FILES - 20
    return stats["dirs"]


@contextmanager
def fixture(database, cluster, work, record, nodes):
    record.update(database=database, cluster=cluster, status="running",
                  started_utc=datetime.now(timezone.utc).isoformat())
    result = work / "result.json"
    result.write_text(json.dumps(record, indent=2))
    created = False
    try:
        sql(f"CREATE DATABASE {database} ON CLUSTER {cluster}")
        created = True
        yield
        record["status"] = "passed"
    except BaseException as error:
        record.update(status="failed", error=repr(error))
        if created and not (work / "query-log.json").exists():
            # 失败时也要保留超限证据。部分节点无法刷新日志时仍尝试读取已有记录。
            try:
                sql(f"SYSTEM FLUSH LOGS ON CLUSTER {cluster}")
            except Exception as flush_error:
                record["flush_error"] = repr(flush_error)
            try:
                if not archive_queries(database, cluster, work):
                    record["telemetry_error"] = "no extension queries available"
            except Exception as telemetry_error:
                record["telemetry_error"] = repr(telemetry_error)
        if created and not (work / "reports.json").exists():
            try:
                if not save_reports(database, work, record):
                    record["archive_error"] = "no final reports available"
            except Exception as archive_error:
                record["archive_error"] = repr(archive_error)
        raise
    finally:
        try:
            # 即使建库超时，也可能已有部分副本执行成功。
            sql(f"DROP DATABASE IF EXISTS {database} ON CLUSTER {cluster} SYNC")
            remaining = rows(f"""SELECT _shard_num AS node, countIf(name='{database}') AS remaining
                FROM clusterAllReplicas('{cluster}',system.databases) GROUP BY node""")
            if {int(r["node"]) for r in remaining if not int(r["remaining"])} != set(nodes):
                raise RuntimeError(f"database removal not confirmed on all replicas: {remaining}")
            record["cleanup"] = "ok"
        except BaseException as cleanup_error:
            record.update(status="failed", cleanup="failed", cleanup_error=repr(cleanup_error))
            if "error" not in record:
                raise
        finally:
            record["finished_utc"] = datetime.now(timezone.utc).isoformat()
            result.write_text(json.dumps(record, indent=2))


def save_reports(database, work, record):
    reports = archived_reports(database, JOB)
    (work / "reports.json").write_text(json.dumps(reports, indent=2))
    if len(reports) == 1:
        report, = reports
        stats = report.get("final_stats") or {}
        record.update(commit_result=report.get("generation_commit_result"), files=stats.get("regular_files"),
                      directories=stats.get("dirs"), file_bytes=stats.get("regular_file_size"))
    return reports


def scan(command, work, monitor, record):
    with (work / "scan.log").open("w") as log, (work / "rss.csv").open("w") as curve, \
            (work / "temporary-disk.jsonl").open("w") as samples:
        curve.write("seconds,rss_kib\n")
        start = time.monotonic()
        next_disk = start
        with subprocess.Popen(command, cwd=work, stdout=log, stderr=subprocess.STDOUT) as proc:
            try:
                while True:
                    pid, status, usage = os.wait4(proc.pid, os.WNOHANG)
                    if pid:
                        proc.returncode = os.waitstatus_to_exitcode(status)
                        record.update(seconds=time.monotonic() - start, exit_code=proc.returncode,
                                      peak_rss_mib=usage.ru_maxrss / 1024)
                        break
                    try:
                        status_text = Path(f"/proc/{proc.pid}/status").read_text()
                        rss = re.search(r"VmRSS:\s+(\d+)", status_text)
                        if rss:
                            curve.write(f"{time.monotonic()-start:.3f},{rss[1]}\n")
                    except (FileNotFoundError, ProcessLookupError):
                        pass
                    if time.monotonic() >= next_disk:
                        used = monitor.sample()
                        samples.write(json.dumps(dict(seconds=time.monotonic()-start, used_bytes=used)) + "\n")
                        next_disk = time.monotonic() + 1
                    time.sleep(0.1)
            finally:
                record.update(sampled_temp_peak_bytes=monitor.peak, sampled_temp_peak_by_node=monitor.by_node)
                if proc.returncode is None:
                    proc.kill()


def run(binary, source, work, cluster, commit, nodes, disks, *, expects_topology=True, fixed=False):
    work.mkdir()
    database = "ts_perf_" + uuid.uuid4().hex
    config = work / "scan.toml"
    config.write_text(f"""
[scan]
concurrency = 16
[database]
enabled = true
batch_size = 100000
[database.clickhouse]
mode = "cluster"
cluster = "{cluster}"
dsn = "http://127.0.0.1:8123"
database = "{database}"
username = "default"
read_timeout = 600
""")
    digest = hashlib.sha256()
    with binary.open("rb") as stream:
        while block := stream.read(1024 * 1024):
            digest.update(block)
    record = dict(sha256=digest.hexdigest(), commit=commit, mode="cluster", source=str(source),
                  rss_method="Linux wait4 ru_maxrss KiB / 1024, full process, VmRSS samples every ~100ms",
                  expects_topology=expects_topology, suffixes="fixed" if fixed else "unique")
    with fixture(database, cluster, work, record, nodes):
        check_logs(cluster, database + "_start", nodes)
        monitor = DiskMonitor(cluster, disks)
        command = [binary, "-c", config, "scan", "--id", JOB, source]
        scan(command, work, monitor, record)
        if record["exit_code"]:
            raise subprocess.CalledProcessError(record["exit_code"], command)
        reports = save_reports(database, work, record)
        if len(reports) != 1:
            raise ValueError(f"expected one final report, got {len(reports)}, exit={record['exit_code']}")
        report, = reports
        dirs = verify(report, fixed=fixed)
        record.update(files_per_second=record["files"] / record["seconds"],
                      entries_per_second=(record["files"] + dirs) / record["seconds"])
        record.update(metrics(database, cluster, nodes, JOB, work))
        if expects_topology and not record["topology_queries"]:
            raise ValueError("missing quorum query telemetry")
        if record["spill_parts"] and not monitor.peak:
            raise ValueError("spilling detected but disk samples missed all temporary data")
    return record


def compare(base, candidate, loss, rss, queries):
    history = json.loads((ROOT / "docs/perf/evidence/scan-performance-baseline.json").read_text())

    def full(pr, key):
        return next(r[key] for r in history[pr]["results"] if r["scenario"] == "full")

    speed = candidate["files_per_second"]
    peak = candidate["peak_rss_mib"]
    delta = 100 * (speed / base["files_per_second"] - 1)
    growth = peak - base["peak_rss_mib"]
    return dict(throughput_delta_percent=delta, rss_delta_mib=growth,
                pr135_delta_percent=100 * (speed / full("pr135", "files_per_second") - 1),
                pr137_delta_mib=peak - full("pr137", "peak_rss_mib"),
                passed=(delta >= -loss - 1e-9 and growth <= rss
                        and (not base.get("expects_topology", True) or base["topology_queries"] > 0)
                        and (base.get("suffixes") != "fixed" or 1 <= base["topology_queries"] <= queries)
                        and 1 <= candidate["topology_queries"] <= queries))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    control = parser.add_mutually_exclusive_group(required=True)
    control.add_argument("--base", type=Path)
    control.add_argument("--fixed-source", type=Path)
    for name in ("candidate", "source", "output"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--cluster", required=True)
    parser.add_argument("--base-commit")
    parser.add_argument("--candidate-commit", required=True)
    parser.add_argument("--max-loss-percent", required=True, type=float)
    parser.add_argument("--max-rss-growth-mib", required=True, type=float)
    parser.add_argument("--max-topology-queries", required=True, type=int)
    args = parser.parse_args(argv)
    fixed = args.fixed_source is not None
    if (args.base is None) != (args.base_commit is None):
        parser.error("--base and --base-commit must be supplied together")
    if fixed:
        args.base = args.candidate
        args.base_commit = args.candidate_commit
    if not __debug__ or not re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]*", args.cluster):
        parser.error("require assertions and a simple lab cluster name")
    if not (0 <= args.max_loss_percent < 100 and math.isfinite(args.max_rss_growth_mib)
            and args.max_rss_growth_mib >= 0 and args.max_topology_queries > 0):
        parser.error("invalid gate thresholds")
    for commit in (args.base_commit, args.candidate_commit):
        if not re.fullmatch("[a-f0-9]{40}", commit):
            parser.error("expected full commit hashes")
    # 写入确认修复前的基线不会发出这条查询。
    expects_topology = fixed or bool(subprocess.check_output(
        ["git", "ls-tree", args.base_commit, "--", "crates/db/src/execution/quorum.rs"], cwd=ROOT))
    source = args.source.resolve(strict=True)
    work = args.output.resolve()
    base_source = args.fixed_source.resolve(strict=True) if fixed else source
    if fixed and (base_source.is_relative_to(source) or source.is_relative_to(base_source)):
        parser.error("fixed and unique source directories must be disjoint")
    if any(not tree.is_dir() or work.is_relative_to(tree) for tree in (source, base_source)):
        parser.error("require a read-only source directory separate from results")
    work.mkdir(parents=True)
    manifest = dict(comparison="cardinality" if fixed else "versions", base_source=str(base_source),
                    base_commit=args.base_commit, candidate_commit=args.candidate_commit,
                    cluster=args.cluster, source=str(source), concurrency=16, batch_size=100000)
    (work / "manifest.json").write_text(json.dumps(manifest, indent=2))
    layout, nodes = discover(args.cluster)
    disks = temporary_disks(args.cluster, nodes)
    manifest.update(layout=layout, temporary_disks=disks)
    (work / "manifest.json").write_text(json.dumps(manifest, indent=2))
    base = run(args.base.resolve(strict=True), base_source, work / "base", args.cluster, args.base_commit,
               nodes, disks, expects_topology=expects_topology, fixed=fixed)
    candidate = run(args.candidate.resolve(strict=True), source, work / "candidate", args.cluster,
                    args.candidate_commit, nodes, disks)
    if fixed and (base["sha256"] != candidate["sha256"] or base["directories"] != candidate["directories"]):
        raise ValueError("cardinality comparison requires the same binary and equal directory counts")
    result = compare(base, candidate, args.max_loss_percent, args.max_rss_growth_mib, args.max_topology_queries)
    budgets = dict(max_loss_percent=args.max_loss_percent, max_rss_growth_mib=args.max_rss_growth_mib,
                   max_topology_queries=args.max_topology_queries)
    evidence = json.dumps(dict(base=base, candidate=candidate, comparison=result, budgets=budgets,
                               layout=layout, concurrency=16, batch_size=100000, files=FILES), indent=2)
    (work / "comparison.json").write_text(evidence)
    print(evidence)
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    raise SystemExit(main())
